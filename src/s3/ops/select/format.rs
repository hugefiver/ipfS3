use super::{Bytes, S3Result, invalid};
use s3s::dto::{InputSerialization, OutputSerialization};
use serde_json::Value;
use std::collections::HashSet;

const MAX_RECORD: usize = 1024 * 1024;
const MAX_FIELDS: usize = 4096;
pub(super) type Row = Vec<(String, Value)>;

#[derive(Default)]
pub(super) struct Input {
    csv: Option<Csv>,
    field: Vec<u8>,
    size: usize,
}
struct Csv {
    delimiter: u8,
    multiline: bool,
    header: Option<bool>,
    names: Vec<String>,
    fields: Vec<String>,
    state: State,
}
#[derive(PartialEq)]
enum State {
    Plain,
    Quoted,
    Closed,
    Cr,
    Comment,
}

fn delimiter(s: Option<&str>) -> S3Result<u8> {
    match s.unwrap_or(",").as_bytes() {
        [c] if c.is_ascii() && !matches!(c, b'"' | b'\r' | b'\n') => Ok(*c),
        _ => Err(invalid("Expected one ASCII CSV field delimiter")),
    }
}

impl Input {
    pub(super) fn new(i: &InputSerialization) -> S3Result<Self> {
        if i.parquet.is_some()
            || i.compression_type
                .as_ref()
                .is_some_and(|v| v.as_str() != "NONE")
        {
            return Err(invalid("Compressed input and Parquet are unsupported"));
        }
        let csv = match (&i.csv, &i.json) {
            (Some(c), None)
                if c.quote_character.as_deref().unwrap_or("\"") == "\""
                    && c.quote_escape_character.as_deref().unwrap_or("\"") == "\""
                    && c.record_delimiter.as_deref().unwrap_or("\n") == "\n"
                    && c.comments.as_deref().unwrap_or("#") == "#" =>
            {
                let header = match c.file_header_info.as_ref().map(|v| v.as_str()) {
                    None | Some("NONE") => None,
                    Some("USE") => Some(true),
                    Some("IGNORE") => Some(false),
                    _ => return Err(invalid("Invalid CSV FileHeaderInfo")),
                };
                Some(Csv {
                    delimiter: delimiter(c.field_delimiter.as_deref())?,
                    multiline: c.allow_quoted_record_delimiter.unwrap_or(false),
                    header,
                    names: vec![],
                    fields: vec![],
                    state: State::Plain,
                })
            }
            (None, Some(j)) if j.type_.as_ref().is_some_and(|v| v.as_str() == "LINES") => None,
            _ => {
                return Err(invalid(
                    "Expected CSV with standard quoting and LF or JSON LINES",
                ));
            }
        };
        Ok(Self {
            csv,
            ..Default::default()
        })
    }

    pub(super) fn next(&mut self, bytes: &mut &[u8], eof: bool) -> S3Result<Option<Row>> {
        while !bytes.is_empty() || (eof && self.size > 0) {
            let b = if let Some((&b, rest)) = bytes.split_first() {
                *bytes = rest;
                b
            } else {
                if self.csv.as_ref().is_some_and(|c| c.state == State::Quoted) {
                    return Err(invalid("Unterminated CSV field"));
                }
                b'\n'
            };
            self.size += 1;
            if self.size > MAX_RECORD + 1 {
                return Err(invalid("Input record exceeds 1 MiB"));
            }
            if let Some(c) = &mut self.csv {
                if !c.push(b, &mut self.field, self.size == 1)? {
                    continue;
                }
                self.size = 0;
                if let Some(row) = c.finish()? {
                    return Ok(Some(row));
                }
            } else if b == b'\n' {
                self.size = 0;
                if self.field.iter().all(u8::is_ascii_whitespace) {
                    self.field.clear();
                    continue;
                }
                let obj: serde_json::Map<String, Value> = serde_json::from_slice(&self.field)
                    .map_err(|_| invalid("Invalid JSON Lines object"))?;
                self.field.clear();
                if obj.len() > MAX_FIELDS {
                    return Err(invalid("Too many JSON fields"));
                }
                return Ok(Some(obj.into_iter().collect()));
            } else {
                self.field.push(b);
            }
        }
        Ok(None)
    }
}

impl Csv {
    fn push(&mut self, b: u8, field: &mut Vec<u8>, first: bool) -> S3Result<bool> {
        use State::*;
        match self.state {
            Comment => return Ok(b == b'\n'),
            Plain if first && b == b'#' => self.state = Comment,
            Plain if b == b'"' && field.is_empty() => self.state = Quoted,
            Quoted if b == b'"' => self.state = Closed,
            Quoted if b == b'\n' && !self.multiline => {
                return Err(invalid("Unexpected newline in quoted field"));
            }
            Quoted => field.push(b),
            Closed if b == b'"' => {
                field.push(b);
                self.state = Quoted;
            }
            Cr if b != b'\n' => return Err(invalid("Invalid CSV line ending")),
            _ if b == b'\r' => self.state = Cr,
            _ if b == self.delimiter || b == b'\n' => {
                if self.fields.len() >= MAX_FIELDS {
                    return Err(invalid("Too many CSV fields"));
                }
                self.fields.push(
                    String::from_utf8(std::mem::take(field))
                        .map_err(|_| invalid("Expected UTF-8 CSV"))?,
                );
                self.state = Plain;
                return Ok(b == b'\n');
            }
            Plain if b != b'"' => field.push(b),
            _ => return Err(invalid("Invalid CSV quoting")),
        }
        Ok(false)
    }
    fn finish(&mut self) -> S3Result<Option<Row>> {
        if self.state == State::Comment {
            self.state = State::Plain;
            return Ok(None);
        }
        if let Some(use_names) = self.header.take() {
            if use_names {
                let mut seen = HashSet::new();
                if self.fields.iter().any(|s| s.is_empty() || !seen.insert(s)) {
                    return Err(invalid("Invalid CSV header"));
                }
                self.names = std::mem::take(&mut self.fields);
            } else {
                self.fields.clear();
            }
            return Ok(None);
        }
        if !self.names.is_empty() && self.names.len() != self.fields.len() {
            return Err(invalid("CSV fields do not match header"));
        }
        Ok(Some(
            self.fields
                .drain(..)
                .enumerate()
                .map(|(i, v)| {
                    (
                        self.names
                            .get(i)
                            .cloned()
                            .unwrap_or_else(|| format!("_{}", i + 1)),
                        Value::String(v),
                    )
                })
                .collect(),
        ))
    }
}

pub(super) enum Output {
    Json(String),
    Csv {
        delimiter: char,
        always: bool,
        end: String,
    },
}
impl Output {
    pub(super) fn new(o: &OutputSerialization) -> S3Result<Self> {
        let end = |s: &Option<String>| match s.as_deref().unwrap_or("\n") {
            s if s.chars().count() == 1 || s == "\r\n" => Ok(s.to_owned()),
            _ => Err(invalid("Invalid record delimiter")),
        };
        match (&o.csv, &o.json) {
            (None, Some(j)) => Ok(Self::Json(end(&j.record_delimiter)?)),
            (Some(c), None)
                if c.quote_character.as_deref().unwrap_or("\"") == "\""
                    && c.quote_escape_character.as_deref().unwrap_or("\"") == "\"" =>
            {
                let always = match c.quote_fields.as_ref().map(|v| v.as_str()) {
                    None | Some("ASNEEDED") => false,
                    Some("ALWAYS") => true,
                    _ => return Err(invalid("Invalid QuoteFields")),
                };
                Ok(Self::Csv {
                    delimiter: delimiter(c.field_delimiter.as_deref())? as char,
                    always,
                    end: end(&c.record_delimiter)?,
                })
            }
            _ => Err(invalid("Expected CSV with standard quoting or JSON output")),
        }
    }
    pub(super) fn encode<'a>(
        &self,
        fields: impl IntoIterator<Item = S3Result<(&'a str, Value)>>,
    ) -> S3Result<Bytes> {
        let mut text = String::new();
        if matches!(self, Self::Json(_)) {
            text.push('{');
        }
        for (i, field) in fields.into_iter().enumerate() {
            let (name, value) = field?;
            match self {
                Self::Json(_) => {
                    if i > 0 {
                        text.push(',');
                    }
                    text.push_str(&Value::String(name.into()).to_string());
                    text.push(':');
                    text.push_str(&value.to_string());
                }
                Self::Csv {
                    delimiter,
                    always,
                    end,
                } => {
                    if i > 0 {
                        text.push(*delimiter);
                    }
                    let s = match value {
                        Value::Null => String::new(),
                        Value::String(s) => s,
                        v => v.to_string(),
                    };
                    if *always
                        || s.contains([*delimiter, '"', '\n', '\r'])
                        || s.contains(end)
                        || (i == 0 && s.starts_with('#'))
                    {
                        text.push('"');
                        text.push_str(&s.replace('"', "\"\""));
                        text.push('"');
                    } else {
                        text.push_str(&s);
                    }
                }
            }
            if text.len() > MAX_RECORD {
                return Err(invalid("Output record exceeds 1 MiB"));
            }
        }
        match self {
            Self::Json(end) => {
                text.push('}');
                text.push_str(end);
            }
            Self::Csv { end, .. } => text.push_str(end),
        }
        Ok(Bytes::from(text))
    }
}
