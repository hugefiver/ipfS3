mod parser;
use super::{Bytes, Output, S3Result, format::Row, invalid};
use serde_json::Value;
use std::cmp::Ordering;

pub(super) struct Query {
    projection: Projection,
    filter: Option<Condition>,
    remaining: u64,
    matched: u64,
}

enum Projection {
    All,
    Fields(Vec<(String, Expr)>),
    Count(String),
}
enum Condition {
    And(Vec<Self>),
    Or(Vec<Self>),
    Null(Expr, bool),
    Compare(Expr, String, Expr),
}
enum Expr {
    Literal(Value),
    Field(String, bool),
    Integer(Box<Self>),
    Float(Box<Self>),
}

impl Query {
    pub(super) fn parse(s: &str) -> S3Result<Self> {
        parser::parse(s)
    }
    pub(super) fn done(&self) -> bool {
        self.remaining == 0
    }
    pub(super) fn evaluate(&mut self, row: &Row, out: &Output) -> S3Result<Option<Bytes>> {
        if let Some(filter) = &self.filter
            && !filter.matches(row)?
        {
            return Ok(None);
        }
        self.matched += 1;
        let record = match &self.projection {
            Projection::Count(_) => return Ok(None),
            Projection::All => {
                out.encode(row.iter().map(|(name, v)| Ok((name.as_str(), v.clone()))))?
            }
            Projection::Fields(fields) => out.encode(
                fields
                    .iter()
                    .map(|(name, e)| Ok((name.as_str(), e.value(row)?))),
            )?,
        };
        self.remaining -= 1;
        Ok(Some(record))
    }
    pub(super) fn aggregate(&mut self, out: &Output) -> S3Result<Option<Bytes>> {
        self.remaining = 0;
        match &self.projection {
            Projection::Count(name) => out
                .encode([Ok((name.as_str(), self.matched.into()))])
                .map(Some),
            _ => Ok(None),
        }
    }
}

impl Condition {
    fn matches(&self, row: &Row) -> S3Result<bool> {
        match self {
            Self::And(terms) => {
                for term in terms {
                    if !term.matches(row)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            Self::Or(terms) => {
                for term in terms {
                    if term.matches(row)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            Self::Null(e, not) => Ok(e.value(row)?.is_null() != *not),
            Self::Compare(left, op, right) => {
                let a = left.value(row)?;
                let b = right.value(row)?;
                let order = match (&a, &b) {
                    (Value::Null, _) | (_, Value::Null) => return Ok(false),
                    (Value::String(a), Value::String(b)) => a.cmp(b),
                    (Value::Bool(a), Value::Bool(b)) => a.cmp(b),
                    (Value::Number(a), Value::Number(b)) => {
                        let int = |v: &serde_json::Number| {
                            v.as_i64()
                                .map(i128::from)
                                .or_else(|| v.as_u64().map(i128::from))
                        };
                        match (int(a), int(b)) {
                            (Some(a), Some(b)) => a.cmp(&b),
                            _ => a
                                .as_f64()
                                .unwrap()
                                .partial_cmp(&b.as_f64().unwrap())
                                .unwrap(),
                        }
                    }
                    _ => {
                        return Err(invalid(
                            "Cannot compare values of different or complex types; use CAST",
                        ));
                    }
                };
                Ok(match op.as_str() {
                    "=" => order == Ordering::Equal,
                    "!=" | "<>" => order != Ordering::Equal,
                    "<" => order.is_lt(),
                    "<=" => order.is_le(),
                    ">" => order.is_gt(),
                    ">=" => order.is_ge(),
                    _ => unreachable!(),
                })
            }
        }
    }
}

impl Expr {
    fn value(&self, row: &Row) -> S3Result<Value> {
        match self {
            Self::Literal(v) => Ok(v.clone()),
            Self::Field(name, quoted) => {
                if !quoted
                    && let Some(n) = name.strip_prefix('_').and_then(|s| s.parse::<usize>().ok())
                    && n > 0
                {
                    return Ok(row.get(n - 1).map_or(Value::Null, |(_, v)| v.clone()));
                }
                let mut values = row.iter().filter(|(key, _)| {
                    if *quoted {
                        key == name
                    } else {
                        key.eq_ignore_ascii_case(name)
                    }
                });
                let Some((_, v)) = values.next() else {
                    return Ok(Value::Null);
                };
                if values.next().is_some() {
                    return Err(invalid("Ambiguous field name"));
                }
                Ok(v.clone())
            }
            Self::Integer(e) | Self::Float(e) => {
                let value = e.value(row)?;
                let text = match value {
                    Value::Null => return Ok(Value::Null),
                    Value::Number(v) => v.to_string(),
                    Value::String(s) => s,
                    _ => return Err(invalid("Expected a number")),
                };
                if matches!(self, Self::Integer(_)) {
                    text.trim()
                        .parse::<i64>()
                        .map(Value::from)
                        .map_err(|_| invalid("Invalid integer"))
                } else {
                    text.trim()
                        .parse::<f64>()
                        .ok()
                        .filter(|n| n.is_finite())
                        .map(Value::from)
                        .ok_or_else(|| invalid("Invalid float"))
                }
            }
        }
    }
}
