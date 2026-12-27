use super::*;
use crate::s3::ops::select::S3Error;
use std::collections::VecDeque;

fn syntax() -> S3Error {
    invalid("Invalid or unsupported Select SQL expression")
}
struct Parser<'a> {
    tokens: VecDeque<&'a str>,
    qualifiers: Vec<String>,
}

pub(super) fn parse(mut sql: &str) -> S3Result<Query> {
    if sql.len() > 65536 {
        return Err(syntax());
    }
    let mut tokens = VecDeque::new();
    while !sql.trim_start().is_empty() {
        sql = sql.trim_start();
        let mut chars = sql.char_indices().peekable();
        let (_, first) = chars.next().unwrap();
        match first {
            '\'' | '"' => loop {
                let (_, c) = chars.next().ok_or_else(syntax)?;
                if c == first && chars.next_if(|(_, next)| *next == first).is_none() {
                    break;
                }
            },
            '!' | '<' | '>' => {
                chars.next_if(|(_, c)| *c == '=' || (first == '<' && *c == '>'));
            }
            c if c.is_ascii_digit() || c == '-' => {
                while chars.next_if(|(_, c)| c.is_ascii_digit()).is_some() {}
                if chars.next_if(|(_, c)| *c == '.').is_some() {
                    while chars.next_if(|(_, c)| c.is_ascii_digit()).is_some() {}
                }
            }
            c if c.is_alphabetic() || c == '_' => {
                while chars
                    .next_if(|(_, c)| c.is_alphanumeric() || *c == '_')
                    .is_some()
                {}
            }
            '.' | '*' | '=' | ',' | '(' | ')' | '[' | ']' | ';' => {}
            _ => return Err(syntax()),
        }
        let end = chars.next().map_or(sql.len(), |(i, _)| i);
        tokens.push_back(&sql[..end]);
        if tokens.len() > 256 {
            return Err(syntax());
        }
        sql = &sql[end..];
    }
    Parser {
        tokens,
        qualifiers: vec![],
    }
    .query()
}

impl<'a> Parser<'a> {
    fn at(&self, s: &str) -> bool {
        self.tokens
            .front()
            .is_some_and(|t| t.eq_ignore_ascii_case(s))
    }
    fn take(&mut self, s: &str) -> bool {
        if !self.at(s) {
            return false;
        }
        self.tokens.pop_front();
        true
    }
    fn require(&mut self, s: &str) -> S3Result<()> {
        if self.take(s) { Ok(()) } else { Err(syntax()) }
    }
    fn pop(&mut self) -> S3Result<&'a str> {
        self.tokens.pop_front().ok_or_else(syntax)
    }
    fn name(&mut self) -> S3Result<String> {
        let t = self.pop()?;
        if t.starts_with('"') && t.len() > 2 {
            Ok(t[1..t.len() - 1].replace("\"\"", "\""))
        } else if t.starts_with(|c: char| c.is_alphabetic() || c == '_') {
            Ok(t.into())
        } else {
            Err(syntax())
        }
    }
    fn query(mut self) -> S3Result<Query> {
        self.require("select")?;
        let projection = if self.take("*") {
            Projection::All
        } else if self.tokens.get(1) == Some(&".") && self.tokens.get(2) == Some(&"*") {
            let name = self.name()?;
            self.qualifiers.push(name);
            self.require(".")?;
            self.require("*")?;
            Projection::All
        } else if self.at("count") && self.tokens.get(1) == Some(&"(") {
            self.pop()?;
            self.require("(")?;
            self.require("*")?;
            self.require(")")?;
            Projection::Count(if self.take("as") {
                self.name()?
            } else {
                "_1".into()
            })
        } else {
            let mut fields = vec![];
            loop {
                let expr = self.expr()?;
                let name = if self.take("as") {
                    self.name()?
                } else if let Expr::Field(name, _) = &expr {
                    name.clone()
                } else {
                    format!("_{}", fields.len() + 1)
                };
                if fields.iter().any(|(other, _)| other == &name) {
                    return Err(syntax());
                }
                fields.push((name, expr));
                if !self.take(",") {
                    break;
                }
            }
            Projection::Fields(fields)
        };
        self.require("from")?;
        self.require("s3object")?;
        if self.take("[") {
            self.require("*")?;
            self.require("]")?;
        }
        let alias = if self.take("as")
            || (!self.tokens.is_empty() && !self.at("where") && !self.at("limit") && !self.at(";"))
        {
            self.name()?
        } else {
            "s3object".into()
        };
        let filter = if self.take("where") {
            Some(self.condition(0)?)
        } else {
            None
        };
        let remaining = if self.take("limit") {
            self.pop()?.parse::<u64>().map_err(|_| syntax())?
        } else {
            u64::MAX
        };
        self.take(";");
        if !self.tokens.is_empty()
            || self
                .qualifiers
                .iter()
                .any(|q| !q.eq_ignore_ascii_case(&alias))
        {
            return Err(syntax());
        }
        Ok(Query {
            projection,
            filter,
            remaining,
            matched: 0,
        })
    }
    fn expr(&mut self) -> S3Result<Expr> {
        if self.at("cast") && self.tokens.get(1) == Some(&"(") {
            self.pop()?;
            self.require("(")?;
            let value = Box::new(self.atom()?);
            self.require("as")?;
            let cast = if self.take("int") || self.take("integer") {
                Expr::Integer(value)
            } else if self.take("float") || self.take("double") {
                Expr::Float(value)
            } else {
                return Err(syntax());
            };
            self.require(")")?;
            return Ok(cast);
        }
        self.atom()
    }
    fn atom(&mut self) -> S3Result<Expr> {
        let token = *self.tokens.front().ok_or_else(syntax)?;
        if token.starts_with('\'') {
            self.pop()?;
            return Ok(Expr::Literal(
                token[1..token.len() - 1].replace("''", "'").into(),
            ));
        }
        if self.take("null") {
            return Ok(Expr::Literal(Value::Null));
        }
        if self.take("true") {
            return Ok(Expr::Literal(true.into()));
        }
        if self.take("false") {
            return Ok(Expr::Literal(false.into()));
        }
        if token.starts_with(|c: char| c.is_ascii_digit() || c == '-') {
            self.pop()?;
            return Ok(Expr::Literal(
                serde_json::from_str(token).map_err(|_| syntax())?,
            ));
        }
        let mut quoted = token.starts_with('"');
        let mut name = self.name()?;
        if self.take(".") {
            self.qualifiers.push(name);
            quoted = self.tokens.front().is_some_and(|t| t.starts_with('"'));
            name = self.name()?;
        }
        Ok(Expr::Field(name, quoted))
    }
    fn condition(&mut self, depth: u8) -> S3Result<Condition> {
        if depth > 16 {
            return Err(syntax());
        }
        let mut alternatives = vec![];
        loop {
            let mut terms = vec![];
            loop {
                let term = if self.take("(") {
                    let group = self.condition(depth + 1)?;
                    self.require(")")?;
                    group
                } else {
                    let left = self.expr()?;
                    if self.take("is") {
                        let not = self.take("not");
                        self.require("null")?;
                        Condition::Null(left, not)
                    } else {
                        let op = self.pop()?;
                        if !matches!(op, "=" | "!=" | "<>" | "<" | "<=" | ">" | ">=") {
                            return Err(syntax());
                        }
                        Condition::Compare(left, op.into(), self.expr()?)
                    }
                };
                terms.push(term);
                if !self.take("and") {
                    break;
                }
            }
            alternatives.push(Condition::And(terms));
            if !self.take("or") {
                break;
            }
        }
        Ok(Condition::Or(alternatives))
    }
}
