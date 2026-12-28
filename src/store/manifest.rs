use crate::error::{AppError, AppResult};
use crate::pinning::tags::{ObjectTag, validate_tag_set};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// An absent tag set is unknown or not visible to the reader.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct File {
    pub path: String,
    pub cid: String,
    pub size: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tags: Option<Vec<ObjectTag>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http: Option<Value>,
}

pub(crate) const HTTP_FIELDS: &str = "ipfs-s3:http";

impl File {
    pub(crate) fn from_parts(
        path: String,
        cid: String,
        size: i64,
        content_type: Option<String>,
        metadata: Option<Value>,
        mut tags: Option<Vec<ObjectTag>>,
    ) -> Self {
        let mut metadata = metadata.and_then(|value| match value {
            Value::Object(map) => Some(map),
            _ => None,
        });
        let http = metadata.as_mut().and_then(|map| map.remove(HTTP_FIELDS));
        let metadata = metadata.and_then(|mut map| {
            map.retain(|key, value| !key.contains(':') && value.is_string());
            (!map.is_empty()).then_some(Value::Object(map))
        });
        if let Some(tags) = &mut tags {
            tags.retain(|tag| !tag.key.starts_with("ipfs-s3:"));
            tags.sort_by(|left, right| left.key.cmp(&right.key));
        }
        let mut file = Self {
            path,
            cid,
            size,
            content_type,
            metadata,
            tags,
            http,
        };
        file.normalize_http();
        file
    }

    pub(crate) fn normalize_http(&mut self) {
        if let Some(Value::Object(fields)) = &mut self.http {
            fields.retain(|_, value| !value.is_null());
            if fields.is_empty() {
                self.http = None;
            }
        }
    }

    pub(crate) fn validate(&self) -> AppResult<()> {
        let invalid = || AppError::InvalidArgument("invalid manifest attributes".into());
        let header = |value: &str| http::HeaderValue::from_str(value).map_err(|_| invalid());
        if let Some(value) = &self.content_type {
            header(value)?;
        }
        if let Some(metadata) = &self.metadata {
            for (name, value) in metadata.as_object().ok_or_else(invalid)? {
                http::HeaderName::from_bytes(name.as_bytes()).map_err(|_| invalid())?;
                header(value.as_str().ok_or_else(invalid)?)?;
            }
        }
        if let Some(fields) = &self.http {
            for (name, value) in fields.as_object().ok_or_else(invalid)? {
                if !matches!(
                    name.as_str(),
                    "cache_control"
                        | "content_disposition"
                        | "content_encoding"
                        | "content_language"
                        | "expires"
                ) {
                    return Err(invalid());
                }
                if !value.is_null() {
                    let text = value.as_str().ok_or_else(invalid)?;
                    header(text)?;
                    if name == "expires" {
                        s3s::dto::Timestamp::parse(s3s::dto::TimestampFormat::DateTime, text)
                            .map_err(|_| invalid())?;
                    }
                }
            }
        }
        if let Some(tags) = &self.tags {
            if tags.iter().any(|tag| tag.key.starts_with("ipfs-s3:")) {
                return Err(invalid());
            }
            validate_tag_set(tags).map_err(|_| invalid())?;
        }
        Ok(())
    }

    pub(crate) fn stored_metadata(&self) -> Option<Value> {
        let mut metadata = self.metadata.clone();
        if let Some(fields) = &self.http {
            metadata.get_or_insert_with(|| serde_json::json!({}))[HTTP_FIELDS] = fields.clone();
        }
        metadata
    }
}
