use super::{extract_custom_metadata, object};
use s3s::dto::{
    CopyObjectInput, CreateMultipartUploadInput, GetObjectInput, GetObjectOutput, HeadObjectInput,
    HeadObjectOutput, MetadataDirective, PutObjectInput, Timestamp,
};
use s3s::{S3Request, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

// A colon keeps this namespace outside the x-amz-meta-* header names.
use crate::store::manifest::HTTP_FIELDS as KEY;

#[derive(Default, PartialEq, Serialize, Deserialize)]
struct Stored {
    #[serde(skip_serializing_if = "Option::is_none")]
    cache_control: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    content_disposition: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    content_encoding: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    content_language: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    expires: Option<Timestamp>,
}

fn stored_encoding(value: &str) -> Option<String> {
    let encodings = value
        .split(',')
        .map(str::trim)
        .filter(|v| !v.eq_ignore_ascii_case("aws-chunked"))
        .collect::<Vec<_>>()
        .join(", ");
    (!encodings.is_empty()).then_some(encodings)
}

// s3s exposes the same headers on three distinct request DTOs.
macro_rules! write_metadata {
    ($name:ident, $input:ty) => {
        pub(in crate::s3::ops) fn $name(req: &S3Request<$input>) -> S3Result<Option<Value>> {
            let input = &req.input;
            let stored = Stored {
                cache_control: input.cache_control.clone(),
                content_disposition: input.content_disposition.clone(),
                content_encoding: input.content_encoding.as_deref().and_then(stored_encoding),
                content_language: input.content_language.clone(),
                expires: input.expires.clone(),
            };
            let mut metadata = extract_custom_metadata(&req.headers);
            if stored != Stored::default() {
                metadata.get_or_insert_with(|| json!({}))[KEY] =
                    serde_json::to_value(stored).map_err(|_| s3_error!(InternalError))?;
            }
            Ok(metadata)
        }
    };
}

write_metadata!(put, PutObjectInput);
write_metadata!(multipart, CreateMultipartUploadInput);
write_metadata!(replacement, CopyObjectInput);

pub(super) fn copy(
    req: &S3Request<CopyObjectInput>,
    source: &object::Model,
) -> S3Result<(Option<String>, Option<Value>)> {
    match req
        .input
        .metadata_directive
        .as_ref()
        .map(MetadataDirective::as_str)
    {
        None | Some(MetadataDirective::COPY) => {
            Ok((source.content_type.clone(), source.metadata.clone()))
        }
        Some(MetadataDirective::REPLACE) => {
            let mut metadata = replacement(req)?;
            // Preserve private entries such as the multipart layout, never user strings.
            if let Some(fields) = source.metadata.as_ref().and_then(Value::as_object) {
                for (key, value) in fields {
                    if key != KEY && !value.is_string() {
                        metadata.get_or_insert_with(|| json!({}))[key] = value.clone();
                    }
                }
            }
            Ok((req.input.content_type.clone(), metadata))
        }
        _ => Err(s3_error!(InvalidArgument, "Invalid metadata directive")),
    }
}

pub(super) struct Properties {
    content_type: Option<String>,
    fields: Stored,
    requires_proxy: bool,
}

impl Properties {
    fn resolve<T>(
        req: &S3Request<T>,
        obj: &object::Model,
        content_type: Option<String>,
        overrides: Stored,
    ) -> S3Result<Self> {
        let overridden = content_type.is_some() || overrides != Stored::default();
        if overridden && req.credentials.is_none() {
            return Err(s3_error!(
                AccessDenied,
                "Response overrides require a signature"
            ));
        }
        let stored = obj.metadata.as_ref().and_then(|m| m.get(KEY));
        let fields = stored
            .map(Stored::deserialize)
            .transpose()
            .map_err(|_| s3_error!(InternalError))?
            .unwrap_or_default();
        let customer_key = req
            .headers
            .contains_key("x-amz-server-side-encryption-customer-key");
        Ok(Self {
            requires_proxy: overridden || stored.is_some(),
            content_type: content_type.or_else(|| obj.content_type.clone()),
            fields: Stored {
                cache_control: if customer_key {
                    Some("no-store".into())
                } else {
                    overrides.cache_control.or(fields.cache_control)
                },
                content_disposition: overrides.content_disposition.or(fields.content_disposition),
                content_encoding: overrides.content_encoding.or(fields.content_encoding),
                content_language: overrides.content_language.or(fields.content_language),
                expires: overrides.expires.or(fields.expires),
            },
        })
    }

    pub(super) fn requires_proxy(&self) -> bool {
        self.requires_proxy
    }
}

pub(super) fn get(req: &S3Request<GetObjectInput>, obj: &object::Model) -> S3Result<Properties> {
    // s3s validates the GET overrides before invoking the handler.
    let input = &req.input;
    Properties::resolve(
        req,
        obj,
        input.response_content_type.clone(),
        Stored {
            cache_control: input.response_cache_control.clone(),
            content_disposition: input.response_content_disposition.clone(),
            content_encoding: input.response_content_encoding.clone(),
            content_language: input.response_content_language.clone(),
            expires: input.response_expires.clone(),
        },
    )
}

pub(super) fn head(req: &S3Request<HeadObjectInput>, obj: &object::Model) -> S3Result<Properties> {
    let input = &req.input;
    let header = |value: &Option<String>| {
        if let Some(value) = value {
            http::HeaderValue::from_str(value)
                .map_err(|_| s3_error!(InvalidArgument, "Invalid response header"))?;
        }
        Ok::<_, s3s::S3Error>(value.clone())
    };
    Properties::resolve(
        req,
        obj,
        header(&input.response_content_type)?,
        Stored {
            cache_control: header(&input.response_cache_control)?,
            content_disposition: header(&input.response_content_disposition)?,
            content_encoding: header(&input.response_content_encoding)?,
            content_language: header(&input.response_content_language)?,
            expires: input.response_expires.clone(),
        },
    )
}

macro_rules! read_properties {
    ($output:ty) => {
        impl From<Properties> for $output {
            fn from(props: Properties) -> Self {
                Self {
                    content_type: props.content_type,
                    cache_control: props.fields.cache_control,
                    content_disposition: props.fields.content_disposition,
                    content_encoding: props.fields.content_encoding,
                    content_language: props.fields.content_language,
                    expires: props.fields.expires,
                    ..Self::default()
                }
            }
        }
    };
}

read_properties!(GetObjectOutput);
read_properties!(HeadObjectOutput);
