use http::{HeaderMap, header};
use s3s::{S3Result, dto::ETagCondition};
use sea_orm::{ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, QuerySelect};

use super::{AppError, AppResult, PublicationObject, object, object_version};

#[derive(Debug, Clone)]
pub(crate) enum WriteCondition {
    Match(ETagCondition),
    NoneMatch(ETagCondition),
}

pub(crate) fn parse(
    headers: &HeaderMap,
    if_match: Option<&ETagCondition>,
    if_none_match: Option<&ETagCondition>,
) -> S3Result<Option<WriteCondition>> {
    let invalid = || s3s::s3_error!(InvalidRequest, "invalid or conflicting write conditions");
    let read = |name: header::HeaderName, typed: Option<&ETagCondition>| {
        let mut values = headers.get_all(name).iter();
        let condition = if let Some(value) = values.next() {
            let raw = ETagCondition::parse_http_header(value.as_bytes()).map_err(|_| invalid())?;
            if values.next().is_some() || typed.is_some_and(|condition| condition != &raw) {
                return Err(invalid());
            }
            Some(raw)
        } else {
            typed.cloned()
        };
        // s3s accepts embedded quotes, including a list like `"a", "b"`, as one ETag.
        if let Some(ETagCondition::ETag(tag)) = &condition
            && tag
                .value()
                .bytes()
                .any(|b| !b.is_ascii_graphic() || b == b'"')
        {
            return Err(invalid());
        }
        Ok(condition)
    };
    match (
        read(header::IF_MATCH, if_match)?,
        read(header::IF_NONE_MATCH, if_none_match)?,
    ) {
        (None, None) => Ok(None),
        (Some(value), None) => Ok(Some(WriteCondition::Match(value))),
        (None, Some(value)) => Ok(Some(WriteCondition::NoneMatch(value))),
        (Some(_), Some(_)) => Err(invalid()),
    }
}

impl WriteCondition {
    pub(super) async fn check(
        &self,
        db: &DatabaseTransaction,
        target: &PublicationObject,
        current: Option<&object_version::Model>,
    ) -> AppResult<()> {
        let query = object::Entity::find()
            .select_only()
            .column(object::Column::Etag);
        let etag: Option<String> = match current {
            Some(row) => match &row.object_id {
                None => None, // A current delete marker hides all prior content.
                Some(id) => {
                    query
                        .filter(object::Column::Id.eq(id))
                        .into_tuple()
                        .one(db)
                        .await?
                }
            },
            None => {
                query
                    .filter(object::Column::Bucket.eq(&target.bucket))
                    .filter(object::Column::Key.eq(&target.key))
                    .filter(crate::store::object::legacy_current())
                    .into_tuple()
                    .one(db)
                    .await?
            }
        };
        let satisfied = match self {
            Self::Match(ETagCondition::Any) => etag.is_some(),
            Self::NoneMatch(ETagCondition::Any) => etag.is_none(),
            Self::Match(ETagCondition::ETag(tag)) => {
                etag.is_some() && tag.as_strong() == etag.as_deref()
            }
            Self::NoneMatch(ETagCondition::ETag(tag)) => Some(tag.value()) != etag.as_deref(),
        };
        if !satisfied {
            return Err(AppError::InvalidArgument(
                crate::error::WRITE_PRECONDITION_FAILED.into(),
            ));
        }
        Ok(())
    }
}
