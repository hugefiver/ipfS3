use sea_orm::entity::prelude::*;

/// Projection of the CORS fields of a configured bucket.
#[derive(Clone, Debug, Eq, PartialEq, DeriveEntityModel)]
#[sea_orm(table_name = "buckets")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false, column_name = "name")]
    pub bucket: String,
    #[sea_orm(column_name = "cors_json")]
    pub canonical_json: String,
    #[sea_orm(column_name = "cors_created_at")]
    pub created_at: DateTimeUtc,
    #[sea_orm(column_name = "cors_updated_at")]
    pub updated_at: DateTimeUtc,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}
