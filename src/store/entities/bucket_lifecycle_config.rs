use sea_orm::{QueryFilter, entity::prelude::*};

/// Projection of buckets with a lifecycle revision, including tombstones.
#[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
#[sea_orm(table_name = "buckets")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false, column_name = "name")]
    pub bucket: String,
    #[sea_orm(column_name = "lifecycle_json")]
    pub canonical_json: Option<String>,
    #[sea_orm(column_name = "lifecycle_revision")]
    pub revision: i64,
    #[sea_orm(column_name = "lifecycle_scan_cursor")]
    pub scan_cursor: Option<String>,
    #[sea_orm(column_name = "lifecycle_scan_lease_epoch")]
    pub scan_lease_epoch: i64,
    #[sea_orm(column_name = "lifecycle_scan_lease_until")]
    pub scan_lease_until: Option<DateTimeUtc>,
    #[sea_orm(column_name = "lifecycle_created_at")]
    pub created_at: DateTimeUtc,
    #[sea_orm(column_name = "lifecycle_updated_at")]
    pub updated_at: DateTimeUtc,
    #[sea_orm(column_name = "lifecycle_last_scanned_at")]
    pub last_scanned_at: Option<DateTimeUtc>,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl Entity {
    pub fn configured() -> sea_orm::Select<Self> {
        Self::find().filter(Column::Revision.is_not_null())
    }
}

impl ActiveModelBehavior for ActiveModel {}
