use sea_orm_migration::prelude::*;
use sea_orm_migration::schema::*;
use sea_orm_migration::sea_orm::DatabaseBackend;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .alter_table(
                Table::alter()
                    .table(Page::Table)
                    .add_column(timestamp_null(Page::DanmakuLastSyncedAt))
                    .to_owned(),
            )
            .await?;
        // PostgreSQL 上 CURRENT_TIMESTAMP 为 timestamptz，写入 timestamp 列时会按会话时区
        // 转换为墙钟时间，需显式换算为 UTC 以与 SQLite 的 UTC 存储语义保持一致
        let now_sql = if manager.get_database_backend() == DatabaseBackend::Postgres {
            "(CURRENT_TIMESTAMP AT TIME ZONE 'UTC')::timestamp"
        } else {
            "CURRENT_TIMESTAMP"
        };
        manager
            .get_connection()
            .execute_unprepared(&format!(
                "UPDATE page SET danmaku_last_synced_at = {now_sql} WHERE ((download_status >> 9) & 7) = 7"
            ))
            .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .alter_table(
                Table::alter()
                    .table(Page::Table)
                    .drop_column(Page::DanmakuLastSyncedAt)
                    .to_owned(),
            )
            .await
    }
}

#[derive(DeriveIden)]
enum Page {
    Table,
    DanmakuLastSyncedAt,
}
