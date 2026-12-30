use sea_orm_migration::prelude::*;
use sea_orm_migration::schema::*;
use sea_orm_migration::sea_orm::DatabaseBackend;

use crate::utc_now_default;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let db = manager.get_connection();
        manager
            .create_table(
                Table::create()
                    .table(Manga::Table)
                    .if_not_exists()
                    .col(
                        ColumnDef::new(Manga::Id)
                            .integer()
                            .not_null()
                            .auto_increment()
                            .primary_key(),
                    )
                    .col(ColumnDef::new(Manga::ComicId).big_unsigned().unique_key().not_null())
                    .col(ColumnDef::new(Manga::Name).string().not_null())
                    .col(ColumnDef::new(Manga::Path).string().not_null())
                    .col(
                        ColumnDef::new(Manga::CreatedAt)
                            .timestamp()
                            .default(utc_now_default(manager))
                            .not_null(),
                    )
                    .col(
                        ColumnDef::new(Manga::LatestRowAt)
                            .timestamp()
                            .default("1970-01-01 00:00:00")
                            .not_null(),
                    )
                    .col(json_null(Manga::Rule))
                    .col(json_null(Manga::FilterOption))
                    .col(ColumnDef::new(Manga::Enabled).boolean().not_null().default(false))
                    .to_owned(),
            )
            .await?;
        manager
            .alter_table(
                Table::alter()
                    .table(Video::Table)
                    .add_column(ColumnDef::new(Video::MangaId).unsigned().null())
                    .to_owned(),
            )
            .await?;
        manager
            .alter_table(
                Table::alter()
                    .table(Video::Table)
                    .add_column(ColumnDef::new(Video::EpisodeNumber).integer().null())
                    .to_owned(),
            )
            .await?;
        manager
            .alter_table(
                Table::alter()
                    .table(Video::Table)
                    .add_column(boolean(Video::IsLocked).default(false).not_null())
                    .to_owned(),
            )
            .await?;
        manager
            .drop_index(Index::drop().table(Video::Table).name("idx_video_unique").to_owned())
            .await?;
        match manager.get_database_backend() {
            DatabaseBackend::Sqlite => {
                db.execute_unprepared("CREATE UNIQUE INDEX `idx_video_unique` ON `video` (ifnull(`collection_id`, -1), ifnull(`favorite_id`, -1), ifnull(`watch_later_id`, -1), ifnull(`submission_id`, -1), ifnull(`manga_id`, -1), `bvid`)")
                    .await?;
            }
            DatabaseBackend::Postgres => {
                db.execute_unprepared("CREATE UNIQUE INDEX idx_video_unique ON video (COALESCE(collection_id, -1), COALESCE(favorite_id, -1), COALESCE(watch_later_id, -1), COALESCE(submission_id, -1), COALESCE(manga_id, -1), bvid)")
                    .await?;
            }
            _ => unreachable!(),
        }
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let db = manager.get_connection();
        manager
            .drop_index(Index::drop().table(Video::Table).name("idx_video_unique").to_owned())
            .await?;
        // 与其它视频源回滚一致：先清理漫画源关联的视频与分页，避免回滚后留下孤儿记录，
        // 也避免重建不含 manga_id 的唯一索引时出现冲突。
        db.execute_unprepared("DELETE FROM page WHERE video_id IN (SELECT id FROM video WHERE manga_id IS NOT NULL)")
            .await?;
        db.execute_unprepared("DELETE FROM video WHERE manga_id IS NOT NULL")
            .await?;
        manager
            .alter_table(
                Table::alter()
                    .table(Video::Table)
                    .drop_column(Video::IsLocked)
                    .to_owned(),
            )
            .await?;
        manager
            .alter_table(
                Table::alter()
                    .table(Video::Table)
                    .drop_column(Video::EpisodeNumber)
                    .to_owned(),
            )
            .await?;
        manager
            .alter_table(
                Table::alter()
                    .table(Video::Table)
                    .drop_column(Video::MangaId)
                    .to_owned(),
            )
            .await?;
        match manager.get_database_backend() {
            DatabaseBackend::Sqlite => {
                db.execute_unprepared("CREATE UNIQUE INDEX `idx_video_unique` ON `video` (ifnull(`collection_id`, -1), ifnull(`favorite_id`, -1), ifnull(`watch_later_id`, -1), ifnull(`submission_id`, -1), `bvid`)")
                    .await?;
            }
            DatabaseBackend::Postgres => {
                db.execute_unprepared("CREATE UNIQUE INDEX idx_video_unique ON video (COALESCE(collection_id, -1), COALESCE(favorite_id, -1), COALESCE(watch_later_id, -1), COALESCE(submission_id, -1), bvid)")
                    .await?;
            }
            _ => unreachable!(),
        }
        manager.drop_table(Table::drop().table(Manga::Table).to_owned()).await
    }
}

#[derive(DeriveIden)]
enum Manga {
    Table,
    Id,
    ComicId,
    Name,
    Path,
    CreatedAt,
    LatestRowAt,
    Rule,
    FilterOption,
    Enabled,
}

#[derive(DeriveIden)]
enum Video {
    Table,
    MangaId,
    EpisodeNumber,
    IsLocked,
}
