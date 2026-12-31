use std::borrow::Borrow;

use bili_sync_entity::video;
use bili_sync_migration::SimpleExpr;
use itertools::Itertools;
use sea_orm::{ColumnTrait, Condition, ConnectionTrait, DatabaseTransaction};

use crate::api::request::{StatusFilter, ValidationFilter};
use crate::api::response::{PageInfo, SimplePageInfo, SimpleVideoInfo, VideoInfo};
use crate::utils::status::VideoStatus;

impl StatusFilter {
    pub fn to_video_query(&self) -> Condition {
        let query_builder = VideoStatus::query_builder();
        match self {
            Self::Failed => query_builder.failed(),
            Self::Succeeded => query_builder.succeeded(),
            Self::Waiting => query_builder.waiting(),
        }
    }
}

impl ValidationFilter {
    pub fn to_video_query(&self) -> SimpleExpr {
        // 已真正下载完成的章节(所有子任务均为 STATUS_OK, 即漫画 CBZ 已打包落盘)即使后来被上游重新上锁,
        // 本地 CBZ 仍然有效, 不应因 is_locked 被归到「跳过」或从「有效」中排除。
        // 注意不能只看最高位 completed 标志: 重试次数耗尽(无 CBZ)也会置 completed 位。
        // is_locked=true 只会出现在漫画上, 普通视频的筛选结果不受影响。
        let succeeded_expr: SimpleExpr = (0..5)
            .map(|offset| VideoStatus::query_builder().subtask_succeeded(offset))
            .reduce(|acc, expr| acc.and(expr))
            .expect("5 subtask expressions");
        let completed_locked = video::Column::IsLocked.eq(true).and(succeeded_expr.clone());
        let locked_unfinished = video::Column::IsLocked.eq(true).and(succeeded_expr.not());
        match self {
            ValidationFilter::Invalid => video::Column::Valid.eq(false),
            // 跳过: 有效但不需要下载(且不是已完成且被锁定的章节), 或锁定且尚未完成
            ValidationFilter::Skipped => video::Column::Valid
                .eq(true)
                .and(video::Column::ShouldDownload.eq(false).or(locked_unfinished))
                .and(completed_locked.not()),
            // 正常: 有效且需要下载, 或已完成但被上游重新上锁(本地 CBZ 仍有效), 且不是锁定未完成
            ValidationFilter::Normal => video::Column::Valid.eq(true).and(
                video::Column::ShouldDownload
                    .eq(true)
                    .or(completed_locked)
                    .and(locked_unfinished.not()),
            ),
        }
    }
}

pub trait VideoRecord {
    fn as_id_status_tuple(&self) -> (i32, i64);
}

pub trait PageRecord {
    fn as_id_status_tuple(&self) -> (i32, i64);
}

impl VideoRecord for VideoInfo {
    fn as_id_status_tuple(&self) -> (i32, i64) {
        (self.id, self.download_status)
    }
}

impl VideoRecord for SimpleVideoInfo {
    fn as_id_status_tuple(&self) -> (i32, i64) {
        (self.id, self.download_status)
    }
}

impl PageRecord for PageInfo {
    fn as_id_status_tuple(&self) -> (i32, i64) {
        (self.id, self.download_status)
    }
}

impl PageRecord for SimplePageInfo {
    fn as_id_status_tuple(&self) -> (i32, i64) {
        (self.id, self.download_status)
    }
}

pub async fn update_video_download_status<T>(
    txn: &DatabaseTransaction,
    videos: &[impl Borrow<T>],
    batch_size: Option<usize>,
) -> Result<(), sea_orm::DbErr>
where
    T: VideoRecord,
{
    if videos.is_empty() {
        return Ok(());
    }
    if let Some(size) = batch_size {
        for chunk in videos.chunks(size) {
            execute_video_update_batch(txn, chunk.iter().map(|v| v.borrow().as_id_status_tuple())).await?;
        }
    } else {
        execute_video_update_batch(txn, videos.iter().map(|v| v.borrow().as_id_status_tuple())).await?;
    }
    Ok(())
}

pub async fn update_page_download_status<T>(
    txn: &DatabaseTransaction,
    pages: &[impl Borrow<T>],
    batch_size: Option<usize>,
) -> Result<(), sea_orm::DbErr>
where
    T: PageRecord,
{
    if pages.is_empty() {
        return Ok(());
    }
    if let Some(size) = batch_size {
        for chunk in pages.chunks(size) {
            execute_page_update_batch(txn, chunk.iter().map(|v| v.borrow().as_id_status_tuple())).await?;
        }
    } else {
        execute_page_update_batch(txn, pages.iter().map(|v| v.borrow().as_id_status_tuple())).await?;
    }
    Ok(())
}

async fn execute_video_update_batch(
    txn: &DatabaseTransaction,
    videos: impl Iterator<Item = (i32, i64)>,
) -> Result<(), sea_orm::DbErr> {
    let values = videos.map(|v| format!("({}, {})", v.0, v.1)).join(", ");
    if values.is_empty() {
        return Ok(());
    }
    let sql = format!(
        "WITH tempdata(id, download_status) AS (VALUES {}) \
        UPDATE video \
        SET download_status = tempdata.download_status \
        FROM tempdata \
        WHERE video.id = tempdata.id",
        values
    );
    txn.execute_unprepared(&sql).await?;
    Ok(())
}

async fn execute_page_update_batch(
    txn: &DatabaseTransaction,
    pages: impl Iterator<Item = (i32, i64)>,
) -> Result<(), sea_orm::DbErr> {
    let values = pages.map(|p| format!("({}, {})", p.0, p.1)).join(", ");
    if values.is_empty() {
        return Ok(());
    }
    let sql = format!(
        "WITH tempdata(id, download_status) AS (VALUES {}) \
        UPDATE page \
        SET download_status = tempdata.download_status \
        FROM tempdata \
        WHERE page.id = tempdata.id",
        values
    );
    txn.execute_unprepared(&sql).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use bili_sync_entity::video;
    use sea_orm::ActiveValue::Set;
    use sea_orm::{EntityTrait, IntoActiveModel, QueryFilter};

    use super::*;

    #[tokio::test]
    async fn validation_filter_keeps_relocked_completed_chapter_normal() {
        let dir = std::env::temp_dir().join(format!(
            "bili-sync-validation-filter-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let db = crate::database::setup_database(&crate::database::database_url(&dir.join("test.sqlite")))
            .await
            .unwrap();

        let completed: i64 = i64::from(crate::utils::status::VideoStatus::from([7; 5]));
        let cases = [
            ("free", true, true, false, 0i64),
            ("locked-unfilled", true, true, true, 0i64),
            ("completed-then-relocked", true, true, true, completed),
            // 已完成但 should_download=false(如 CBZ 曾暂时缺失被置 false): 锁定与否都仍属正常
            ("completed-relocked-skipped", true, false, true, completed),
            // 已完成且未锁定但 should_download=false: 仍按跳过处理
            ("completed-unlocked-skipped", true, false, false, completed),
            // 锁定未完成且 should_download=false: 仍按跳过处理
            ("locked-unfinished-skipped", true, false, true, 0i64),
            // 重试耗尽置了 completed 位但子任务 4 仍为失败状态(= 4), 没有 CBZ, 仍算锁定未完成
            (
                "exhausted-retry-relocked",
                true,
                true,
                true,
                0x8000_0000 | (4 << 12) | 0x7f,
            ),
            ("rule-skipped", true, false, false, 0i64),
            ("invalid-completed-locked", false, false, true, completed),
        ];
        let mut ids = Vec::new();
        for (label, valid, should_download, is_locked, download_status) in cases {
            let res = video::Entity::insert(video::ActiveModel {
                bvid: Set(label.to_string()),
                name: Set(label.to_string()),
                valid: Set(valid),
                should_download: Set(should_download),
                is_locked: Set(is_locked),
                download_status: Set(download_status),
                id: sea_orm::ActiveValue::NotSet,
                created_at: sea_orm::ActiveValue::NotSet,
                ..video::Model::default().into_active_model()
            })
            .exec(&db)
            .await
            .unwrap();
            ids.push((label, res.last_insert_id));
        }

        let mut normal_labels = Vec::new();
        for (label, id) in &ids {
            if video::Entity::find_by_id(*id)
                .filter(ValidationFilter::Normal.to_video_query())
                .one(&db)
                .await
                .unwrap()
                .is_some()
            {
                normal_labels.push(*label);
            }
        }
        let mut skipped_labels = Vec::new();
        for (label, id) in &ids {
            if video::Entity::find_by_id(*id)
                .filter(ValidationFilter::Skipped.to_video_query())
                .one(&db)
                .await
                .unwrap()
                .is_some()
            {
                skipped_labels.push(*label);
            }
        }
        assert_eq!(
            normal_labels,
            vec!["free", "completed-then-relocked", "completed-relocked-skipped"]
        );
        assert_eq!(
            skipped_labels,
            vec![
                "locked-unfilled",
                "completed-unlocked-skipped",
                "locked-unfinished-skipped",
                "exhausted-retry-relocked",
                "rule-skipped"
            ]
        );

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}
