use std::collections::HashSet;
use std::path::PathBuf;

use anyhow::Result;
use axum::extract::{Extension, Path, Query};
use axum::routing::{get, post};
use axum::{Json, Router};
use bili_sync_entity::*;
use chrono::NaiveDateTime;
use sea_orm::ActiveValue::Set;
use sea_orm::sea_query::{Expr, ExprTrait};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseBackend, DatabaseConnection, EntityTrait, IntoActiveModel,
    PaginatorTrait, QueryFilter, QueryOrder, Select, TransactionTrait, TryIntoModel,
};

use crate::api::error::InnerApiError;
use crate::api::helper::{update_page_download_status, update_video_download_status};
use crate::api::request::{
    ResetFilteredVideoStatusRequest, ResetVideoStatusRequest, StatusUpdate, UpdateFilteredVideoStatusRequest,
    UpdateVideoStatusRequest, VideosRequest,
};
use crate::api::response::{
    ClearAndResetVideoStatusResponse, PageInfo, ResetFilteredVideosResponse, ResetVideoResponse, SimplePageInfo,
    SimpleVideoInfo, UpdateFilteredVideoStatusResponse, UpdateVideoStatusResponse, VideoInfo, VideoResponse,
    VideosResponse,
};
use crate::api::wrapper::{ApiError, ApiResponse, ValidatedJson};
use crate::manga_download::CHAPTER_SUBTASK_OFFSET;
use crate::utils::status::{PageStatus, STATUS_OK, VideoStatus};
use crate::utils::time::local_to_utc;

/// 漫画章节只使用下标 CHAPTER_SUBTASK_OFFSET 的子任务位, 其余位固定为 STATUS_OK.
/// 未填充漫画章节(unfilled = true)无论收到什么更新, download_status 恒规范为 0, 确保填充器能选中它.
fn apply_manga_video_status_updates(current: i64, updates: &[StatusUpdate], unfilled: bool) -> i64 {
    if unfilled {
        return 0;
    }
    let mut value = 0u32;
    for u in updates {
        if u.status_index == CHAPTER_SUBTASK_OFFSET {
            value = u.status_value;
        }
    }
    if updates.iter().all(|u| u.status_index != CHAPTER_SUBTASK_OFFSET) {
        // 若只提交了无效子任务(如批量混合标签没带 exclude_manga), 保持原有下标 4 的值
        value = <[u32; 5]>::from(VideoStatus::from(current))[CHAPTER_SUBTASK_OFFSET];
    }
    i64::from(VideoStatus::from([STATUS_OK, STATUS_OK, STATUS_OK, STATUS_OK, value]))
}

/// 漫画分页只使用下标 CHAPTER_SUBTASK_OFFSET 的子任务位, 其余位固定为 STATUS_OK;
/// 未提交下标 CHAPTER_SUBTASK_OFFSET 时保持原有下标 4 的值.
fn apply_manga_page_status_updates(current: i64, updates: &[StatusUpdate]) -> i64 {
    let mut value = 0u32;
    for u in updates {
        if u.status_index == CHAPTER_SUBTASK_OFFSET {
            value = u.status_value;
        }
    }
    if updates.iter().all(|u| u.status_index != CHAPTER_SUBTASK_OFFSET) {
        value = <[u32; 5]>::from(PageStatus::from(current))[CHAPTER_SUBTASK_OFFSET];
    }
    i64::from(PageStatus::from([STATUS_OK, STATUS_OK, STATUS_OK, STATUS_OK, value]))
}

/// 漫画章节重置失败后的规范化: 未填充章节恒为 0, 已填充章节 0~3 位置 7 并保持当前下标 4 的值.
fn normalize_manga_video_reset_status(current: i64, unfilled: bool) -> i64 {
    if unfilled {
        return 0;
    }
    let sub4 = <[u32; 5]>::from(VideoStatus::from(current))[CHAPTER_SUBTASK_OFFSET];
    i64::from(VideoStatus::from([STATUS_OK, STATUS_OK, STATUS_OK, STATUS_OK, sub4]))
}

/// 漫画分页重置失败后的规范化: 0~3 位置 7, 下标 4 保持 reset_failed 后的值.
fn normalize_manga_page_reset_status(current: i64) -> i64 {
    let sub4 = <[u32; 5]>::from(PageStatus::from(current))[CHAPTER_SUBTASK_OFFSET];
    i64::from(PageStatus::from([STATUS_OK, STATUS_OK, STATUS_OK, STATUS_OK, sub4]))
}

pub(super) fn router() -> Router {
    Router::new()
        .route("/videos", get(get_videos))
        .route("/videos/{id}", get(get_video))
        .route(
            "/videos/{id}/clear-and-reset-status",
            post(clear_and_reset_video_status),
        )
        .route("/videos/{id}/reset-status", post(reset_video_status))
        .route("/videos/{id}/update-status", post(update_video_status))
        .route("/videos/reset-status", post(reset_filtered_video_status))
        .route("/videos/update-status", post(update_filtered_video_status))
}

fn apply_created_at_filter(
    db: &DatabaseConnection,
    mut query: Select<video::Entity>,
    created_from: Option<NaiveDateTime>,
    created_to: Option<NaiveDateTime>,
) -> Select<video::Entity> {
    // 两种后端均以 UTC 存储 created_at.SQLite 在 SQL 内用 datetime(?, 'localtime')
    // 转换到本地时间；PostgreSQL 在应用侧按服务器本地时区换算参数后直接比较，语义一致
    // (SQLite 按查询时刻的当前偏移换算，PG 按目标日期的历史偏移换算，DST 过渡窗口内
    // 两后端边界可能相差至多 1 小时，PG 侧更精确)
    if let Some(created_from) = created_from {
        query = match db.get_database_backend() {
            DatabaseBackend::Sqlite => query.filter(
                Expr::cust_with_expr("datetime(?, 'localtime')", Expr::col(video::Column::CreatedAt))
                    .gte(created_from.format("%Y-%m-%d %H:%M:%S").to_string()),
            ),
            DatabaseBackend::Postgres => query.filter(video::Column::CreatedAt.gte(local_to_utc(created_from, false))),
            _ => unreachable!(),
        };
    }
    if let Some(created_to) = created_to {
        query = match db.get_database_backend() {
            DatabaseBackend::Sqlite => query.filter(
                Expr::cust_with_expr("datetime(?, 'localtime')", Expr::col(video::Column::CreatedAt))
                    .lte(created_to.format("%Y-%m-%d %H:%M:%S").to_string()),
            ),
            DatabaseBackend::Postgres => query.filter(video::Column::CreatedAt.lte(local_to_utc(created_to, true))),
            _ => unreachable!(),
        };
    }
    query
}

/// 列出视频的基本信息，支持根据视频来源筛选、名称查找和分页
pub async fn get_videos(
    Extension(db): Extension<DatabaseConnection>,
    Query(params): Query<VideosRequest>,
) -> Result<ApiResponse<VideosResponse>, ApiError> {
    let mut query = video::Entity::find();
    for (field, column) in [
        (params.collection, video::Column::CollectionId),
        (params.favorite, video::Column::FavoriteId),
        (params.submission, video::Column::SubmissionId),
        (params.watch_later, video::Column::WatchLaterId),
        (params.manga, video::Column::MangaId),
    ] {
        if let Some(id) = field {
            query = query.filter(column.eq(id));
        }
    }
    if let Some(query_word) = params.query {
        query = query.filter(
            video::Column::Name
                .contains(&query_word)
                .or(video::Column::Bvid.contains(query_word)),
        );
    }
    if let Some(status_filter) = params.status_filter {
        query = query.filter(status_filter.to_video_query());
    }
    if let Some(validation_filter) = params.validation_filter {
        query = query.filter(validation_filter.to_video_query());
    }
    query = apply_created_at_filter(&db, query, params.created_from, params.created_to);
    let total_count = query.clone().count(&db).await?;
    let (page, page_size) = if let (Some(page), Some(page_size)) = (params.page, params.page_size) {
        (page, page_size)
    } else {
        (0, 10)
    };
    Ok(ApiResponse::ok(VideosResponse {
        videos: query
            .order_by_desc(video::Column::Id)
            .into_partial_model::<VideoInfo>()
            .paginate(&db, page_size)
            .fetch_page(page)
            .await?,
        total_count,
    }))
}

pub async fn get_video(
    Path(id): Path<i32>,
    Extension(db): Extension<DatabaseConnection>,
) -> Result<ApiResponse<VideoResponse>, ApiError> {
    let (video_info, pages_info) = tokio::try_join!(
        video::Entity::find_by_id(id).into_partial_model::<VideoInfo>().one(&db),
        page::Entity::find()
            .filter(page::Column::VideoId.eq(id))
            .order_by_asc(page::Column::Cid)
            .into_partial_model::<PageInfo>()
            .all(&db)
    )?;
    let Some(video_info) = video_info else {
        return Err(InnerApiError::NotFound(id).into());
    };
    Ok(ApiResponse::ok(VideoResponse {
        video: video_info,
        pages: pages_info,
    }))
}

pub async fn reset_video_status(
    Path(id): Path<i32>,
    Extension(db): Extension<DatabaseConnection>,
    Json(request): Json<ResetVideoStatusRequest>,
) -> Result<ApiResponse<ResetVideoResponse>, ApiError> {
    let (video_info, mut pages_info) = tokio::try_join!(
        video::Entity::find_by_id(id).into_partial_model::<VideoInfo>().one(&db),
        page::Entity::find()
            .filter(page::Column::VideoId.eq(id))
            .order_by_asc(page::Column::Cid)
            .into_partial_model::<PageInfo>()
            .all(&db)
    )?;
    let Some(mut video_info) = video_info else {
        return Err(InnerApiError::NotFound(id).into());
    };
    let is_manga = video_info.manga_id.is_some();
    let resetted_pages_info = pages_info
        .iter_mut()
        .filter_map(|page_info| {
            let mut page_status = PageStatus::from(page_info.download_status);
            let changed = if request.force {
                page_status.force_reset_failed()
            } else {
                page_status.reset_failed()
            };
            if !changed {
                return None;
            }
            let mut new_status = i64::from(page_status);
            if is_manga {
                new_status = normalize_manga_page_reset_status(new_status);
            }
            page_info.download_status = new_status;
            Some(page_info.clone())
        })
        .collect::<Vec<_>>();
    let mut video_status = VideoStatus::from(video_info.download_status);
    let mut video_resetted = if request.force {
        video_status.force_reset_failed()
    } else {
        video_status.reset_failed()
    };
    if !resetted_pages_info.is_empty() {
        video_status.set(4, 0); //  将“分页下载”重置为 0
        video_resetted = true;
    }
    let is_unfilled_manga = is_manga && video_info.single_page.is_none();
    if video_resetted {
        if is_manga {
            let normalized =
                normalize_manga_video_reset_status(i64::from(video_status), video_info.single_page.is_none());
            video_status = VideoStatus::from(normalized as u32);
        }
    } else if is_unfilled_manga && video_info.download_status != 0 {
        // 未填充漫画章节无论何时都必须保持 0, 对异常残留状态做纠正
        video_status = VideoStatus::from(0u32);
        video_resetted = true;
    }
    let resetted_videos_info = if video_resetted {
        video_info.download_status = i64::from(video_status);
        vec![&video_info]
    } else {
        vec![]
    };
    let resetted = !resetted_videos_info.is_empty() || !resetted_pages_info.is_empty();
    if resetted {
        let txn = db.begin().await?;
        if !resetted_videos_info.is_empty() {
            // 只可能有 1 个元素，所以不用 batch
            update_video_download_status::<VideoInfo>(&txn, &resetted_videos_info, None).await?;
        }
        if !resetted_pages_info.is_empty() {
            update_page_download_status(&txn, &resetted_pages_info, Some(500)).await?;
        }
        txn.commit().await?;
    }
    Ok(ApiResponse::ok(ResetVideoResponse {
        resetted,
        video: video_info,
        pages: pages_info,
    }))
}

/// 汇总漫画章节可能对应的作品目录: 当前漫画源目录与由 `video.path` 推导的旧作品目录,
/// 去重并忽略空路径. CBZ 位于 `Specials/` 下时 `series_dir_from_cbz_path` 会回到作品根目录.
async fn manga_series_dirs_for_video(manga_id: Option<i32>, video_path: &str, db: &DatabaseConnection) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    if let Some(manga_id) = manga_id
        && let Ok(Some(manga)) = manga::Entity::find_by_id(manga_id).one(db).await
    {
        let current = manga.path.trim();
        if !current.is_empty() {
            dirs.push(PathBuf::from(current));
        }
    }
    let video_path = video_path.trim();
    if !video_path.is_empty()
        && let Some(old_dir) = crate::manga_download::series_dir_from_cbz_path(video_path)
        && !old_dir.as_os_str().is_empty()
        && !dirs.contains(&old_dir)
    {
        dirs.push(old_dir);
    }
    dirs
}

async fn remove_manga_cbz_warning(path: &str, video_id: i32, db: &DatabaseConnection) -> Option<String> {
    match crate::manga_download::remove_manga_cbz_if_exists(path, Some(video_id), db).await {
        Ok(crate::manga_download::RemovalOutcome::SkippedShared) => {
            Some("本地路径仍被其它视频记录引用，已跳过删除".to_string())
        }
        Ok(crate::manga_download::RemovalOutcome::Removed | crate::manga_download::RemovalOutcome::Missing) => None,
        Err(error) => Some(format!("{:#}", error)),
    }
}

async fn remove_previous_manga_cbz_warning(path: &str, video_id: i32, db: &DatabaseConnection) -> Option<String> {
    match crate::manga_download::remove_manga_cbz_if_exists(path, Some(video_id), db).await {
        Ok(crate::manga_download::RemovalOutcome::SkippedShared) => {
            Some(format!("旧本地路径仍被其它视频记录引用，已跳过删除: {path}"))
        }
        Ok(crate::manga_download::RemovalOutcome::Removed | crate::manga_download::RemovalOutcome::Missing) => None,
        Err(error) => Some(format!("{:#}", error)),
    }
}

pub async fn clear_and_reset_video_status(
    Path(id): Path<i32>,
    Extension(db): Extension<DatabaseConnection>,
) -> Result<ApiResponse<ClearAndResetVideoStatusResponse>, ApiError> {
    let video_info = video::Entity::find_by_id(id).one(&db).await?;
    let Some(video_info) = video_info else {
        return Err(InnerApiError::NotFound(id).into());
    };
    let old_path = video_info.path.clone();
    let manga_id = video_info.manga_id;
    let bvid = video_info.bvid.clone();
    let txn = db.begin().await?;
    let mut video_info = video_info.into_active_model();
    video_info.single_page = Set(None);
    video_info.download_status = Set(0);
    video_info.valid = Set(true);
    let video_info = video_info.update(&txn).await?;
    page::Entity::delete_many()
        .filter(page::Column::VideoId.eq(id))
        .exec(&txn)
        .await?;
    txn.commit().await?;
    let video_info = video_info.try_into_model()?;
    // 漫画章节在清理 staging 前读取 previous CBZ marker, 再清理当前源目录与旧源目录
    // (由 video.path 推导)下的 .pages/<ep_id> 暂存目录, 避免特典改名后旧 CBZ 成为孤儿;
    // 非漫画视频不读取 marker 也不清理 staging.
    let mut previous_paths = Vec::new();
    if manga_id.is_some() {
        let series_dirs = manga_series_dirs_for_video(manga_id, &old_path, &db).await;
        let old_path_trimmed = old_path.trim();
        let mut seen_previous = HashSet::new();
        for dir in &series_dirs {
            if let Some(previous) = crate::manga_download::read_previous_cbz_marker_for_episode(dir, &bvid).await {
                let previous = previous.trim().to_string();
                if !previous.is_empty() && previous != old_path_trimmed && seen_previous.insert(previous.clone()) {
                    previous_paths.push(previous);
                }
            }
        }
        for dir in &series_dirs {
            crate::manga_download::cleanup_staging_dir(dir, &bvid).await;
        }
    }
    let mut warnings = Vec::new();
    if let Some(warning) = remove_manga_cbz_warning(&old_path, id, &db).await {
        warnings.push(warning);
    }
    for previous in previous_paths {
        if let Some(warning) = remove_previous_manga_cbz_warning(&previous, id, &db).await {
            warnings.push(warning);
        }
    }
    let warning = if warnings.is_empty() {
        None
    } else {
        Some(warnings.join("; "))
    };
    Ok(ApiResponse::ok(ClearAndResetVideoStatusResponse {
        warning,
        video: VideoInfo {
            id: video_info.id,
            bvid: video_info.bvid,
            name: video_info.name,
            upper_name: video_info.upper_name,
            valid: video_info.valid,
            should_download: video_info.should_download,
            is_locked: video_info.is_locked,
            download_status: video_info.download_status,
            collection_id: video_info.collection_id,
            favorite_id: video_info.favorite_id,
            submission_id: video_info.submission_id,
            watch_later_id: video_info.watch_later_id,
            manga_id: video_info.manga_id,
            single_page: video_info.single_page,
        },
    }))
}

pub async fn reset_filtered_video_status(
    Extension(db): Extension<DatabaseConnection>,
    Json(request): Json<ResetFilteredVideoStatusRequest>,
) -> Result<ApiResponse<ResetFilteredVideosResponse>, ApiError> {
    let mut query = video::Entity::find();
    for (field, column) in [
        (request.collection, video::Column::CollectionId),
        (request.favorite, video::Column::FavoriteId),
        (request.submission, video::Column::SubmissionId),
        (request.watch_later, video::Column::WatchLaterId),
        (request.manga, video::Column::MangaId),
    ] {
        if let Some(id) = field {
            query = query.filter(column.eq(id));
        }
    }
    if let Some(query_word) = request.query {
        query = query.filter(
            video::Column::Name
                .contains(&query_word)
                .or(video::Column::Bvid.contains(query_word)),
        );
    }
    if let Some(status_filter) = request.status_filter {
        query = query.filter(status_filter.to_video_query());
    }
    if let Some(validation_filter) = request.validation_filter {
        query = query.filter(validation_filter.to_video_query());
    }
    query = apply_created_at_filter(&db, query, request.created_from, request.created_to);
    let all_videos = query.into_partial_model::<SimpleVideoInfo>().all(&db).await?;
    let manga_video_ids: HashSet<i32> = all_videos
        .iter()
        .filter(|video| video.manga_id.is_some())
        .map(|video| video.id)
        .collect();
    let all_pages = page::Entity::find()
        .filter(page::Column::VideoId.is_in(all_videos.iter().map(|v| v.id)))
        .into_partial_model::<SimplePageInfo>()
        .all(&db)
        .await?;
    let resetted_pages_info = all_pages
        .into_iter()
        .filter_map(|mut page_info| {
            let mut page_status = PageStatus::from(page_info.download_status);
            let changed = if request.force {
                page_status.force_reset_failed()
            } else {
                page_status.reset_failed()
            };
            if !changed {
                return None;
            }
            let mut new_status = i64::from(page_status);
            if manga_video_ids.contains(&page_info.video_id) {
                new_status = normalize_manga_page_reset_status(new_status);
            }
            page_info.download_status = new_status;
            Some(page_info)
        })
        .collect::<Vec<_>>();
    let video_ids_with_resetted_pages: HashSet<i32> = resetted_pages_info.iter().map(|page| page.video_id).collect();
    let resetted_videos_info = all_videos
        .into_iter()
        .filter_map(|mut video_info| {
            let mut video_status = VideoStatus::from(video_info.download_status);
            let mut video_resetted = if request.force {
                video_status.force_reset_failed()
            } else {
                video_status.reset_failed()
            };
            if video_ids_with_resetted_pages.contains(&video_info.id) {
                video_status.set(4, 0); // 将"分页下载"重置为 0
                video_resetted = true;
            }
            let is_manga = video_info.manga_id.is_some();
            if !video_resetted {
                if is_manga && video_info.single_page.is_none() && video_info.download_status != 0 {
                    // 未填充漫画章节无论何时都必须保持 0, 对异常残留状态做纠正
                    video_info.download_status = 0;
                    return Some(video_info);
                }
                return None;
            }
            let mut new_status = i64::from(video_status);
            if is_manga {
                new_status = normalize_manga_video_reset_status(new_status, video_info.single_page.is_none());
            }
            video_info.download_status = new_status;
            Some(video_info)
        })
        .collect::<Vec<_>>();
    let has_video_updates = !resetted_videos_info.is_empty();
    let has_page_updates = !resetted_pages_info.is_empty();
    if has_video_updates || has_page_updates {
        let txn = db.begin().await?;
        if has_video_updates {
            update_video_download_status(&txn, &resetted_videos_info, Some(500)).await?;
        }
        if has_page_updates {
            update_page_download_status(&txn, &resetted_pages_info, Some(500)).await?;
        }
        txn.commit().await?;
    }
    Ok(ApiResponse::ok(ResetFilteredVideosResponse {
        resetted: has_video_updates || has_page_updates,
        resetted_videos_count: resetted_videos_info.len(),
        resetted_pages_count: resetted_pages_info.len(),
    }))
}

pub async fn update_video_status(
    Path(id): Path<i32>,
    Extension(db): Extension<DatabaseConnection>,
    ValidatedJson(request): ValidatedJson<UpdateVideoStatusRequest>,
) -> Result<ApiResponse<UpdateVideoStatusResponse>, ApiError> {
    let (video_info, mut pages_info) = tokio::try_join!(
        video::Entity::find_by_id(id).into_partial_model::<VideoInfo>().one(&db),
        page::Entity::find()
            .filter(page::Column::VideoId.eq(id))
            .order_by_asc(page::Column::Cid)
            .into_partial_model::<PageInfo>()
            .all(&db)
    )?;
    let Some(mut video_info) = video_info else {
        return Err(InnerApiError::NotFound(id).into());
    };
    let is_manga = video_info.manga_id.is_some();
    let has_video_updates = !request.video_updates.is_empty();
    if is_manga {
        if has_video_updates {
            if video_info.single_page.is_none() {
                return Err(InnerApiError::BadRequest(
                    "分页尚未填充的漫画章节不可修改章节状态，请等待扫描填充分页后再操作".to_string(),
                )
                .into());
            }
            video_info.download_status =
                apply_manga_video_status_updates(video_info.download_status, &request.video_updates, false);
        }
    } else {
        let mut video_status = VideoStatus::from(video_info.download_status);
        for update in &request.video_updates {
            video_status.set(update.status_index, update.status_value);
        }
        video_info.download_status = i64::from(video_status);
    }
    let mut updated_pages_info = Vec::new();
    let mut page_id_map = pages_info
        .iter_mut()
        .map(|page| (page.id, page))
        .collect::<std::collections::HashMap<_, _>>();
    for page_update in &request.page_updates {
        if let Some(page_info) = page_id_map.remove(&page_update.page_id) {
            if is_manga {
                page_info.download_status =
                    apply_manga_page_status_updates(page_info.download_status, &page_update.updates);
            } else {
                let mut page_status = PageStatus::from(page_info.download_status);
                for update in &page_update.updates {
                    page_status.set(update.status_index, update.status_value);
                }
                page_info.download_status = i64::from(page_status);
            }
            updated_pages_info.push(page_info);
        }
    }
    let has_page_updates = !updated_pages_info.is_empty();
    if has_video_updates || has_page_updates {
        let txn = db.begin().await?;
        if has_video_updates {
            update_video_download_status::<VideoInfo>(&txn, &[&video_info], None).await?;
        }
        if has_page_updates {
            update_page_download_status::<PageInfo>(&txn, &updated_pages_info, None).await?;
        }
        txn.commit().await?;
    }
    Ok(ApiResponse::ok(UpdateVideoStatusResponse {
        success: has_video_updates || has_page_updates,
        video: video_info,
        pages: pages_info,
    }))
}

pub async fn update_filtered_video_status(
    Extension(db): Extension<DatabaseConnection>,
    ValidatedJson(request): ValidatedJson<UpdateFilteredVideoStatusRequest>,
) -> Result<ApiResponse<UpdateFilteredVideoStatusResponse>, ApiError> {
    let mut query = video::Entity::find();
    for (field, column) in [
        (request.collection, video::Column::CollectionId),
        (request.favorite, video::Column::FavoriteId),
        (request.submission, video::Column::SubmissionId),
        (request.watch_later, video::Column::WatchLaterId),
        (request.manga, video::Column::MangaId),
    ] {
        if let Some(id) = field {
            query = query.filter(column.eq(id));
        }
    }
    if let Some(query_word) = request.query {
        query = query.filter(
            video::Column::Name
                .contains(&query_word)
                .or(video::Column::Bvid.contains(query_word)),
        );
    }
    if let Some(status_filter) = request.status_filter {
        query = query.filter(status_filter.to_video_query());
    }
    if let Some(validation_filter) = request.validation_filter {
        query = query.filter(validation_filter.to_video_query());
    }
    query = apply_created_at_filter(&db, query, request.created_from, request.created_to);
    let mut all_videos = query.into_partial_model::<SimpleVideoInfo>().all(&db).await?;
    let mut all_pages = page::Entity::find()
        .filter(page::Column::VideoId.is_in(all_videos.iter().map(|v| v.id)))
        .into_partial_model::<SimplePageInfo>()
        .all(&db)
        .await?;
    let has_video_updates = !request.video_updates.is_empty();
    let has_page_updates = !request.page_updates.is_empty();
    let manga_video_ids: HashSet<i32> = all_videos
        .iter()
        .filter(|video| video.manga_id.is_some())
        .map(|video| video.id)
        .collect();
    let mut updated_videos_count = 0;
    let mut updated_pages_count = 0;
    if has_video_updates {
        all_videos.retain(|video_info| {
            if request.exclude_manga && video_info.manga_id.is_some() {
                return false;
            }
            // 未填充分页的漫画章节不可修改章节状态, 不应用也不计入更新数量
            !(video_info.manga_id.is_some() && video_info.single_page.is_none())
        });
        for video_info in all_videos.iter_mut() {
            if video_info.manga_id.is_some() {
                video_info.download_status = apply_manga_video_status_updates(
                    video_info.download_status,
                    &request.video_updates,
                    video_info.single_page.is_none(),
                );
            } else {
                let mut video_status = VideoStatus::from(video_info.download_status);
                for update in &request.video_updates {
                    video_status.set(update.status_index, update.status_value);
                }
                video_info.download_status = i64::from(video_status);
            }
        }
        updated_videos_count = all_videos.len();
    }
    if has_page_updates {
        all_pages.retain(|page_info| !(request.exclude_manga && manga_video_ids.contains(&page_info.video_id)));
        for page_info in all_pages.iter_mut() {
            if manga_video_ids.contains(&page_info.video_id) {
                page_info.download_status =
                    apply_manga_page_status_updates(page_info.download_status, &request.page_updates);
            } else {
                let mut page_status = PageStatus::from(page_info.download_status);
                for update in &request.page_updates {
                    page_status.set(update.status_index, update.status_value);
                }
                page_info.download_status = i64::from(page_status);
            }
        }
        updated_pages_count = all_pages.len();
    }
    let write_videos = updated_videos_count > 0;
    let write_pages = updated_pages_count > 0;
    if write_videos || write_pages {
        let txn = db.begin().await?;
        if write_videos {
            update_video_download_status(&txn, &all_videos, Some(500)).await?;
        }
        if write_pages {
            update_page_download_status(&txn, &all_pages, Some(500)).await?;
        }
        txn.commit().await?;
    }
    Ok(ApiResponse::ok(UpdateFilteredVideoStatusResponse {
        success: write_videos || write_pages,
        updated_videos_count,
        updated_pages_count,
    }))
}

#[cfg(test)]
mod tests {
    use axum::http::StatusCode;
    use axum::response::IntoResponse;

    use super::*;

    fn base_video_active_model() -> video::ActiveModel {
        video::ActiveModel {
            id: sea_orm::ActiveValue::NotSet,
            created_at: sea_orm::ActiveValue::NotSet,
            ..video::Model::default().into_active_model()
        }
    }
    use crate::api::request::PageStatusUpdate;

    fn status_update(status_index: usize, status_value: u32) -> StatusUpdate {
        StatusUpdate {
            status_index,
            status_value,
        }
    }

    #[test]
    fn exclude_manga_defaults_to_true_and_explicit_false_is_preserved() {
        // 省略 exclude_manga 时默认跳过漫画章节/分页
        let req: UpdateFilteredVideoStatusRequest = serde_json::from_value(serde_json::json!({})).unwrap();
        assert!(req.exclude_manga);

        // 漫画专用调用方显式传 false 时保留 false
        let req: UpdateFilteredVideoStatusRequest =
            serde_json::from_value(serde_json::json!({ "exclude_manga": false })).unwrap();
        assert!(!req.exclude_manga);

        let req: UpdateFilteredVideoStatusRequest =
            serde_json::from_value(serde_json::json!({ "exclude_manga": true })).unwrap();
        assert!(req.exclude_manga);
    }

    #[test]
    fn manga_status_helpers_only_touch_subtask_4() {
        let completed = i64::from(VideoStatus::from([STATUS_OK; 5]));

        // 未填充章节无论提交什么都保持 0
        for updates in [
            vec![status_update(4, 7)],
            vec![status_update(4, 0)],
            vec![status_update(0, 7)],
            vec![status_update(2, 7), status_update(4, 1)],
            vec![],
        ] {
            assert_eq!(apply_manga_video_status_updates(0, &updates, true), 0);
        }

        // 已填充章节设为 7 完成, 设为 0 回到 [7,7,7,7,0] = 4095
        let done = apply_manga_video_status_updates(completed, &[status_update(4, 7)], false);
        assert_eq!(<[u32; 5]>::from(VideoStatus::from(done)), [7, 7, 7, 7, 7]);
        assert!(VideoStatus::from(done).get_completed());

        let not_started = apply_manga_video_status_updates(done, &[status_update(4, 0)], false);
        assert_eq!(not_started, 4095);
        assert_eq!(<[u32; 5]>::from(VideoStatus::from(not_started)), [7, 7, 7, 7, 0]);
        assert!(!VideoStatus::from(not_started).get_completed());

        // 只提交非 4 的子任务时保持原下标 4 的值, 但 0~3 位规范为 7
        let ignored = apply_manga_video_status_updates(
            i64::from(VideoStatus::from([0, 1, 2, 3, 5])),
            &[status_update(0, 0)],
            false,
        );
        assert_eq!(<[u32; 5]>::from(VideoStatus::from(ignored)), [7, 7, 7, 7, 5]);

        // 漫画分页同理, 但不受 unfilled 影响
        let page_done = apply_manga_page_status_updates(0, &[status_update(4, 7)]);
        assert_eq!(<[u32; 5]>::from(PageStatus::from(page_done)), [7, 7, 7, 7, 7]);
        assert!(PageStatus::from(page_done).get_completed());
        let page_keep = apply_manga_page_status_updates(page_done, &[status_update(1, 0)]);
        assert_eq!(page_keep, page_done);
    }

    async fn setup_test_db(name: &str) -> (std::path::PathBuf, DatabaseConnection) {
        let dir = std::env::temp_dir().join(format!(
            "bili-sync-videos-api-{name}-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let db = crate::database::setup_database(&crate::database::database_url(&dir.join("test.sqlite")))
            .await
            .unwrap();
        (dir, db)
    }

    async fn insert_manga_source(db: &DatabaseConnection, comic_id: i64, path: &str) -> i32 {
        manga::Entity::insert(manga::ActiveModel {
            comic_id: Set(comic_id),
            name: Set("测试漫画".to_string()),
            path: Set(path.to_string()),
            ..Default::default()
        })
        .exec(db)
        .await
        .unwrap()
        .last_insert_id
    }

    async fn insert_test_video(
        db: &DatabaseConnection,
        manga_id: Option<i32>,
        single_page: Option<bool>,
        download_status: i64,
        path: &str,
    ) -> video::Model {
        let res = video::Entity::insert(video::ActiveModel {
            bvid: Set(format!("{}", 900000 + uuid::Uuid::new_v4().as_u128() % 100000)),
            name: Set("测试章节".to_string()),
            manga_id: Set(manga_id),
            single_page: Set(single_page),
            download_status: Set(download_status),
            category: Set(2),
            valid: Set(true),
            should_download: Set(true),
            path: Set(path.to_string()),
            ..base_video_active_model()
        })
        .exec(db)
        .await
        .unwrap();
        video::Entity::find_by_id(res.last_insert_id)
            .one(db)
            .await
            .unwrap()
            .unwrap()
    }

    async fn insert_test_page(db: &DatabaseConnection, video_id: i32, pid: i32, download_status: i64) -> page::Model {
        let res = page::Entity::insert(page::ActiveModel {
            video_id: Set(video_id),
            cid: Set(pid as i64),
            pid: Set(pid),
            name: Set(format!("第{pid}页")),
            duration: Set(0),
            download_status: Set(download_status),
            ..Default::default()
        })
        .exec(db)
        .await
        .unwrap();
        page::Entity::find_by_id(res.last_insert_id)
            .one(db)
            .await
            .unwrap()
            .unwrap()
    }

    async fn call_update_video_status(
        db: &DatabaseConnection,
        id: i32,
        video_updates: Vec<StatusUpdate>,
        page_updates: Vec<PageStatusUpdate>,
    ) -> serde_json::Value {
        let resp = update_video_status(
            Path(id),
            Extension(db.clone()),
            ValidatedJson(UpdateVideoStatusRequest {
                video_updates,
                page_updates,
            }),
        )
        .await
        .unwrap();
        serde_json::to_value(resp).unwrap()
    }

    #[tokio::test]
    async fn update_video_status_rejects_unfilled_manga_and_updates_filled() {
        let (dir, db) = setup_test_db("video-status").await;
        let manga_id = insert_manga_source(&db, 101, dir.to_str().unwrap()).await;
        let unfilled = insert_test_video(&db, Some(manga_id), None, 0, "").await;

        // 未填充章节提交章节状态更新被拒绝, 且数据库保持不变
        for updates in [
            vec![status_update(4, 7)],
            vec![status_update(0, 7), status_update(3, 7)],
        ] {
            let result = update_video_status(
                Path(unfilled.id),
                Extension(db.clone()),
                ValidatedJson(UpdateVideoStatusRequest {
                    video_updates: updates,
                    page_updates: vec![],
                }),
            )
            .await;
            let Err(err) = result else {
                panic!("updating unfilled manga video status should be rejected");
            };
            let resp = err.into_response();
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
            assert_eq!(
                video::Entity::find_by_id(unfilled.id)
                    .one(&db)
                    .await
                    .unwrap()
                    .unwrap()
                    .download_status,
                0
            );
        }

        // 只更新分页时不改章节 download_status, 响应与库内一致
        let unfilled_page = insert_test_page(&db, unfilled.id, 1, 0).await;
        let json = call_update_video_status(
            &db,
            unfilled.id,
            vec![],
            vec![PageStatusUpdate {
                page_id: unfilled_page.id,
                updates: vec![status_update(4, 7)],
            }],
        )
        .await;
        assert_eq!(
            json["data"]["video"]["download_status"],
            serde_json::json!([0, 0, 0, 0, 0])
        );
        assert_eq!(
            video::Entity::find_by_id(unfilled.id)
                .one(&db)
                .await
                .unwrap()
                .unwrap()
                .download_status,
            0
        );
        let stored_page = page::Entity::find_by_id(unfilled_page.id)
            .one(&db)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            <[u32; 5]>::from(PageStatus::from(stored_page.download_status)),
            [7, 7, 7, 7, 7]
        );

        // 填充后(single_page=Some)设 7 完成, 设 0 变 4095
        let mut active: video::ActiveModel = video::Entity::find_by_id(unfilled.id)
            .one(&db)
            .await
            .unwrap()
            .unwrap()
            .into();
        active.single_page = Set(Some(false));
        active.update(&db).await.unwrap();

        let json = call_update_video_status(&db, unfilled.id, vec![status_update(4, 7)], vec![]).await;
        assert_eq!(
            json["data"]["video"]["download_status"],
            serde_json::json!([7, 7, 7, 7, 7])
        );
        let stored = video::Entity::find_by_id(unfilled.id).one(&db).await.unwrap().unwrap();
        assert!(VideoStatus::from(stored.download_status).get_completed());
        assert_eq!(
            <[u32; 5]>::from(VideoStatus::from(stored.download_status)),
            [7, 7, 7, 7, 7]
        );

        call_update_video_status(&db, unfilled.id, vec![status_update(4, 0)], vec![]).await;
        assert_eq!(
            video::Entity::find_by_id(unfilled.id)
                .one(&db)
                .await
                .unwrap()
                .unwrap()
                .download_status,
            4095
        );

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn update_filtered_status_exclude_manga_and_counts_written_rows() {
        let (dir, db) = setup_test_db("filtered-status").await;
        let manga_id = insert_manga_source(&db, 102, dir.to_str().unwrap()).await;
        let completed = i64::from(VideoStatus::from([STATUS_OK; 5]));
        let mv = insert_test_video(&db, Some(manga_id), Some(false), completed, "").await;
        let mp = insert_test_page(&db, mv.id, 1, completed).await;
        let vv = insert_test_video(&db, None, Some(false), completed, "").await;
        let vp = insert_test_page(&db, vv.id, 1, completed).await;

        let resp = update_filtered_video_status(
            Extension(db.clone()),
            ValidatedJson(UpdateFilteredVideoStatusRequest {
                collection: None,
                favorite: None,
                submission: None,
                watch_later: None,
                manga: None,
                query: None,
                status_filter: None,
                validation_filter: None,
                created_from: None,
                created_to: None,
                video_updates: vec![status_update(4, 0)],
                page_updates: vec![status_update(4, 0)],
                exclude_manga: true,
            }),
        )
        .await
        .unwrap();
        let json = serde_json::to_value(resp).unwrap();
        assert_eq!(json["data"]["updated_videos_count"], 1);
        assert_eq!(json["data"]["updated_pages_count"], 1);
        assert_eq!(
            video::Entity::find_by_id(mv.id)
                .one(&db)
                .await
                .unwrap()
                .unwrap()
                .download_status,
            completed
        );
        assert_eq!(
            page::Entity::find_by_id(mp.id)
                .one(&db)
                .await
                .unwrap()
                .unwrap()
                .download_status,
            completed
        );
        assert_eq!(
            video::Entity::find_by_id(vv.id)
                .one(&db)
                .await
                .unwrap()
                .unwrap()
                .download_status,
            4095
        );
        let stored_vp = page::Entity::find_by_id(vp.id).one(&db).await.unwrap().unwrap();
        assert_eq!(
            <[u32; 5]>::from(PageStatus::from(stored_vp.download_status)),
            [7, 7, 7, 7, 0]
        );

        // 只传 page_updates 时 updated_videos_count 为 0
        let resp = update_filtered_video_status(
            Extension(db.clone()),
            ValidatedJson(UpdateFilteredVideoStatusRequest {
                collection: None,
                favorite: None,
                submission: None,
                watch_later: None,
                manga: Some(manga_id),
                query: None,
                status_filter: None,
                validation_filter: None,
                created_from: None,
                created_to: None,
                video_updates: vec![],
                page_updates: vec![status_update(4, 0)],
                exclude_manga: false,
            }),
        )
        .await
        .unwrap();
        let json = serde_json::to_value(resp).unwrap();
        assert_eq!(json["data"]["updated_videos_count"], 0);
        assert_eq!(json["data"]["updated_pages_count"], 1);
        let stored_mp = page::Entity::find_by_id(mp.id).one(&db).await.unwrap().unwrap();
        assert_eq!(
            <[u32; 5]>::from(PageStatus::from(stored_mp.download_status)),
            [7, 7, 7, 7, 0]
        );

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn reset_video_status_preserves_unfilled_zero_and_returns_all_pages() {
        let (dir, db) = setup_test_db("reset-status").await;
        let manga_id = insert_manga_source(&db, 103, dir.to_str().unwrap()).await;
        let unfilled = insert_test_video(&db, Some(manga_id), None, 0, "").await;
        insert_test_page(&db, unfilled.id, 1, 4095).await;
        insert_test_page(&db, unfilled.id, 2, i64::from(PageStatus::from([7, 7, 7, 7, 2]))).await;

        // 第一次重置: 有一页失败被重置, video 为未填充仍保持 0, pages 返回完整 2 条
        let resp = reset_video_status(
            Path(unfilled.id),
            Extension(db.clone()),
            Json(ResetVideoStatusRequest { force: false }),
        )
        .await
        .unwrap();
        let json = serde_json::to_value(resp).unwrap();
        assert_eq!(json["data"]["resetted"], true);
        assert_eq!(json["data"]["pages"].as_array().unwrap().len(), 2);
        assert_eq!(
            json["data"]["video"]["download_status"],
            serde_json::json!([0, 0, 0, 0, 0])
        );
        assert_eq!(
            video::Entity::find_by_id(unfilled.id)
                .one(&db)
                .await
                .unwrap()
                .unwrap()
                .download_status,
            0
        );

        // 第二次重置: 无失败可重置, resetted=false 且状态仍为 0, pages 依然完整
        let resp = reset_video_status(
            Path(unfilled.id),
            Extension(db.clone()),
            Json(ResetVideoStatusRequest { force: false }),
        )
        .await
        .unwrap();
        let json = serde_json::to_value(resp).unwrap();
        assert_eq!(json["data"]["resetted"], false);
        assert_eq!(json["data"]["pages"].as_array().unwrap().len(), 2);
        assert_eq!(
            json["data"]["video"]["download_status"],
            serde_json::json!([0, 0, 0, 0, 0])
        );

        // 普通视频同样返回完整分页列表
        let normal = insert_test_video(&db, None, Some(false), 4095, "").await;
        insert_test_page(&db, normal.id, 1, 0).await;
        insert_test_page(&db, normal.id, 2, i64::from(PageStatus::from([7, 7, 7, 7, 3]))).await;
        let resp = reset_video_status(
            Path(normal.id),
            Extension(db.clone()),
            Json(ResetVideoStatusRequest { force: false }),
        )
        .await
        .unwrap();
        let json = serde_json::to_value(resp).unwrap();
        assert_eq!(json["data"]["resetted"], true);
        assert_eq!(json["data"]["pages"].as_array().unwrap().len(), 2);

        // 批量重置对未填充漫画也保持 0
        let mut active: video::ActiveModel = video::Entity::find_by_id(unfilled.id)
            .one(&db)
            .await
            .unwrap()
            .unwrap()
            .into();
        active.download_status = Set(4095);
        active.update(&db).await.unwrap();
        reset_filtered_video_status(
            Extension(db.clone()),
            Json(ResetFilteredVideoStatusRequest {
                collection: None,
                favorite: None,
                submission: None,
                watch_later: None,
                manga: Some(manga_id),
                query: None,
                status_filter: None,
                validation_filter: None,
                created_from: None,
                created_to: None,
                force: true,
            }),
        )
        .await
        .unwrap();
        assert_eq!(
            video::Entity::find_by_id(unfilled.id)
                .one(&db)
                .await
                .unwrap()
                .unwrap()
                .download_status,
            0
        );

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn clear_and_reset_manga_removes_pages_cbz_and_staging() {
        let (dir, db) = setup_test_db("clear-reset").await;
        let series_dir = dir.join("series");
        let ep_bvid = "934687";
        let staging = series_dir.join(".pages").join(ep_bvid);
        tokio::fs::create_dir_all(&staging).await.unwrap();
        tokio::fs::write(staging.join("0001.jpg"), b"\xff\xd8\xff")
            .await
            .unwrap();
        let cbz_path = series_dir.join("chapter.cbz");
        tokio::fs::write(&cbz_path, b"dummy").await.unwrap();

        let manga_id = insert_manga_source(&db, 104, series_dir.to_str().unwrap()).await;
        let inserted = video::Entity::insert(video::ActiveModel {
            bvid: Set(ep_bvid.to_string()),
            name: Set("测试章节".to_string()),
            manga_id: Set(Some(manga_id)),
            single_page: Set(Some(false)),
            download_status: Set(i64::from(VideoStatus::from([STATUS_OK; 5]))),
            path: Set(cbz_path.to_string_lossy().to_string()),
            ..base_video_active_model()
        })
        .exec(&db)
        .await
        .unwrap();
        insert_test_page(&db, inserted.last_insert_id, 1, 0).await;

        let resp = clear_and_reset_video_status(Path(inserted.last_insert_id), Extension(db.clone()))
            .await
            .unwrap();
        let json = serde_json::to_value(resp).unwrap();
        assert_eq!(json["data"]["warning"], serde_json::Value::Null, "resp: {json}");
        assert_eq!(
            json["data"]["video"]["download_status"],
            serde_json::json!([0, 0, 0, 0, 0])
        );
        assert_eq!(json["data"]["video"]["single_page"], serde_json::Value::Null);
        assert_eq!(json["data"]["video"]["valid"], true);

        assert!(!cbz_path.exists(), "cbz should be deleted");
        assert!(!staging.exists(), "staging dir should be deleted");
        let stored = video::Entity::find_by_id(inserted.last_insert_id)
            .one(&db)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.path, cbz_path.to_string_lossy(), "DB path should be preserved");
        let pages = page::Entity::find()
            .filter(page::Column::VideoId.eq(inserted.last_insert_id))
            .all(&db)
            .await
            .unwrap();
        assert!(pages.is_empty());

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn clear_and_reset_missing_path_has_no_warning_and_shared_path_is_kept() {
        let (dir, db) = setup_test_db("clear-reset-safe").await;
        let series_dir = dir.join("series");
        let manga_id = insert_manga_source(&db, 110, series_dir.to_str().unwrap()).await;

        // 不存在路径不应产生 warning
        let missing = series_dir.join("missing.cbz");
        let missing_str = missing.to_string_lossy().to_string();
        let missing_row = insert_test_video(&db, Some(manga_id), Some(false), 0, &missing_str).await;
        let resp = clear_and_reset_video_status(Path(missing_row.id), Extension(db.clone()))
            .await
            .unwrap();
        let json = serde_json::to_value(resp).unwrap();
        assert_eq!(json["data"]["warning"], serde_json::Value::Null);

        // 被其它行引用的共享路径不删除物理文件
        let shared = series_dir.join("shared.cbz");
        tokio::fs::create_dir_all(&series_dir).await.unwrap();
        tokio::fs::write(&shared, b"shared").await.unwrap();
        let shared_str = shared.to_string_lossy().to_string();
        let row_a = insert_test_video(&db, Some(manga_id), Some(false), 0, &shared_str).await;
        let row_b = insert_test_video(&db, Some(manga_id), Some(false), 0, &shared_str).await;
        let resp = clear_and_reset_video_status(Path(row_a.id), Extension(db.clone()))
            .await
            .unwrap();
        let json = serde_json::to_value(resp).unwrap();
        assert!(
            json["data"]["warning"]
                .as_str()
                .is_some_and(|warning| warning.contains("跳过删除")),
            "shared path must emit a skip warning, got: {json}"
        );
        assert!(shared.exists(), "path referenced by another row must be kept");

        // 解除其它行引用后再清空重置才会删除文件
        let mut other: video::ActiveModel = video::Entity::find_by_id(row_b.id)
            .one(&db)
            .await
            .unwrap()
            .unwrap()
            .into();
        other.path = Set(String::new());
        other.update(&db).await.unwrap();
        let resp = clear_and_reset_video_status(Path(row_a.id), Extension(db.clone()))
            .await
            .unwrap();
        let json = serde_json::to_value(resp).unwrap();
        assert_eq!(json["data"]["warning"], serde_json::Value::Null);
        assert!(!shared.exists());

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn reset_filled_manga_without_failures_is_noop() {
        let (dir, db) = setup_test_db("reset-noop").await;
        let manga_id = insert_manga_source(&db, 111, dir.to_str().unwrap()).await;
        let video_row = insert_test_video(&db, Some(manga_id), Some(false), 4095, "").await;
        let page = insert_test_page(&db, video_row.id, 1, 0).await;

        let resp = reset_video_status(
            Path(video_row.id),
            Extension(db.clone()),
            Json(ResetVideoStatusRequest { force: false }),
        )
        .await
        .unwrap();
        let json = serde_json::to_value(resp).unwrap();
        assert_eq!(json["data"]["resetted"], false);
        assert_eq!(json["data"]["pages"].as_array().unwrap().len(), 1);
        assert_eq!(
            json["data"]["pages"][0]["download_status"],
            serde_json::json!([0, 0, 0, 0, 0])
        );
        assert_eq!(
            json["data"]["video"]["download_status"],
            serde_json::json!([7, 7, 7, 7, 0])
        );

        let stored_video = video::Entity::find_by_id(video_row.id).one(&db).await.unwrap().unwrap();
        assert_eq!(stored_video.download_status, 4095);
        let stored_page = page::Entity::find_by_id(page.id).one(&db).await.unwrap().unwrap();
        assert_eq!(stored_page.download_status, 0);

        // 批量重置同样不把纯归一化当作变更
        let resp = reset_filtered_video_status(
            Extension(db.clone()),
            Json(ResetFilteredVideoStatusRequest {
                collection: None,
                favorite: None,
                submission: None,
                watch_later: None,
                manga: Some(manga_id),
                query: None,
                status_filter: None,
                validation_filter: None,
                created_from: None,
                created_to: None,
                force: false,
            }),
        )
        .await
        .unwrap();
        let json = serde_json::to_value(resp).unwrap();
        assert_eq!(json["data"]["resetted"], false);
        assert_eq!(json["data"]["resetted_videos_count"], 0);
        assert_eq!(json["data"]["resetted_pages_count"], 0);

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn reset_failed_page_cascades_and_normalizes_video() {
        let (dir, db) = setup_test_db("reset-cascade").await;
        let manga_id = insert_manga_source(&db, 112, dir.to_str().unwrap()).await;
        let completed = i64::from(VideoStatus::from([STATUS_OK; 5]));
        let video_row = insert_test_video(&db, Some(manga_id), Some(false), completed, "").await;
        let failed_page = i64::from(PageStatus::from([STATUS_OK, STATUS_OK, STATUS_OK, STATUS_OK, 2]));
        let page = insert_test_page(&db, video_row.id, 1, failed_page).await;
        let untouched_page = insert_test_page(&db, video_row.id, 2, 0).await;

        let resp = reset_video_status(
            Path(video_row.id),
            Extension(db.clone()),
            Json(ResetVideoStatusRequest { force: false }),
        )
        .await
        .unwrap();
        let json = serde_json::to_value(resp).unwrap();
        assert_eq!(json["data"]["resetted"], true);
        assert_eq!(json["data"]["pages"].as_array().unwrap().len(), 2);
        assert_eq!(
            json["data"]["pages"][0]["download_status"],
            serde_json::json!([7, 7, 7, 7, 0])
        );
        assert_eq!(
            json["data"]["pages"][1]["download_status"],
            serde_json::json!([0, 0, 0, 0, 0])
        );
        assert_eq!(
            json["data"]["video"]["download_status"],
            serde_json::json!([7, 7, 7, 7, 0])
        );
        assert_eq!(
            page::Entity::find_by_id(page.id)
                .one(&db)
                .await
                .unwrap()
                .unwrap()
                .download_status,
            4095
        );
        assert_eq!(
            page::Entity::find_by_id(untouched_page.id)
                .one(&db)
                .await
                .unwrap()
                .unwrap()
                .download_status,
            0
        );
        assert_eq!(
            video::Entity::find_by_id(video_row.id)
                .one(&db)
                .await
                .unwrap()
                .unwrap()
                .download_status,
            4095
        );

        // 批量重置只统计真实被重置的分页
        let second = insert_test_video(&db, Some(manga_id), Some(false), completed, "").await;
        insert_test_page(&db, second.id, 1, failed_page).await;
        let resp = reset_filtered_video_status(
            Extension(db.clone()),
            Json(ResetFilteredVideoStatusRequest {
                collection: None,
                favorite: None,
                submission: None,
                watch_later: None,
                manga: Some(manga_id),
                query: None,
                status_filter: None,
                validation_filter: None,
                created_from: None,
                created_to: None,
                force: false,
            }),
        )
        .await
        .unwrap();
        let json = serde_json::to_value(resp).unwrap();
        assert_eq!(json["data"]["resetted"], true);
        assert_eq!(json["data"]["resetted_pages_count"], 1);
        assert_eq!(json["data"]["resetted_videos_count"], 1);

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn reset_force_resets_failed_video_status() {
        let (dir, db) = setup_test_db("reset-force").await;
        let manga_id = insert_manga_source(&db, 113, dir.to_str().unwrap()).await;
        let failed_video = i64::from(VideoStatus::from([STATUS_OK, STATUS_OK, STATUS_OK, STATUS_OK, 2]));
        let video_row = insert_test_video(&db, Some(manga_id), Some(false), failed_video, "").await;

        let resp = reset_video_status(
            Path(video_row.id),
            Extension(db.clone()),
            Json(ResetVideoStatusRequest { force: true }),
        )
        .await
        .unwrap();
        let json = serde_json::to_value(resp).unwrap();
        assert_eq!(json["data"]["resetted"], true);
        assert_eq!(
            json["data"]["video"]["download_status"],
            serde_json::json!([7, 7, 7, 7, 0])
        );
        assert_eq!(
            video::Entity::find_by_id(video_row.id)
                .one(&db)
                .await
                .unwrap()
                .unwrap()
                .download_status,
            4095
        );

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn update_filtered_status_skips_unfilled_manga_and_counts_filled() {
        let (dir, db) = setup_test_db("filtered-unfilled").await;
        let manga_id = insert_manga_source(&db, 114, dir.to_str().unwrap()).await;
        let filled = insert_test_video(&db, Some(manga_id), Some(false), 4095, "").await;
        let unfilled = insert_test_video(&db, Some(manga_id), None, 0, "").await;

        let resp = update_filtered_video_status(
            Extension(db.clone()),
            ValidatedJson(UpdateFilteredVideoStatusRequest {
                collection: None,
                favorite: None,
                submission: None,
                watch_later: None,
                manga: Some(manga_id),
                query: None,
                status_filter: None,
                validation_filter: None,
                created_from: None,
                created_to: None,
                video_updates: vec![status_update(4, 7)],
                page_updates: vec![],
                exclude_manga: false,
            }),
        )
        .await
        .unwrap();
        let json = serde_json::to_value(resp).unwrap();
        assert_eq!(json["data"]["success"], true);
        assert_eq!(json["data"]["updated_videos_count"], 1);
        assert_eq!(
            <[u32; 5]>::from(VideoStatus::from(
                video::Entity::find_by_id(filled.id)
                    .one(&db)
                    .await
                    .unwrap()
                    .unwrap()
                    .download_status
            )),
            [7, 7, 7, 7, 7]
        );
        assert_eq!(
            video::Entity::find_by_id(unfilled.id)
                .one(&db)
                .await
                .unwrap()
                .unwrap()
                .download_status,
            0
        );

        // 全部匹配行都是未填充漫画时没有实际更新, success=false 且 count=0
        let manga_only_unfilled = insert_manga_source(&db, 115, dir.to_str().unwrap()).await;
        let unfilled_only = insert_test_video(&db, Some(manga_only_unfilled), None, 0, "").await;
        let resp = update_filtered_video_status(
            Extension(db.clone()),
            ValidatedJson(UpdateFilteredVideoStatusRequest {
                collection: None,
                favorite: None,
                submission: None,
                watch_later: None,
                manga: Some(manga_only_unfilled),
                query: None,
                status_filter: None,
                validation_filter: None,
                created_from: None,
                created_to: None,
                video_updates: vec![status_update(4, 7)],
                page_updates: vec![],
                exclude_manga: false,
            }),
        )
        .await
        .unwrap();
        let json = serde_json::to_value(resp).unwrap();
        assert_eq!(json["data"]["success"], false);
        assert_eq!(json["data"]["updated_videos_count"], 0);
        assert_eq!(
            video::Entity::find_by_id(unfilled_only.id)
                .one(&db)
                .await
                .unwrap()
                .unwrap()
                .download_status,
            0
        );

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn clear_and_reset_deletes_previous_cbz_and_cleans_old_source_staging() {
        let (dir, db) = setup_test_db("clear-reset-previous").await;
        let current_series_dir = dir.join("new-series");
        let old_series_dir = dir.join("old-series");
        let ep_bvid = "sp5001";
        // 旧目录 Specials/ 下的 CBZ 路径可推导回旧作品根目录
        let new_cbz = old_series_dir.join("Specials").join("new.cbz");
        let old_cbz = old_series_dir.join("Specials").join("old.cbz");
        tokio::fs::create_dir_all(new_cbz.parent().unwrap()).await.unwrap();
        tokio::fs::write(&new_cbz, b"new").await.unwrap();
        tokio::fs::write(&old_cbz, b"old").await.unwrap();
        let old_staging = old_series_dir.join(".pages").join(ep_bvid);
        let current_staging = current_series_dir.join(".pages").join(ep_bvid);
        for staging in [&old_staging, &current_staging] {
            tokio::fs::create_dir_all(staging).await.unwrap();
            tokio::fs::write(staging.join("0001.jpg"), b"x").await.unwrap();
        }
        let old_cbz_str = old_cbz.to_string_lossy().to_string();
        tokio::fs::write(old_staging.join(".previous_cbz"), old_cbz_str.as_bytes())
            .await
            .unwrap();

        let manga_id = insert_manga_source(&db, 120, current_series_dir.to_str().unwrap()).await;
        let inserted = video::Entity::insert(video::ActiveModel {
            bvid: Set(ep_bvid.to_string()),
            name: Set("特典".to_string()),
            manga_id: Set(Some(manga_id)),
            single_page: Set(Some(false)),
            download_status: Set(i64::from(VideoStatus::from([STATUS_OK; 5]))),
            path: Set(new_cbz.to_string_lossy().to_string()),
            ..base_video_active_model()
        })
        .exec(&db)
        .await
        .unwrap();
        insert_test_page(&db, inserted.last_insert_id, 1, 0).await;

        let resp = clear_and_reset_video_status(Path(inserted.last_insert_id), Extension(db.clone()))
            .await
            .unwrap();
        let json = serde_json::to_value(resp).unwrap();
        assert_eq!(json["data"]["warning"], serde_json::Value::Null, "resp: {json}");
        assert!(!new_cbz.exists(), "current cbz should be deleted");
        assert!(!old_cbz.exists(), "previous cbz from marker should be deleted");
        assert!(!old_staging.exists(), "old source staging should be cleaned");
        assert!(!current_staging.exists(), "current source staging should be cleaned");
        let stored = video::Entity::find_by_id(inserted.last_insert_id)
            .one(&db)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.path, new_cbz.to_string_lossy(), "DB path should be preserved");

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn clear_and_reset_warns_when_previous_cbz_is_shared() {
        let (dir, db) = setup_test_db("clear-reset-previous-shared").await;
        let series_dir = dir.join("series");
        let manga_id = insert_manga_source(&db, 121, series_dir.to_str().unwrap()).await;
        let old_cbz = series_dir.join("old.cbz");
        let new_cbz = series_dir.join("new.cbz");
        tokio::fs::create_dir_all(&series_dir).await.unwrap();
        tokio::fs::write(&old_cbz, b"old").await.unwrap();
        tokio::fs::write(&new_cbz, b"new").await.unwrap();
        let old_cbz_str = old_cbz.to_string_lossy().to_string();
        // 另一行仍引用旧路径, 删除时应跳过并给出 warning
        let _other = insert_test_video(&db, Some(manga_id), Some(false), 0, &old_cbz_str).await;
        let row = insert_test_video(&db, Some(manga_id), Some(false), 0, new_cbz.to_string_lossy().as_ref()).await;
        let staging = series_dir.join(".pages").join(&row.bvid);
        tokio::fs::create_dir_all(&staging).await.unwrap();
        tokio::fs::write(staging.join(".previous_cbz"), old_cbz_str.as_bytes())
            .await
            .unwrap();

        let resp = clear_and_reset_video_status(Path(row.id), Extension(db.clone()))
            .await
            .unwrap();
        let json = serde_json::to_value(resp).unwrap();
        assert!(
            json["data"]["warning"]
                .as_str()
                .is_some_and(|warning| warning.contains("跳过删除") && warning.contains(&old_cbz_str)),
            "shared previous path must emit skip warning with path, got: {json}"
        );
        assert!(old_cbz.exists(), "shared previous cbz must be kept");
        assert!(!new_cbz.exists(), "current cbz should be deleted");
        assert!(!staging.exists(), "staging should be cleaned");

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn clear_and_reset_non_manga_does_not_read_marker() {
        let (dir, db) = setup_test_db("clear-reset-non-manga").await;
        let video_dir = dir.join("video");
        tokio::fs::create_dir_all(&video_dir).await.unwrap();
        tokio::fs::write(video_dir.join("page.mp4"), b"x").await.unwrap();
        // 在 video.path 推导出的目录中放置看似漫画的 staging marker, 普通视频不应读取或清理它
        let old_cbz = dir.join("old.cbz");
        tokio::fs::write(&old_cbz, b"keep").await.unwrap();
        let staging = dir.join(".pages").join("normal-bvid");
        tokio::fs::create_dir_all(&staging).await.unwrap();
        tokio::fs::write(staging.join(".previous_cbz"), old_cbz.to_string_lossy().as_bytes())
            .await
            .unwrap();
        let row = video::Entity::insert(video::ActiveModel {
            bvid: Set("normal-bvid".to_string()),
            name: Set("普通视频".to_string()),
            single_page: Set(Some(false)),
            download_status: Set(0),
            valid: Set(true),
            path: Set(video_dir.to_string_lossy().to_string()),
            ..base_video_active_model()
        })
        .exec(&db)
        .await
        .unwrap();

        let resp = clear_and_reset_video_status(Path(row.last_insert_id), Extension(db.clone()))
            .await
            .unwrap();
        let json = serde_json::to_value(resp).unwrap();
        assert_eq!(json["data"]["warning"], serde_json::Value::Null, "resp: {json}");
        assert!(!video_dir.exists(), "normal video path should be removed");
        assert!(old_cbz.exists(), "non-manga video must not read previous marker");
        assert!(staging.exists(), "non-manga video must not clean manga staging");

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}
