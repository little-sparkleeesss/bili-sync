use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use axum::extract::{Extension, Path, Query};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use bili_sync_entity::rule::Rule;
use bili_sync_entity::*;
use bili_sync_migration::Expr;
use futures::stream::FuturesUnordered;
use futures::{StreamExt, TryStreamExt};
use itertools::Itertools;
use sea_orm::ActiveValue::Set;
use sea_orm::entity::prelude::*;
use sea_orm::{ColumnTrait, DatabaseConnection, EntityTrait, QuerySelect, QueryTrait, TransactionTrait};

use crate::adapter::{_ActiveModel, VideoSource as _, VideoSourceEnum};
use crate::api::error::InnerApiError;
use crate::api::request::{
    DefaultPathRequest, FullSyncVideoSourceRequest, InsertCollectionRequest, InsertFavoriteRequest, InsertMangaRequest,
    InsertSubmissionRequest, MangaComicRequest, UpdateVideoSourceRequest,
};
use crate::api::response::{
    FullSyncVideoSourceResponse, MangaComicResponse, UpdateVideoSourceResponse, VideoSource, VideoSourceDetail,
    VideoSourcesDetailsResponse, VideoSourcesResponse,
};
use crate::api::wrapper::{ApiError, ApiResponse, ValidatedJson};
use crate::bilibili::manga::{MangaContext, comic_into_video_stream, fetch_comic_detail, normalize_comic_id};
use crate::bilibili::{BiliClient, Collection, CollectionItem, FavoriteList, Submission};
use crate::config::{PathSafeTemplate, TEMPLATE, VersionedConfig};
use crate::utils::rule::FieldEvaluatable;

pub(super) fn router() -> Router {
    Router::new()
        .route("/video-sources", get(get_video_sources))
        .route("/video-sources/details", get(get_video_sources_details))
        .route(
            "/video-sources/{type}/default-path",
            get(get_video_sources_default_path),
        ) // 仅用于前端获取默认路径
        .route(
            "/video-sources/{type}/{id}",
            put(update_video_source).delete(remove_video_source),
        )
        .route("/video-sources/{type}/{id}/evaluate", post(evaluate_video_source))
        .route("/video-sources/{type}/{id}/full-sync", post(full_sync_video_source))
        .route("/video-sources/favorites", post(insert_favorite))
        .route("/video-sources/collections", post(insert_collection))
        .route("/video-sources/submissions", post(insert_submission))
        .route("/video-sources/manga", post(insert_manga))
        .route("/manga/comic", get(get_manga_comic))
}

/// 列出所有视频来源
pub async fn get_video_sources(
    Extension(db): Extension<DatabaseConnection>,
) -> Result<ApiResponse<VideoSourcesResponse>, ApiError> {
    let (collection, favorite, submission, mut watch_later, manga) = tokio::try_join!(
        collection::Entity::find()
            .select_only()
            .columns([collection::Column::Id, collection::Column::Name])
            .into_model::<VideoSource>()
            .all(&db),
        favorite::Entity::find()
            .select_only()
            .columns([favorite::Column::Id, favorite::Column::Name])
            .into_model::<VideoSource>()
            .all(&db),
        submission::Entity::find()
            .select_only()
            .column(submission::Column::Id)
            .column_as(submission::Column::UpperName, "name")
            .into_model::<VideoSource>()
            .all(&db),
        watch_later::Entity::find()
            .select_only()
            .column(watch_later::Column::Id)
            .column_as(Expr::value("稍后再看"), "name")
            .into_model::<VideoSource>()
            .all(&db),
        manga::Entity::find()
            .select_only()
            .columns([manga::Column::Id, manga::Column::Name])
            .into_model::<VideoSource>()
            .all(&db)
    )?;
    // watch_later 是一个特殊的视频来源，如果不存在则添加一个默认项
    if watch_later.is_empty() {
        watch_later.push(VideoSource {
            id: 1,
            name: "稍后再看".to_string(),
        });
    }
    Ok(ApiResponse::ok(VideoSourcesResponse {
        collection,
        favorite,
        submission,
        watch_later,
        manga,
    }))
}

/// 获取视频来源详情
pub async fn get_video_sources_details(
    Extension(db): Extension<DatabaseConnection>,
) -> Result<ApiResponse<VideoSourcesDetailsResponse>, ApiError> {
    let (mut collections, mut favorites, mut submissions, mut watch_later, mut manga) = tokio::try_join!(
        collection::Entity::find()
            .select_only()
            .columns([
                collection::Column::Id,
                collection::Column::Name,
                collection::Column::Path,
                collection::Column::Rule,
                collection::Column::FilterOption,
                collection::Column::Enabled,
                collection::Column::LatestRowAt
            ])
            .into_model::<VideoSourceDetail>()
            .all(&db),
        favorite::Entity::find()
            .select_only()
            .columns([
                favorite::Column::Id,
                favorite::Column::Name,
                favorite::Column::Path,
                favorite::Column::Rule,
                favorite::Column::FilterOption,
                favorite::Column::Enabled,
                favorite::Column::LatestRowAt
            ])
            .into_model::<VideoSourceDetail>()
            .all(&db),
        submission::Entity::find()
            .select_only()
            .column_as(submission::Column::UpperName, "name")
            .columns([
                submission::Column::Id,
                submission::Column::Path,
                submission::Column::Enabled,
                submission::Column::Rule,
                submission::Column::FilterOption,
                submission::Column::UseDynamicApi,
                submission::Column::LatestRowAt
            ])
            .into_model::<VideoSourceDetail>()
            .all(&db),
        watch_later::Entity::find()
            .select_only()
            .column_as(Expr::value("稍后再看"), "name")
            .columns([
                watch_later::Column::Id,
                watch_later::Column::Path,
                watch_later::Column::Enabled,
                watch_later::Column::Rule,
                watch_later::Column::FilterOption,
                watch_later::Column::LatestRowAt
            ])
            .into_model::<VideoSourceDetail>()
            .all(&db),
        manga::Entity::find()
            .select_only()
            .columns([
                manga::Column::Id,
                manga::Column::Name,
                manga::Column::Path,
                manga::Column::Rule,
                manga::Column::FilterOption,
                manga::Column::Enabled,
                manga::Column::LatestRowAt
            ])
            .into_model::<VideoSourceDetail>()
            .all(&db)
    )?;
    if watch_later.is_empty() {
        watch_later.push(VideoSourceDetail {
            id: 1,
            name: "稍后再看".to_string(),
            path: String::new(),
            rule: None,
            filter_option: None,
            rule_display: None,
            use_dynamic_api: None,
            enabled: false,
            latest_row_at: None,
        })
    }
    for sources in [
        &mut collections,
        &mut favorites,
        &mut submissions,
        &mut watch_later,
        &mut manga,
    ] {
        sources.iter_mut().for_each(|item| {
            if let Some(rule) = &item.rule {
                item.rule_display = Some(rule.to_string());
            }
            item.latest_row_at = item.latest_row_at.filter(|dt| dt.and_utc().timestamp() != 0);
        });
    }
    Ok(ApiResponse::ok(VideoSourcesDetailsResponse {
        collections,
        favorites,
        submissions,
        watch_later,
        manga,
    }))
}

pub async fn get_video_sources_default_path(
    Path(source_type): Path<String>,
    Query(params): Query<DefaultPathRequest>,
) -> Result<ApiResponse<String>, ApiError> {
    let template_name = match source_type.as_str() {
        "favorites" => "favorite_default_path",
        "collections" => "collection_default_path",
        "submissions" => "submission_default_path",
        "manga" => "manga_default_path",
        _ => return Err(InnerApiError::BadRequest("Invalid video source type".to_string()).into()),
    };
    let absolute_only = params.absolute_only;
    let template = TEMPLATE.read();
    let rendered = template.path_safe_render(template_name, &serde_json::to_value(params)?)?;
    Ok(ApiResponse::ok(filter_default_path(rendered, absolute_only)))
}

/// 仅按绝对路径过滤默认路径: `absolute_only` 为 true 且渲染结果不是服务端平台的绝对路径时返回空串
fn filter_default_path(rendered: String, absolute_only: bool) -> String {
    if absolute_only && !std::path::Path::new(&rendered).is_absolute() {
        String::new()
    } else {
        rendered
    }
}

/// 更新视频来源
pub async fn update_video_source(
    Path((source_type, id)): Path<(String, i32)>,
    Extension(db): Extension<DatabaseConnection>,
    ValidatedJson(request): ValidatedJson<UpdateVideoSourceRequest>,
) -> Result<ApiResponse<UpdateVideoSourceResponse>, ApiError> {
    let filter_option = request
        .filter_option
        .as_ref()
        .map(|opt| opt.as_ref().map(serde_json::to_value).transpose())
        .transpose()?; // Option<Option<Value>>，外层区分是否提供，内层为实际值
    let active_model = match source_type.as_str() {
        "collections" => collection::Entity::find_by_id(id).one(&db).await?.map(|model| {
            let mut active_model: collection::ActiveModel = model.into();
            active_model.path = Set(request.path);
            active_model.enabled = Set(request.enabled);
            // rule/filter_option 仅在请求中提供时更新：提供 null 表示清空，缺失表示不更新
            if let Some(rule) = request.rule {
                active_model.rule = Set(rule);
            }
            if let Some(filter_option) = filter_option {
                active_model.filter_option = Set(filter_option);
            }
            _ActiveModel::Collection(active_model)
        }),
        "favorites" => favorite::Entity::find_by_id(id).one(&db).await?.map(|model| {
            let mut active_model: favorite::ActiveModel = model.into();
            active_model.path = Set(request.path);
            active_model.enabled = Set(request.enabled);
            // rule/filter_option 仅在请求中提供时更新：提供 null 表示清空，缺失表示不更新
            if let Some(rule) = request.rule {
                active_model.rule = Set(rule);
            }
            if let Some(filter_option) = filter_option {
                active_model.filter_option = Set(filter_option);
            }
            _ActiveModel::Favorite(active_model)
        }),
        "submissions" => submission::Entity::find_by_id(id).one(&db).await?.map(|model| {
            let mut active_model: submission::ActiveModel = model.into();
            active_model.path = Set(request.path);
            active_model.enabled = Set(request.enabled);
            // rule/filter_option 仅在请求中提供时更新：提供 null 表示清空，缺失表示不更新
            if let Some(rule) = request.rule {
                active_model.rule = Set(rule);
            }
            if let Some(filter_option) = filter_option {
                active_model.filter_option = Set(filter_option);
            }
            if let Some(use_dynamic_api) = request.use_dynamic_api {
                active_model.use_dynamic_api = Set(use_dynamic_api);
            }
            _ActiveModel::Submission(active_model)
        }),
        "manga" => manga::Entity::find_by_id(id).one(&db).await?.map(|model| {
            let mut active_model: manga::ActiveModel = model.into();
            active_model.path = Set(request.path);
            active_model.enabled = Set(request.enabled);
            // 漫画不按过滤规则与流设置过滤, 忽略请求中的 rule 和 filter_option, 不写入这两个字段
            _ActiveModel::Manga(active_model)
        }),
        "watch_later" => match watch_later::Entity::find_by_id(id).one(&db).await? {
            // 稍后再看需要做特殊处理，get 时如果稍后再看不存在返回的是 id 为 1 的假记录
            // 因此此处可能是更新也可能是插入，做个额外的处理
            Some(model) => {
                // 如果有记录，使用 id 对应的记录更新
                let mut active_model: watch_later::ActiveModel = model.into();
                active_model.path = Set(request.path);
                active_model.enabled = Set(request.enabled);
                // rule/filter_option 仅在请求中提供时更新：提供 null 表示清空，缺失表示不更新
                if let Some(rule) = request.rule {
                    active_model.rule = Set(rule);
                }
                if let Some(filter_option) = filter_option {
                    active_model.filter_option = Set(filter_option);
                }
                Some(_ActiveModel::WatchLater(active_model))
            }
            None => {
                if id != 1 {
                    None
                } else {
                    // 如果没有记录且 id 为 1，插入一个新的稍后再看记录
                    Some(_ActiveModel::WatchLater(watch_later::ActiveModel {
                        path: Set(request.path),
                        enabled: Set(request.enabled),
                        rule: Set(request.rule.flatten()),
                        filter_option: Set(filter_option.flatten()),
                        ..Default::default()
                    }))
                }
            }
        },
        _ => return Err(InnerApiError::BadRequest("Invalid video source type".to_string()).into()),
    };
    let Some(active_model) = active_model else {
        return Err(InnerApiError::NotFound(id).into());
    };
    // rule_display 从待持久化的 active_model 计算：请求未携带 rule 时沿用模型中的已有
    // 规则，直接取请求值会把缺失=不更新误报成规则已清空
    let rule_display = active_model_rule(&active_model).map(|rule| rule.to_string());
    active_model.save(&db).await?;
    Ok(ApiResponse::ok(UpdateVideoSourceResponse { rule_display }))
}

/// 取出视频源 ActiveModel 的 rule 字段(已包含请求中的更新)：模型转 ActiveModel 时
/// 所有字段均为 Set，请求未携带 rule 时即为原有规则，与 save 后回查数据库结果一致
fn active_model_rule(active_model: &_ActiveModel) -> Option<&Rule> {
    match active_model {
        _ActiveModel::Collection(am) => am.rule.as_ref().as_ref(),
        _ActiveModel::Favorite(am) => am.rule.as_ref().as_ref(),
        _ActiveModel::Submission(am) => am.rule.as_ref().as_ref(),
        _ActiveModel::WatchLater(am) => am.rule.as_ref().as_ref(),
        _ActiveModel::Manga(am) => am.rule.as_ref().as_ref(),
    }
}

pub async fn remove_video_source(
    Path((source_type, id)): Path<(String, i32)>,
    Extension(db): Extension<DatabaseConnection>,
) -> Result<ApiResponse<bool>, ApiError> {
    // 不允许删除稍后再看
    let video_source: Option<VideoSourceEnum> = match source_type.as_str() {
        "collections" => collection::Entity::find_by_id(id).one(&db).await?.map(Into::into),
        "favorites" => favorite::Entity::find_by_id(id).one(&db).await?.map(Into::into),
        "submissions" => submission::Entity::find_by_id(id).one(&db).await?.map(Into::into),
        "manga" => manga::Entity::find_by_id(id).one(&db).await?.map(Into::into),
        _ => return Err(InnerApiError::BadRequest("Invalid video source type".to_string()).into()),
    };
    let Some(video_source) = video_source else {
        return Err(InnerApiError::NotFound(id).into());
    };
    let manga_staging: Option<HashSet<(PathBuf, String)>> = match &video_source {
        VideoSourceEnum::Manga(manga_source) => {
            let videos = video::Entity::find()
                .filter(manga_source.filter_expr())
                .select_only()
                .columns([video::Column::Bvid, video::Column::Path])
                .into_tuple::<(String, String)>()
                .all(&db)
                .await?;
            let current_series_dir = PathBuf::from(&manga_source.path);
            let mut targets = HashSet::new();
            for (bvid, path) in videos {
                for series_dir in manga_candidate_series_dirs(Some(&current_series_dir), &path) {
                    targets.insert((series_dir, bvid.clone()));
                }
            }
            Some(targets)
        }
        _ => None,
    };
    let txn = db.begin().await?;
    page::Entity::delete_many()
        .filter(
            page::Column::VideoId.in_subquery(
                video::Entity::find()
                    .filter(video_source.filter_expr())
                    .select_only()
                    .column(video::Column::Id)
                    .as_query()
                    .to_owned(),
            ),
        )
        .exec(&txn)
        .await?;
    video::Entity::delete_many()
        .filter(video_source.filter_expr())
        .exec(&txn)
        .await?;
    video_source.delete_from_db(&txn).await?;
    txn.commit().await?;
    // 删除漫画来源后清理各章节的暂存目录(.pages/<ep_id>), 覆盖当前源目录与由旧路径推导的作品目录;
    // 本地已下载的 CBZ 保留
    if let Some(targets) = manga_staging {
        for (series_dir, ep_id) in targets {
            crate::manga_download::cleanup_staging_dir(&series_dir, &ep_id).await;
        }
    }
    Ok(ApiResponse::ok(true))
}

/// 汇总漫画章节可能对应的作品目录: 当前漫画源目录与由 `video.path` 推导的旧作品目录,
/// 去重并忽略空路径. CBZ 位于 `Specials/` 下时 `series_dir_from_cbz_path` 会回到作品根目录.
fn manga_candidate_series_dirs(current_series_dir: Option<&std::path::Path>, video_path: &str) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    if let Some(dir) = current_series_dir
        && !dir.as_os_str().is_empty()
    {
        dirs.push(dir.to_path_buf());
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

pub async fn evaluate_video_source(
    Path((source_type, id)): Path<(String, i32)>,
    Extension(db): Extension<DatabaseConnection>,
) -> Result<ApiResponse<bool>, ApiError> {
    // 找出对应 source 的规则与 video 筛选条件; 所有类型(含漫画)先校验来源存在
    let (rule, filter_condition) = match source_type.as_str() {
        "collections" => {
            let model = collection::Entity::find_by_id(id)
                .one(&db)
                .await?
                .ok_or(InnerApiError::NotFound(id))?;
            (model.rule, video::Column::CollectionId.eq(id))
        }
        "favorites" => {
            let model = favorite::Entity::find_by_id(id)
                .one(&db)
                .await?
                .ok_or(InnerApiError::NotFound(id))?;
            (model.rule, video::Column::FavoriteId.eq(id))
        }
        "submissions" => {
            let model = submission::Entity::find_by_id(id)
                .one(&db)
                .await?
                .ok_or(InnerApiError::NotFound(id))?;
            (model.rule, video::Column::SubmissionId.eq(id))
        }
        "watch_later" => match watch_later::Entity::find_by_id(id).one(&db).await? {
            Some(model) => (model.rule, video::Column::WatchLaterId.eq(id)),
            // get_video_sources_details 在无 watch_later 行时会合成 id=1 的默认项, 前端仍可点击
            // "重新评估规则"; 此时没有实际行可评估, 直接返回成功以保持兼容.
            None if id == 1 => return Ok(ApiResponse::ok(true)),
            None => return Err(InnerApiError::NotFound(id).into()),
        },
        "manga" => {
            manga::Entity::find_by_id(id)
                .one(&db)
                .await?
                .ok_or(InnerApiError::NotFound(id))?;
            // 漫画不按过滤规则跳过章节(对齐 upstream-downstream 行为), 直接成功返回且不修改任何行
            return Ok(ApiResponse::ok(true));
        }
        _ => return Err(InnerApiError::BadRequest("Invalid video source type".to_string()).into()),
    };
    let videos: Vec<(video::Model, Vec<page::Model>)> = video::Entity::find()
        .filter(filter_condition)
        .find_with_related(page::Entity)
        .all(&db)
        .await?;
    let video_should_download_pairs = videos
        .into_iter()
        .map(|(video, pages)| (video.id, rule.evaluate(&video, pages.iter().map(|p| p.duration as u32))))
        .collect::<Vec<(i32, bool)>>();
    let txn = db.begin().await?;
    for chunk in video_should_download_pairs.chunks(500) {
        let sql = format!(
            "WITH tempdata(id, should_download) AS (VALUES {}) \
            UPDATE video \
            SET should_download = tempdata.should_download \
            FROM tempdata \
            WHERE video.id = tempdata.id",
            chunk.iter().map(|item| format!("({}, {})", item.0, item.1)).join(", ")
        );
        txn.execute_unprepared(&sql).await?;
    }
    txn.commit().await?;
    Ok(ApiResponse::ok(true))
}

pub async fn full_sync_video_source(
    Path((source_type, id)): Path<(String, i32)>,
    Extension(db): Extension<DatabaseConnection>,
    Extension(bili_client): Extension<Arc<BiliClient>>,
    Json(request): Json<FullSyncVideoSourceRequest>,
) -> Result<ApiResponse<FullSyncVideoSourceResponse>, ApiError> {
    let video_source: Option<VideoSourceEnum> = match source_type.as_str() {
        "collections" => collection::Entity::find_by_id(id).one(&db).await?.map(Into::into),
        "favorites" => favorite::Entity::find_by_id(id).one(&db).await?.map(Into::into),
        "submissions" => submission::Entity::find_by_id(id).one(&db).await?.map(Into::into),
        "watch_later" => watch_later::Entity::find_by_id(id).one(&db).await?.map(Into::into),
        "manga" => manga::Entity::find_by_id(id).one(&db).await?.map(Into::into),
        _ => return Err(InnerApiError::BadRequest("Invalid video source type".to_string()).into()),
    };
    let Some(video_source) = video_source else {
        return Err(InnerApiError::NotFound(id).into());
    };
    let filter_expr = video_source.filter_expr();
    let manga_series_dir = match &video_source {
        VideoSourceEnum::Manga(manga_source) => Some(std::path::PathBuf::from(&manga_source.path)),
        _ => None,
    };
    let all_bvids: HashSet<String> = if let VideoSourceEnum::Manga(manga_source) = &video_source {
        // 漫画不按 latest_row_at 截断, 拉取完整作品详情并用包含锁定章节在内的全部章节 ID 做差集,
        // 同时补插 DB 中尚不存在的章节(含锁定章节, 锁定状态由 is_locked 与 should_download 标记).
        let credential = VersionedConfig::get().read().credential.clone();
        let bili_snapshot = bili_client.snapshot()?;
        let manga_context = MangaContext::new(&bili_snapshot, &credential);
        let comic = fetch_comic_detail(&manga_source.comic_id.to_string(), &manga_context).await?;
        full_sync_manga_episodes(manga_source, &comic, &db).await?
    } else {
        let credential = &VersionedConfig::get().read().credential;
        let (_, video_streams) = video_source.refresh(&bili_client, credential, &db).await?;
        let all_videos = video_streams
            .try_collect::<Vec<_>>()
            .await
            .context("failed to read all videos from video stream")?;
        all_videos.into_iter().map(|v| v.bvid_owned()).collect::<HashSet<_>>()
    };
    let videos_to_remove = video::Entity::find()
        .filter(video::Column::Bvid.is_not_in(all_bvids).and(filter_expr))
        .select_only()
        .columns([video::Column::Id, video::Column::Path, video::Column::Bvid])
        .into_tuple::<(i32, String, String)>()
        .all(&db)
        .await?;
    if videos_to_remove.is_empty() {
        return Ok(ApiResponse::ok(FullSyncVideoSourceResponse {
            removed_count: 0,
            warnings: None,
        }));
    }
    let remove_count = videos_to_remove.len();
    let txn = db.begin().await?;
    page::Entity::delete_many()
        .filter(page::Column::VideoId.is_in(videos_to_remove.iter().map(|(id, _, _)| *id)))
        .exec(&txn)
        .await?;
    video::Entity::delete_many()
        .filter(video::Column::Id.is_in(videos_to_remove.iter().map(|(id, _, _)| *id)))
        .exec(&txn)
        .await?;
    txn.commit().await?;
    let warnings = cleanup_removed_source_videos(
        &videos_to_remove,
        manga_series_dir.as_deref(),
        request.delete_local,
        &db,
    )
    .await;
    Ok(ApiResponse::ok(FullSyncVideoSourceResponse {
        removed_count: remove_count,
        warnings,
    }))
}

/// 计算漫画全量同步后的水位:
/// - 已发布章节(非未来且 pubtime 非未知 epoch)的最大 pubtime 构成水位下界;
/// - 存量水位在未来时钳回当前时间;
/// - 首次扫描(水位为 1970)且无已发布章节时推进到当前时间, 避免 is_first_scan 长期为 true.
fn manga_full_sync_latest_row_at(
    stored_latest: chrono::DateTime<chrono::Utc>,
    episodes: &[crate::bilibili::manga::MangaEpisode],
    now: chrono::DateTime<chrono::Utc>,
) -> chrono::DateTime<chrono::Utc> {
    let published_max = episodes
        .iter()
        .filter(|episode| episode.pubtime <= now && episode.pubtime.timestamp() > 0)
        .map(|episode| episode.pubtime)
        .max();
    match published_max {
        Some(published_max) => stored_latest.min(now).max(published_max),
        None if stored_latest > now => now,
        None if stored_latest.timestamp() == 0 => now,
        None => stored_latest,
    }
}

/// 全量同步漫画源: 刷新元数据、补插缺失章节、立即填充分页并推进最新水位.
/// 返回上游完整章节 ID 集合(含锁定章节), 供调用方做差集删除.
async fn full_sync_manga_episodes(
    manga_source: &manga::Model,
    comic: &crate::bilibili::manga::MangaComic,
    connection: &DatabaseConnection,
) -> Result<HashSet<String>> {
    let video_source = VideoSourceEnum::Manga(manga_source.clone());
    let mut metadata_source = manga_source.clone();
    crate::adapter::refresh_manga_metadata(&mut metadata_source, comic, connection).await?;

    let all_episode_ids = comic.all_episode_ids();
    let existing_bvids: HashSet<String> = video::Entity::find()
        .filter(video_source.filter_expr())
        .select_only()
        .column(video::Column::Bvid)
        .into_tuple::<String>()
        .all(connection)
        .await?
        .into_iter()
        .collect();
    let missing_bvids: HashSet<String> = all_episode_ids.difference(&existing_bvids).cloned().collect();
    if !missing_bvids.is_empty() {
        let missing_videos = comic_into_video_stream(comic.clone(), Some(missing_bvids))
            .try_collect::<Vec<_>>()
            .await
            .context("failed to build missing manga episode stream")?;
        crate::utils::model::create_videos(missing_videos, &video_source, connection).await?;
    }
    // 补插/解锁后的章节立即填充分页(锁定章节与未来章节由填充器门禁跳过)
    crate::workflow::fill_manga_videos(&video_source, comic, connection).await?;

    let stored_latest = manga_source.latest_row_at.and_utc();
    let desired = manga_full_sync_latest_row_at(stored_latest, &comic.episodes, chrono::Utc::now());
    if desired != stored_latest {
        video_source
            .update_latest_row_at(desired.naive_utc())
            .save(connection)
            .await?;
    }
    Ok(all_episode_ids)
}

/// 全量同步移除章节后的本地清理.
///
/// 漫画源会在清理 staging 前读取各被移除章节的 previous CBZ marker(候选目录包含当前漫画源
/// 目录与由 `video.path` 推导的旧作品目录), 再清理这些目录下对应章节的 `.pages/<ep_id>`;
/// 当 `delete_local` 为 true 时, 把当前路径与 marker 指向的旧 CBZ 一并交给
/// `remove_synced_local_paths` 删除(若为 false 则不删除任何本地文件). 非漫画源不读取 marker,
/// 也不做 staging 清理.
async fn cleanup_removed_source_videos(
    removed: &[(i32, String, String)],
    manga_series_dir: Option<&std::path::Path>,
    delete_local: bool,
    db: &DatabaseConnection,
) -> Option<Vec<String>> {
    let is_manga = manga_series_dir.is_some();
    let mut previous_entries: Vec<(i32, String)> = Vec::new();
    if let Some(series_dir) = manga_series_dir {
        let old_paths: HashSet<&str> = removed.iter().map(|(_, path, _)| path.trim()).collect();
        let mut seen_previous: HashSet<String> = HashSet::new();
        let mut staging_targets: Vec<(String, Vec<PathBuf>)> = Vec::with_capacity(removed.len());
        for (id, path, bvid) in removed {
            let dirs = manga_candidate_series_dirs(Some(series_dir), path);
            for dir in &dirs {
                if let Some(previous) = crate::manga_download::read_previous_cbz_marker_for_episode(dir, bvid).await {
                    let previous = previous.trim().to_string();
                    if !previous.is_empty()
                        && !old_paths.contains(previous.as_str())
                        && seen_previous.insert(previous.clone())
                    {
                        previous_entries.push((*id, previous));
                    }
                }
            }
            staging_targets.push((bvid.clone(), dirs));
        }
        // 被移除章节的暂存目录无论是否删除本地 CBZ 都一并清理
        for (bvid, dirs) in &staging_targets {
            for dir in dirs {
                crate::manga_download::cleanup_staging_dir(dir, bvid).await;
            }
        }
    }
    if !delete_local {
        return None;
    }
    let mut entries: Vec<(i32, String)> = removed.iter().map(|(id, path, _)| (*id, path.clone())).collect();
    entries.extend(previous_entries);
    Some(remove_synced_local_paths(entries, is_manga, db).await)
}

/// 全量同步删除本地文件: 漫画使用安全删除(容忍 NotFound 并保护共享路径),
/// 普通视频删除目录并容忍 NotFound; 返回需要提示给用户的错误/跳过列表.
async fn remove_synced_local_paths(
    entries: Vec<(i32, String)>,
    is_manga: bool,
    connection: &DatabaseConnection,
) -> Vec<String> {
    let tasks = entries
        .into_iter()
        .filter_map(|(row_id, path)| {
            if path.trim().is_empty() {
                return None;
            }
            let connection = connection.clone();
            Some(async move {
                if is_manga {
                    match crate::manga_download::remove_manga_cbz_if_exists(&path, Some(row_id), &connection).await {
                        Ok(crate::manga_download::RemovalOutcome::SkippedShared) => {
                            return Some(format!("路径仍被其它视频记录引用，已跳过删除: {path}"));
                        }
                        Ok(
                            crate::manga_download::RemovalOutcome::Removed
                            | crate::manga_download::RemovalOutcome::Missing,
                        ) => return None,
                        Err(error) => return Some(format!("{:#}", error)),
                    }
                } else {
                    match tokio::fs::remove_dir_all(&path).await {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => {
                            let error = anyhow::Error::new(error).context(format!("failed to remove {path}"));
                            return Some(format!("{:#}", error));
                        }
                    }
                }
                None
            })
        })
        .collect::<FuturesUnordered<_>>();
    tasks.filter_map(futures::future::ready).collect::<Vec<_>>().await
}

/// 新增收藏夹订阅
pub async fn insert_favorite(
    Extension(db): Extension<DatabaseConnection>,
    Extension(bili_client): Extension<Arc<BiliClient>>,
    ValidatedJson(request): ValidatedJson<InsertFavoriteRequest>,
) -> Result<ApiResponse<bool>, ApiError> {
    let credential = &VersionedConfig::get().read().credential;
    let favorite = FavoriteList::new(bili_client.as_ref(), request.fid.to_string(), credential);
    let favorite_info = favorite.get_info().await?;
    favorite::Entity::insert(favorite::ActiveModel {
        f_id: Set(favorite_info.id),
        name: Set(favorite_info.title.clone()),
        path: Set(request.path),
        enabled: Set(false),
        ..Default::default()
    })
    .exec(&db)
    .await?;
    Ok(ApiResponse::ok(true))
}

/// 新增合集/列表订阅
pub async fn insert_collection(
    Extension(db): Extension<DatabaseConnection>,
    Extension(bili_client): Extension<Arc<BiliClient>>,
    ValidatedJson(request): ValidatedJson<InsertCollectionRequest>,
) -> Result<ApiResponse<bool>, ApiError> {
    let credential = &VersionedConfig::get().read().credential;
    let collection = Collection::new(
        bili_client.as_ref(),
        CollectionItem {
            sid: request.sid.to_string(),
            mid: request.mid.to_string(),
            collection_type: request.collection_type,
        },
        credential,
    );
    let collection_info = collection.get_info().await?;
    collection::Entity::insert(collection::ActiveModel {
        s_id: Set(collection_info.sid),
        m_id: Set(collection_info.mid),
        r#type: Set(collection_info.collection_type.into()),
        name: Set(collection_info.name.clone()),
        path: Set(request.path),
        enabled: Set(false),
        ..Default::default()
    })
    .exec(&db)
    .await?;

    Ok(ApiResponse::ok(true))
}

/// 新增投稿订阅
pub async fn insert_submission(
    Extension(db): Extension<DatabaseConnection>,
    Extension(bili_client): Extension<Arc<BiliClient>>,
    ValidatedJson(request): ValidatedJson<InsertSubmissionRequest>,
) -> Result<ApiResponse<bool>, ApiError> {
    let credential = &VersionedConfig::get().read().credential;
    let submission = Submission::new(bili_client.as_ref(), request.upper_id.to_string(), credential);
    let upper = submission.get_info().await?;
    submission::Entity::insert(submission::ActiveModel {
        upper_id: Set(upper.mid.parse()?),
        upper_name: Set(upper.name),
        path: Set(request.path),
        enabled: Set(false),
        ..Default::default()
    })
    .exec(&db)
    .await?;
    Ok(ApiResponse::ok(true))
}

/// 解析并校验漫画 ID / 链接, 返回规范化的数字 comic_id
fn parse_comic_id(raw: &str) -> Result<i64, ApiError> {
    let trimmed = raw.trim();
    if let Ok(id) = trimmed.parse::<i64>()
        && id > 0
    {
        return Ok(id);
    }
    let normalized = normalize_comic_id(trimmed);
    normalized
        .parse::<i64>()
        .ok()
        .filter(|id| *id > 0)
        .ok_or_else(|| InnerApiError::BadRequest("无效的漫画 ID 或链接".to_string()).into())
}

/// 预览漫画作品信息(添加漫画源前的校验与展示)
pub async fn get_manga_comic(
    Extension(bili_client): Extension<Arc<BiliClient>>,
    Query(params): Query<MangaComicRequest>,
) -> Result<ApiResponse<MangaComicResponse>, ApiError> {
    let comic_id = parse_comic_id(&params.comic_id)?;
    let credential = VersionedConfig::get().read().credential.clone();
    let bili_snapshot = bili_client.snapshot()?;
    let manga_context = MangaContext::new(&bili_snapshot, &credential);
    let comic = fetch_comic_detail(&comic_id.to_string(), &manga_context).await?;
    let free_episode_count = comic.episodes.iter().filter(|episode| !episode.is_locked).count();
    Ok(ApiResponse::ok(MangaComicResponse {
        comic_id: comic_id.to_string(),
        title: comic.title,
        author: comic.author,
        intro: comic.intro,
        cover: comic.cover,
        is_finish: comic.is_finish,
        episode_count: comic.episodes.len(),
        free_episode_count,
    }))
}

/// 新增漫画订阅
pub async fn insert_manga(
    Extension(db): Extension<DatabaseConnection>,
    Extension(bili_client): Extension<Arc<BiliClient>>,
    ValidatedJson(request): ValidatedJson<InsertMangaRequest>,
) -> Result<ApiResponse<bool>, ApiError> {
    let comic_id = parse_comic_id(&request.comic_id)?;
    if manga::Entity::find()
        .filter(manga::Column::ComicId.eq(comic_id))
        .one(&db)
        .await?
        .is_some()
    {
        return Err(InnerApiError::BadRequest("该漫画源已存在".to_string()).into());
    }
    let credential = VersionedConfig::get().read().credential.clone();
    let bili_snapshot = bili_client.snapshot()?;
    let manga_context = MangaContext::new(&bili_snapshot, &credential);
    let comic = fetch_comic_detail(&comic_id.to_string(), &manga_context).await?;
    // 并发添加同一漫画时用 ON CONFLICT (comic_id) DO NOTHING 兜底, 冲突时返回 400 而不是 500
    let result = manga::Entity::insert(manga::ActiveModel {
        comic_id: Set(comic_id),
        name: Set(comic.title),
        path: Set(request.path),
        enabled: Set(false),
        ..Default::default()
    })
    .on_conflict(
        sea_orm::sea_query::OnConflict::column(manga::Column::ComicId)
            .do_nothing()
            .to_owned(),
    )
    .exec_without_returning(&db)
    .await?;
    if result == 0 {
        return Err(InnerApiError::BadRequest("该漫画源已存在".to_string()).into());
    }
    Ok(ApiResponse::ok(true))
}

#[cfg(test)]
mod tests {
    use axum::response::IntoResponse;
    use bili_sync_entity::rule::{Condition, RuleTarget};
    use chrono::TimeZone;

    use super::*;

    fn sample_manga_episode(
        ep_id: &str,
        ord: f64,
        pubtime: chrono::DateTime<chrono::Utc>,
        is_locked: bool,
    ) -> crate::bilibili::manga::MangaEpisode {
        crate::bilibili::manga::MangaEpisode {
            ep_id: ep_id.to_string(),
            ord,
            title: format!("标题{ep_id}"),
            short_title: String::new(),
            image_count: 3,
            is_locked,
            pubtime,
            cover: String::new(),
            extra: 0,
            ep_type: 0,
        }
    }

    fn sample_manga_comic(episodes: Vec<crate::bilibili::manga::MangaEpisode>) -> crate::bilibili::manga::MangaComic {
        crate::bilibili::manga::MangaComic {
            title: "测试漫画".to_string(),
            author: "作者".to_string(),
            intro: "简介".to_string(),
            cover: String::new(),
            is_finish: false,
            episodes,
        }
    }

    async fn insert_test_manga_source(db: &DatabaseConnection, latest_row_at: chrono::NaiveDateTime) -> manga::Model {
        let source = manga::Entity::insert(manga::ActiveModel {
            comic_id: Set(25980),
            name: Set("测试漫画".to_string()),
            path: Set(std::env::temp_dir().to_string_lossy().to_string()),
            latest_row_at: Set(latest_row_at),
            ..Default::default()
        })
        .exec(db)
        .await
        .unwrap();
        manga::Entity::find_by_id(source.last_insert_id)
            .one(db)
            .await
            .unwrap()
            .unwrap()
    }

    fn base_video_active_model() -> video::ActiveModel {
        video::ActiveModel {
            id: sea_orm::ActiveValue::NotSet,
            created_at: sea_orm::ActiveValue::NotSet,
            ..video::Model::default().into()
        }
    }
    use crate::bilibili::FilterOption;

    async fn setup_db(name: &str) -> (std::path::PathBuf, DatabaseConnection) {
        let dir = std::env::temp_dir().join(format!(
            "bili-sync-vs-api-{name}-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let db = crate::database::setup_database(&crate::database::database_url(&dir.join("test.sqlite")))
            .await
            .unwrap();
        (dir, db)
    }

    #[test]
    fn filter_default_path_respects_absolute_only() {
        assert_eq!(filter_default_path("漫画/测试".to_string(), true), "");
        assert_eq!(filter_default_path("漫画/测试".to_string(), false), "漫画/测试");
        #[cfg(not(windows))]
        {
            let absolute = "/tmp/测试".to_string();
            assert_eq!(filter_default_path(absolute.clone(), true), absolute);
        }
        #[cfg(windows)]
        {
            let absolute = r"D:\漫画\测试".to_string();
            assert_eq!(filter_default_path(absolute.clone(), true), absolute);
        }
    }

    #[tokio::test]
    async fn evaluate_missing_sources_return_not_found() {
        let (dir, db) = setup_db("evaluate-missing").await;
        for source_type in ["manga", "collections", "favorites", "submissions", "watch_later"] {
            let result = evaluate_video_source(Path((source_type.to_string(), 9999)), Extension(db.clone())).await;
            let Err(err) = result else {
                panic!("missing source {source_type} should return NotFound");
            };
            let resp = err.into_response();
            assert_eq!(
                resp.status(),
                axum::http::StatusCode::NOT_FOUND,
                "source_type={source_type}"
            );
        }
        let result = evaluate_video_source(Path(("invalid".to_string(), 1)), Extension(db.clone())).await;
        let Err(err) = result else {
            panic!("invalid source type should return BadRequest");
        };
        assert_eq!(err.into_response().status(), axum::http::StatusCode::BAD_REQUEST);
        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[test]
    fn manga_full_sync_watermark_rules() {
        let now = chrono::Utc.with_ymd_and_hms(2026, 3, 1, 0, 0, 0).unwrap();
        let epoch = chrono::DateTime::<chrono::Utc>::from_timestamp(0, 0).unwrap();
        let old = now - chrono::Duration::days(10);
        let future = now + chrono::Duration::hours(5);
        let old_ep = sample_manga_episode("1", 1.0, old, false);
        let future_ep = sample_manga_episode("2", 2.0, future, false);
        let epoch_ep = sample_manga_episode("3", 3.0, epoch, false);

        // 首次扫描(1970) 受已发布章节推进, 未来与未知时间章节不参与
        assert_eq!(
            manga_full_sync_latest_row_at(epoch, &[old_ep.clone(), future_ep.clone(), epoch_ep.clone()], now),
            old
        );
        // 存量未来水位钳回当前时间
        assert_eq!(
            manga_full_sync_latest_row_at(future, &[old_ep.clone(), future_ep.clone()], now),
            now
        );
        // 首次扫描且只有未来/未知章节时推进到 now, 避免 is_first_scan 长期为 true
        assert_eq!(
            manga_full_sync_latest_row_at(epoch, &[future_ep.clone(), epoch_ep], now),
            now
        );
        // 正常旧水位且无已发布章节: 保持不变
        assert_eq!(manga_full_sync_latest_row_at(old, &[future_ep], now), old);
        // 已发布章节比存量水位新: 推进到最大已发布时间
        let newer = now - chrono::Duration::hours(1);
        assert_eq!(
            manga_full_sync_latest_row_at(old, &[sample_manga_episode("4", 4.0, newer, false)], now),
            newer
        );
    }

    #[tokio::test]
    async fn full_sync_manga_fills_new_chapters_and_advances_watermark() {
        let (dir, db) = setup_db("manga-full-sync").await;
        let epoch = chrono::DateTime::<chrono::Utc>::from_timestamp(0, 0).unwrap();
        let source = insert_test_manga_source(&db, epoch.naive_utc()).await;
        let old_pub = chrono::Utc.with_ymd_and_hms(2025, 6, 1, 0, 0, 0).unwrap();
        let future_pub = chrono::Utc::now() + chrono::Duration::days(2);
        let comic = sample_manga_comic(vec![
            sample_manga_episode("5001", 1.0, old_pub, false),
            sample_manga_episode("5002", 2.0, old_pub, true),
            sample_manga_episode("5003", 3.0, future_pub, false),
        ]);

        let all_bvids = full_sync_manga_episodes(&source, &comic, &db).await.unwrap();
        assert_eq!(
            all_bvids,
            HashSet::from(["5001".to_string(), "5002".to_string(), "5003".to_string()])
        );

        let rows = video::Entity::find()
            .filter(video::Column::MangaId.eq(source.id))
            .all(&db)
            .await
            .unwrap();
        assert_eq!(rows.len(), 3);
        let by_bvid = rows
            .into_iter()
            .map(|row| (row.bvid.clone(), row))
            .collect::<std::collections::HashMap<_, _>>();
        assert_eq!(
            by_bvid["5001"].single_page,
            Some(false),
            "unlocked published chapter must be filled"
        );
        assert!(by_bvid["5001"].should_download);
        assert_eq!(by_bvid["5002"].single_page, None, "locked chapter stays unfilled");
        assert!(!by_bvid["5002"].should_download);
        assert_eq!(by_bvid["5003"].single_page, None, "future chapter stays unfilled");
        let pages = page::Entity::find()
            .filter(page::Column::VideoId.eq(by_bvid["5001"].id))
            .all(&db)
            .await
            .unwrap();
        assert_eq!(pages.len(), 3);

        let reloaded = manga::Entity::find_by_id(source.id).one(&db).await.unwrap().unwrap();
        assert_ne!(reloaded.latest_row_at.and_utc(), epoch);
        assert!(reloaded.latest_row_at.and_utc() <= chrono::Utc::now());
        assert_eq!(reloaded.latest_row_at.and_utc(), old_pub);
        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn full_sync_manga_clamps_future_watermark_and_advances_without_removals() {
        let (dir, db) = setup_db("manga-full-sync-clamp").await;
        let future_latest = chrono::Utc::now() + chrono::Duration::days(3);
        let source = insert_test_manga_source(&db, future_latest.naive_utc()).await;
        let old_pub = chrono::Utc.with_ymd_and_hms(2025, 6, 1, 0, 0, 0).unwrap();
        let comic = sample_manga_comic(vec![sample_manga_episode("5101", 1.0, old_pub, false)]);
        let before = chrono::Utc::now();
        full_sync_manga_episodes(&source, &comic, &db).await.unwrap();
        let after = chrono::Utc::now();
        let reloaded = manga::Entity::find_by_id(source.id).one(&db).await.unwrap().unwrap();
        let latest = reloaded.latest_row_at.and_utc();
        assert!(latest <= after, "future watermark must be clamped, got {latest}");
        assert!(latest >= before - chrono::Duration::seconds(1));

        // 上游列表与 DB 完全一致(无待删除章节)时, 全量同步仍推进水位并填充补插章节
        let (dir2, db2) = setup_db("manga-full-sync-early-return").await;
        let epoch = chrono::DateTime::<chrono::Utc>::from_timestamp(0, 0).unwrap();
        let source2 = insert_test_manga_source(&db2, epoch.naive_utc()).await;
        let initial = sample_manga_comic(vec![sample_manga_episode("5201", 1.0, old_pub, false)]);
        full_sync_manga_episodes(&source2, &initial, &db2).await.unwrap();
        let reloaded2 = manga::Entity::find_by_id(source2.id).one(&db2).await.unwrap().unwrap();
        assert_eq!(reloaded2.latest_row_at.and_utc(), old_pub);
        let row = video::Entity::find()
            .filter(video::Column::MangaId.eq(source2.id))
            .one(&db2)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.single_page, Some(false));

        let newer_pub = chrono::Utc.with_ymd_and_hms(2025, 7, 1, 0, 0, 0).unwrap();
        let updated = sample_manga_comic(vec![
            sample_manga_episode("5201", 1.0, old_pub, false),
            sample_manga_episode("5202", 2.0, newer_pub, false),
        ]);
        full_sync_manga_episodes(&reloaded2, &updated, &db2).await.unwrap();
        let reloaded3 = manga::Entity::find_by_id(source2.id).one(&db2).await.unwrap().unwrap();
        assert_eq!(reloaded3.latest_row_at.and_utc(), newer_pub);

        drop(db2);
        let _ = tokio::fs::remove_dir_all(&dir2).await;
        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn remove_synced_local_paths_warns_on_shared_path_and_removes_after_unlink() {
        let (dir, db) = setup_db("delete-shared").await;
        let manga_id = manga::Entity::insert(manga::ActiveModel {
            comic_id: Set(25972),
            name: Set("测试漫画".to_string()),
            path: Set(dir.to_string_lossy().to_string()),
            ..Default::default()
        })
        .exec(&db)
        .await
        .unwrap()
        .last_insert_id;
        let shared = dir.join("shared.cbz");
        tokio::fs::write(&shared, b"shared").await.unwrap();
        let shared_str = shared.to_string_lossy().to_string();
        let row_a = video::Entity::insert(video::ActiveModel {
            bvid: Set("4001".to_string()),
            manga_id: Set(Some(manga_id)),
            path: Set(shared_str.clone()),
            ..base_video_active_model()
        })
        .exec(&db)
        .await
        .unwrap()
        .last_insert_id;
        let row_b = video::Entity::insert(video::ActiveModel {
            bvid: Set("4002".to_string()),
            manga_id: Set(Some(manga_id)),
            path: Set(shared_str.clone()),
            ..base_video_active_model()
        })
        .exec(&db)
        .await
        .unwrap()
        .last_insert_id;

        let warnings = remove_synced_local_paths(vec![(row_a, shared_str.clone())], true, &db).await;
        assert_eq!(warnings.len(), 1, "shared path must warn: {warnings:?}");
        assert!(
            warnings[0].contains(&shared_str),
            "warning must include path: {warnings:?}"
        );
        assert!(shared.exists(), "shared path must be kept");

        video::Entity::update_many()
            .col_expr(video::Column::Path, Expr::value(String::new()))
            .filter(video::Column::Id.eq(row_b))
            .exec(&db)
            .await
            .unwrap();
        let warnings = remove_synced_local_paths(vec![(row_a, shared_str.clone())], true, &db).await;
        assert!(warnings.is_empty(), "unlinked path must not warn: {warnings:?}");
        assert!(!shared.exists());

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[test]
    fn parse_comic_id_accepts_digits_and_mc_links() {
        assert_eq!(parse_comic_id("25969").unwrap(), 25969);
        assert_eq!(parse_comic_id("mc25969").unwrap(), 25969);
        assert_eq!(
            parse_comic_id("https://manga.bilibili.com/detail/mc25969?from=search").unwrap(),
            25969
        );
        assert!(parse_comic_id("").is_err());
        assert!(parse_comic_id("not-a-comic").is_err());
        assert!(parse_comic_id("mcabc").is_err());
        assert!(parse_comic_id("0").is_err());
        assert!(parse_comic_id("-1").is_err());
    }

    #[tokio::test]
    async fn insert_manga_rejects_invalid_id_before_network() {
        let (dir, db) = setup_db("insert-invalid").await;
        let bili_client = Arc::new(BiliClient::new());
        for invalid in ["", "abc", "mcxyz", "0"] {
            let result = insert_manga(
                Extension(db.clone()),
                Extension(bili_client.clone()),
                ValidatedJson(InsertMangaRequest {
                    comic_id: invalid.to_string(),
                    path: dir.to_string_lossy().to_string(),
                }),
            )
            .await;
            let Err(err) = result else {
                panic!("invalid comic_id {invalid} should be rejected");
            };
            let resp = err.into_response();
            assert_eq!(resp.status(), axum::http::StatusCode::BAD_REQUEST, "input: {invalid}");
        }
        let count = manga::Entity::find().count(&db).await.unwrap();
        assert_eq!(count, 0);
        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn update_manga_ignores_rule_and_filter_option() {
        let (dir, db) = setup_db("update-rule").await;
        let source = manga::Entity::insert(manga::ActiveModel {
            comic_id: Set(25969),
            name: Set("测试漫画".to_string()),
            path: Set(dir.to_string_lossy().to_string()),
            enabled: Set(false),
            ..Default::default()
        })
        .exec(&db)
        .await
        .unwrap();
        let manga_id = source.last_insert_id;

        let rule = Rule(vec![vec![RuleTarget::Title(Condition::Contains("奇幻".to_string()))]]);
        let new_path = dir.join("new-path").to_string_lossy().to_string();
        update_video_source(
            Path(("manga".to_string(), manga_id)),
            Extension(db.clone()),
            ValidatedJson(UpdateVideoSourceRequest {
                path: new_path.clone(),
                enabled: true,
                rule: Some(Some(rule)),
                filter_option: Some(Some(FilterOption::default())),
                use_dynamic_api: None,
            }),
        )
        .await
        .unwrap();

        let reloaded = manga::Entity::find_by_id(manga_id).one(&db).await.unwrap().unwrap();
        assert_eq!(reloaded.path, new_path);
        assert!(reloaded.enabled);
        assert!(reloaded.rule.is_none(), "manga rule must not be written");
        assert!(
            reloaded.filter_option.is_none(),
            "manga filter_option must not be written"
        );

        // 详情列表包含 manga 源, 且未扫描时 latest_row_at 显示为 None
        let details = get_video_sources_details(Extension(db.clone())).await.unwrap();
        let json = serde_json::to_value(details).unwrap();
        let manga_list = json["data"]["manga"].as_array().unwrap();
        assert_eq!(manga_list.len(), 1);
        assert_eq!(manga_list[0]["path"], serde_json::json!(new_path));
        assert_eq!(manga_list[0]["latest_row_at"], serde_json::Value::Null);

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn evaluate_manga_never_modifies_should_download() {
        let (dir, db) = setup_db("evaluate-noop").await;
        let rule = Rule(vec![vec![RuleTarget::Title(Condition::Contains(
            "绝不匹配".to_string(),
        ))]]);
        let source = manga::Entity::insert(manga::ActiveModel {
            comic_id: Set(25970),
            name: Set("测试漫画".to_string()),
            path: Set(dir.to_string_lossy().to_string()),
            rule: Set(Some(rule)),
            ..Default::default()
        })
        .exec(&db)
        .await
        .unwrap();
        let manga_id = source.last_insert_id;
        let mut keep_ids = Vec::new();
        for (bvid, should) in [("3001", true), ("3002", false)] {
            let res = video::Entity::insert(video::ActiveModel {
                bvid: Set(bvid.to_string()),
                name: Set("测试漫画 第1话".to_string()),
                manga_id: Set(Some(manga_id)),
                should_download: Set(should),
                category: Set(2),
                valid: Set(true),
                ..base_video_active_model()
            })
            .exec(&db)
            .await
            .unwrap();
            keep_ids.push((res.last_insert_id, should));
        }

        evaluate_video_source(Path(("manga".to_string(), manga_id)), Extension(db.clone()))
            .await
            .unwrap();

        for (id, expected) in keep_ids {
            let row = video::Entity::find_by_id(id).one(&db).await.unwrap().unwrap();
            assert_eq!(row.should_download, expected, "should_download must stay unchanged");
        }

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn remove_manga_cleans_staging_but_keeps_cbz() {
        let (dir, db) = setup_db("remove-manga").await;
        let series_dir = dir.join("manga-series");
        let source = manga::Entity::insert(manga::ActiveModel {
            comic_id: Set(25971),
            name: Set("测试漫画".to_string()),
            path: Set(series_dir.to_string_lossy().to_string()),
            ..Default::default()
        })
        .exec(&db)
        .await
        .unwrap();
        let manga_id = source.last_insert_id;
        let inserted = video::Entity::insert(video::ActiveModel {
            bvid: Set("3001".to_string()),
            name: Set("测试漫画 第1话".to_string()),
            manga_id: Set(Some(manga_id)),
            should_download: Set(true),
            category: Set(2),
            valid: Set(true),
            ..base_video_active_model()
        })
        .exec(&db)
        .await
        .unwrap();
        let video_id = inserted.last_insert_id;
        page::Entity::insert(page::ActiveModel {
            video_id: Set(video_id),
            cid: Set(1),
            pid: Set(1),
            name: Set("第1页".to_string()),
            duration: Set(0),
            download_status: Set(0),
            ..Default::default()
        })
        .exec(&db)
        .await
        .unwrap();

        // 删除漫画源会清理 video/page 行与暂存目录, 但不删除本地 CBZ
        let staging = series_dir.join(".pages").join("3001");
        tokio::fs::create_dir_all(&staging).await.unwrap();
        tokio::fs::write(staging.join("0001.jpg"), b"\xff\xd8\xff")
            .await
            .unwrap();
        let cbz_file = series_dir.join("keep.cbz");
        tokio::fs::write(&cbz_file, b"cbz").await.unwrap();
        video::Entity::update_many()
            .col_expr(video::Column::Path, Expr::value(cbz_file.to_string_lossy().to_string()))
            .filter(video::Column::Id.eq(video_id))
            .exec(&db)
            .await
            .unwrap();

        remove_video_source(Path(("manga".to_string(), manga_id)), Extension(db.clone()))
            .await
            .unwrap();

        assert!(manga::Entity::find_by_id(manga_id).one(&db).await.unwrap().is_none());
        assert!(
            video::Entity::find()
                .filter(video::Column::MangaId.eq(manga_id))
                .all(&db)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            page::Entity::find()
                .filter(page::Column::VideoId.eq(video_id))
                .all(&db)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(!staging.exists(), "staging dir should be cleaned up");
        assert!(cbz_file.exists(), "local cbz should be kept on remove");

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn evaluate_watch_later_synthetic_default_and_existing_row() {
        let (dir, db) = setup_db("evaluate-watch-later").await;

        // 数据库无 watch_later 行时, get_video_sources_details 合成的默认项 id=1 评估直接成功
        let resp = evaluate_video_source(Path(("watch_later".to_string(), 1)), Extension(db.clone()))
            .await
            .unwrap();
        let json = serde_json::to_value(resp).unwrap();
        assert_eq!(json["data"], serde_json::json!(true));

        // 其它缺失 id 仍返回 NotFound
        let result = evaluate_video_source(Path(("watch_later".to_string(), 2)), Extension(db.clone())).await;
        let Err(err) = result else {
            panic!("missing watch_later id=2 should return NotFound");
        };
        assert_eq!(err.into_response().status(), axum::http::StatusCode::NOT_FOUND);

        // 存在 watch_later 行时按规则正常评估并更新 should_download
        let rule = Rule(vec![vec![RuleTarget::Title(Condition::Contains("保留".to_string()))]]);
        let watch_later_id = watch_later::Entity::insert(watch_later::ActiveModel {
            path: Set(dir.to_string_lossy().to_string()),
            rule: Set(Some(rule)),
            ..Default::default()
        })
        .exec(&db)
        .await
        .unwrap()
        .last_insert_id;
        assert_eq!(watch_later_id, 1, "fresh db should assign id=1");
        let keep_id = video::Entity::insert(video::ActiveModel {
            bvid: Set("wl-keep".to_string()),
            name: Set("保留这个视频".to_string()),
            watch_later_id: Set(Some(watch_later_id)),
            should_download: Set(false),
            category: Set(1),
            valid: Set(true),
            ..base_video_active_model()
        })
        .exec(&db)
        .await
        .unwrap()
        .last_insert_id;
        let drop_id = video::Entity::insert(video::ActiveModel {
            bvid: Set("wl-drop".to_string()),
            name: Set("其它视频".to_string()),
            watch_later_id: Set(Some(watch_later_id)),
            should_download: Set(true),
            category: Set(1),
            valid: Set(true),
            ..base_video_active_model()
        })
        .exec(&db)
        .await
        .unwrap()
        .last_insert_id;

        evaluate_video_source(Path(("watch_later".to_string(), watch_later_id)), Extension(db.clone()))
            .await
            .unwrap();
        assert!(
            video::Entity::find_by_id(keep_id)
                .one(&db)
                .await
                .unwrap()
                .unwrap()
                .should_download
        );
        assert!(
            !video::Entity::find_by_id(drop_id)
                .one(&db)
                .await
                .unwrap()
                .unwrap()
                .should_download
        );

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn remove_manga_cleans_staging_in_previous_source_dir() {
        let (dir, db) = setup_db("remove-manga-old-dir").await;
        let current_series_dir = dir.join("new-series");
        let old_series_dir = dir.join("old-series");
        let source = manga::Entity::insert(manga::ActiveModel {
            comic_id: Set(25973),
            name: Set("测试漫画".to_string()),
            path: Set(current_series_dir.to_string_lossy().to_string()),
            ..Default::default()
        })
        .exec(&db)
        .await
        .unwrap();
        let manga_id = source.last_insert_id;
        // 旧目录 Specials/ 下的 CBZ 路径可推导回旧作品根目录
        let old_cbz = old_series_dir.join("Specials").join("old.cbz");
        tokio::fs::create_dir_all(old_cbz.parent().unwrap()).await.unwrap();
        tokio::fs::write(&old_cbz, b"cbz").await.unwrap();
        let inserted = video::Entity::insert(video::ActiveModel {
            bvid: Set("sp3001".to_string()),
            name: Set("特典".to_string()),
            manga_id: Set(Some(manga_id)),
            path: Set(old_cbz.to_string_lossy().to_string()),
            ..base_video_active_model()
        })
        .exec(&db)
        .await
        .unwrap();
        let video_id = inserted.last_insert_id;

        let old_staging = old_series_dir.join(".pages").join("sp3001");
        let current_staging = current_series_dir.join(".pages").join("sp3001");
        for staging in [&old_staging, &current_staging] {
            tokio::fs::create_dir_all(staging).await.unwrap();
            tokio::fs::write(staging.join("0001.jpg"), b"x").await.unwrap();
        }

        remove_video_source(Path(("manga".to_string(), manga_id)), Extension(db.clone()))
            .await
            .unwrap();

        assert!(manga::Entity::find_by_id(manga_id).one(&db).await.unwrap().is_none());
        assert!(video::Entity::find_by_id(video_id).one(&db).await.unwrap().is_none());
        assert!(!old_staging.exists(), "old source dir staging should be cleaned");
        assert!(
            !current_staging.exists(),
            "current source dir staging should be cleaned"
        );
        assert!(old_cbz.exists(), "local cbz should be kept on remove");

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn full_sync_cleanup_removes_staging_and_previous_cbz() {
        let (dir, db) = setup_db("full-sync-cleanup").await;
        let current_series_dir = dir.join("new-series");
        let old_series_dir = dir.join("old-series");
        let ep_bvid = "sp4001";
        let current_staging = current_series_dir.join(".pages").join(ep_bvid);
        let old_staging = old_series_dir.join(".pages").join(ep_bvid);
        for staging in [&current_staging, &old_staging] {
            tokio::fs::create_dir_all(staging).await.unwrap();
            tokio::fs::write(staging.join("0001.jpg"), b"x").await.unwrap();
        }
        let new_cbz = old_series_dir.join("Specials").join("new.cbz");
        let old_cbz = old_series_dir.join("Specials").join("old.cbz");
        tokio::fs::create_dir_all(new_cbz.parent().unwrap()).await.unwrap();
        tokio::fs::write(&new_cbz, b"new").await.unwrap();
        tokio::fs::write(&old_cbz, b"old").await.unwrap();
        let old_cbz_str = old_cbz.to_string_lossy().to_string();
        tokio::fs::write(old_staging.join(".previous_cbz"), old_cbz_str.as_bytes())
            .await
            .unwrap();

        let removed = vec![(1, new_cbz.to_string_lossy().to_string(), ep_bvid.to_string())];
        let warnings = cleanup_removed_source_videos(&removed, Some(&current_series_dir), true, &db)
            .await
            .expect("delete_local=true should return warnings vec");
        assert!(warnings.is_empty(), "unexpected warnings: {warnings:?}");
        assert!(!current_staging.exists(), "current source staging should be cleaned");
        assert!(!old_staging.exists(), "old source staging should be cleaned");
        assert!(!new_cbz.exists(), "current cbz should be deleted");
        assert!(!old_cbz.exists(), "previous cbz from marker should be deleted");

        // delete_local=false: staging 仍清理, 但当前与 previous CBZ 都保留, 且不返回 warnings
        tokio::fs::create_dir_all(&old_staging).await.unwrap();
        tokio::fs::write(old_staging.join("0001.jpg"), b"x").await.unwrap();
        tokio::fs::write(old_staging.join(".previous_cbz"), old_cbz_str.as_bytes())
            .await
            .unwrap();
        tokio::fs::write(&new_cbz, b"new").await.unwrap();
        tokio::fs::write(&old_cbz, b"old").await.unwrap();
        let warnings = cleanup_removed_source_videos(&removed, Some(&current_series_dir), false, &db).await;
        assert!(warnings.is_none());
        assert!(
            !old_staging.exists(),
            "staging should be cleaned even when delete_local=false"
        );
        assert!(new_cbz.exists(), "current cbz must be kept when delete_local=false");
        assert!(old_cbz.exists(), "previous cbz must be kept when delete_local=false");

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn full_sync_cleanup_warns_on_shared_previous_cbz() {
        let (dir, db) = setup_db("full-sync-shared-prev").await;
        let series_dir = dir.join("series");
        let ep_bvid = "sp4002";
        let new_cbz = series_dir.join("new.cbz");
        let old_cbz = series_dir.join("old.cbz");
        tokio::fs::create_dir_all(&series_dir).await.unwrap();
        tokio::fs::write(&new_cbz, b"new").await.unwrap();
        tokio::fs::write(&old_cbz, b"old").await.unwrap();
        let old_cbz_str = old_cbz.to_string_lossy().to_string();
        // 另一条视频记录仍引用旧 CBZ 路径, 删除时应跳过并给出 warning
        video::Entity::insert(video::ActiveModel {
            bvid: Set("other-row".to_string()),
            path: Set(old_cbz_str.clone()),
            ..base_video_active_model()
        })
        .exec(&db)
        .await
        .unwrap();
        let staging = series_dir.join(".pages").join(ep_bvid);
        tokio::fs::create_dir_all(&staging).await.unwrap();
        tokio::fs::write(staging.join(".previous_cbz"), old_cbz_str.as_bytes())
            .await
            .unwrap();

        let removed = vec![(999, new_cbz.to_string_lossy().to_string(), ep_bvid.to_string())];
        let warnings = cleanup_removed_source_videos(&removed, Some(&series_dir), true, &db)
            .await
            .expect("delete_local=true should return warnings vec");
        assert_eq!(warnings.len(), 1, "shared previous cbz must warn: {warnings:?}");
        assert!(
            warnings[0].contains(&old_cbz_str) && warnings[0].contains("跳过删除"),
            "warning must mention skipped path: {warnings:?}"
        );
        assert!(old_cbz.exists(), "shared previous cbz must be kept");
        assert!(!new_cbz.exists(), "current cbz should be deleted");
        assert!(!staging.exists(), "staging should be cleaned");

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn remove_synced_local_paths_tolerates_missing_and_removes_existing() {
        let (dir, db) = setup_db("delete-local").await;

        // 不存在的路径不产生 warning
        let missing_dir = dir.join("missing-dir");
        let missing_cbz = dir.join("missing.cbz");
        let warnings = remove_synced_local_paths(
            vec![
                (1, missing_dir.to_string_lossy().to_string()),
                (2, missing_cbz.to_string_lossy().to_string()),
                (3, "   ".to_string()),
            ],
            false,
            &db,
        )
        .await;
        assert!(warnings.is_empty(), "missing paths must not warn: {warnings:?}");
        let warnings = remove_synced_local_paths(vec![(4, missing_cbz.to_string_lossy().to_string())], true, &db).await;
        assert!(warnings.is_empty(), "missing manga cbz must not warn: {warnings:?}");

        // 普通视频目录被递归删除, 漫画 CBZ 文件被删除
        let video_dir = dir.join("video");
        tokio::fs::create_dir_all(&video_dir).await.unwrap();
        tokio::fs::write(video_dir.join("page.mp4"), b"x").await.unwrap();
        let cbz = dir.join("chapter.cbz");
        tokio::fs::write(&cbz, b"cbz").await.unwrap();
        let warnings = remove_synced_local_paths(vec![(5, video_dir.to_string_lossy().to_string())], false, &db).await;
        assert!(warnings.is_empty());
        assert!(!video_dir.exists());
        let warnings = remove_synced_local_paths(vec![(6, cbz.to_string_lossy().to_string())], true, &db).await;
        assert!(warnings.is_empty());
        assert!(!cbz.exists());

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}
