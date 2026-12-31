use std::collections::HashSet;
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
    let template = TEMPLATE.read();
    Ok(ApiResponse::ok(
        template.path_safe_render(template_name, &serde_json::to_value(params)?)?,
    ))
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
    let manga_staging = match &video_source {
        VideoSourceEnum::Manga(manga_source) => {
            let bvids = video::Entity::find()
                .filter(manga_source.filter_expr())
                .select_only()
                .column(video::Column::Bvid)
                .into_tuple::<String>()
                .all(&db)
                .await?;
            Some((std::path::PathBuf::from(&manga_source.path), bvids))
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
    // 删除漫画来源后清理各章节的暂存目录(.pages/<ep_id>), 本地已下载的 CBZ 保留
    if let Some((series_dir, bvids)) = manga_staging {
        for bvid in bvids {
            crate::manga_download::cleanup_staging_dir(&series_dir, &bvid).await;
        }
    }
    Ok(ApiResponse::ok(true))
}

pub async fn evaluate_video_source(
    Path((source_type, id)): Path<(String, i32)>,
    Extension(db): Extension<DatabaseConnection>,
) -> Result<ApiResponse<bool>, ApiError> {
    if source_type == "manga" {
        // 漫画不按过滤规则跳过章节(对齐 upstream-downstream 行为), 直接成功返回且不修改任何行
        return Ok(ApiResponse::ok(true));
    }
    // 找出对应 source 的规则与 video 筛选条件
    let (rule, filter_condition) = match source_type.as_str() {
        "collections" => (
            collection::Entity::find_by_id(id)
                .select_only()
                .column(collection::Column::Rule)
                .into_tuple::<Option<Rule>>()
                .one(&db)
                .await?
                .and_then(|r| r),
            video::Column::CollectionId.eq(id),
        ),
        "favorites" => (
            favorite::Entity::find_by_id(id)
                .select_only()
                .column(favorite::Column::Rule)
                .into_tuple::<Option<Rule>>()
                .one(&db)
                .await?
                .and_then(|r| r),
            video::Column::FavoriteId.eq(id),
        ),
        "submissions" => (
            submission::Entity::find_by_id(id)
                .select_only()
                .column(submission::Column::Rule)
                .into_tuple::<Option<Rule>>()
                .one(&db)
                .await?
                .and_then(|r| r),
            video::Column::SubmissionId.eq(id),
        ),
        "watch_later" => (
            watch_later::Entity::find_by_id(id)
                .select_only()
                .column(watch_later::Column::Rule)
                .into_tuple::<Option<Rule>>()
                .one(&db)
                .await?
                .and_then(|r| r),
            video::Column::WatchLaterId.eq(id),
        ),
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
        let mut metadata_source = manga_source.clone();
        crate::adapter::refresh_manga_metadata(&mut metadata_source, &comic, &db).await?;

        let all_episode_ids = comic.all_episode_ids();
        let existing_bvids: HashSet<String> = video::Entity::find()
            .filter(video_source.filter_expr())
            .select_only()
            .column(video::Column::Bvid)
            .into_tuple::<String>()
            .all(&db)
            .await?
            .into_iter()
            .collect();
        let missing_bvids: HashSet<String> = all_episode_ids.difference(&existing_bvids).cloned().collect();
        if !missing_bvids.is_empty() {
            let missing_videos = comic_into_video_stream(comic.clone(), Some(missing_bvids))
                .try_collect::<Vec<_>>()
                .await
                .context("failed to build missing manga episode stream")?;
            crate::utils::model::create_videos(missing_videos, &video_source, &db).await?;
        }
        all_episode_ids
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
    let mut video_paths = Vec::with_capacity(remove_count);
    let mut video_bvids = Vec::with_capacity(remove_count);
    for (id, path, bvid) in videos_to_remove {
        video_paths.push((id, path));
        video_bvids.push(bvid);
    }
    let txn = db.begin().await?;
    page::Entity::delete_many()
        .filter(page::Column::VideoId.is_in(video_paths.iter().map(|(id, _)| *id)))
        .exec(&txn)
        .await?;
    video::Entity::delete_many()
        .filter(video::Column::Id.is_in(video_paths.iter().map(|(id, _)| *id)))
        .exec(&txn)
        .await?;
    txn.commit().await?;
    // 被移除章节的暂存目录无论是否删除本地 CBZ 都一并清理
    if let Some(series_dir) = manga_series_dir.as_ref() {
        for bvid in &video_bvids {
            crate::manga_download::cleanup_staging_dir(series_dir, bvid).await;
        }
    }
    let is_manga = manga_series_dir.is_some();
    let warnings = if request.delete_local {
        Some(remove_synced_local_paths(video_paths, is_manga, &db).await)
    } else {
        None
    };
    Ok(ApiResponse::ok(FullSyncVideoSourceResponse {
        removed_count: remove_count,
        warnings,
    }))
}

/// 全量同步删除本地文件: 漫画使用安全删除(容忍 NotFound 并保护共享路径),
/// 普通视频删除目录并容忍 NotFound; 返回需要提示给用户的错误列表.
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
                    crate::manga_download::remove_manga_cbz_if_exists(&path, Some(row_id), &connection).await?;
                } else {
                    match tokio::fs::remove_dir_all(&path).await {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => {
                            return Err(anyhow::Error::new(error).context(format!("failed to remove {path}")));
                        }
                    }
                }
                Result::<_, anyhow::Error>::Ok(())
            })
        })
        .collect::<FuturesUnordered<_>>();
    tasks
        .filter_map(|res| futures::future::ready(res.err().map(|e| format!("{:#}", e))))
        .collect::<Vec<_>>()
        .await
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

    use super::*;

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
