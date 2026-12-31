use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::pin::Pin;

use anyhow::{Context, Result, anyhow, bail};
use bili_sync_entity::upper_vec::Upper;
use bili_sync_entity::*;
use futures::stream::{self, FuturesUnordered};
use futures::{Stream, StreamExt, TryStreamExt};
use sea_orm::ActiveValue::{Set, Unchanged};
use sea_orm::entity::prelude::*;
use sea_orm::sea_query::{Alias, ExprTrait, Func};
use sea_orm::{IntoSimpleExpr, QuerySelect, TransactionTrait};
use tokio::fs;

use crate::adapter::{VideoSource, VideoSourceEnum, manga_first_scan_and_latest, manga_incremental_ep_ids};
use crate::bilibili::manga::{
    MAX_PAGES_PER_CHAPTER, MangaComic, MangaContext, comic_into_video_stream, fetch_comic_detail,
};
use crate::bilibili::{BiliClient, BiliError, Dimension, PageInfo, Video, VideoInfo};
use crate::config::{ARGS, Config, PathSafeTemplate};
use crate::downloader::Downloader;
use crate::error::ExecutionStatus;
use crate::notifier::DownloadNotifyInfo;
use crate::utils::danmaku_schedule::should_sync_danmaku;
use crate::utils::download_context::DownloadContext;
use crate::utils::format_arg::{page_format_args, video_format_args};
use crate::utils::model::{
    create_pages, create_videos, filter_unfilled_videos, filter_unhandled_video_pages, set_video_models_invalid,
    update_pages_model, update_video_detail_models, update_videos_model,
};
use crate::utils::nfo::{NFO, ToNFO};
use crate::utils::notify::notify;
use crate::utils::rule::FieldEvaluatable;
use crate::utils::status::{PageStatus, STATUS_OK, VideoStatus};

const DANMAKU_STATUS_OFFSET: usize = 3;
const VIDEO_PAGE_STATUS_OFFSET: usize = 4;

#[allow(clippy::large_enum_variant)]
enum VideoDetailUpdate {
    Invalid(i32),
    Detail(Vec<PageInfo>, video::Model),
}

/// 完整地处理某个视频来源
pub async fn process_video_source(
    video_source: VideoSourceEnum,
    bili_client: &BiliClient,
    connection: &DatabaseConnection,
    template: &handlebars::Handlebars<'_>,
    config: &Config,
) -> Result<()> {
    // 预创建视频源目录，提前检测目录是否可写
    video_source.create_dir_all().await?;
    if let VideoSourceEnum::Manga(manga_source) = video_source {
        return process_manga_source(manga_source, bili_client, connection, template, config).await;
    }
    // 从参数中获取视频列表的 Model 与视频流
    let (video_source, video_streams) = video_source
        .refresh(bili_client, &config.credential, connection)
        .await?;
    // 从视频流中获取新视频的简要信息，写入数据库
    refresh_video_source(&video_source, video_streams, connection).await?;
    // 单独请求视频详情接口，获取视频的详情信息与所有的分页，写入数据库
    fetch_video_details(bili_client, &video_source, connection, config).await?;
    // 根据弹幕更新规则清空弹幕任务的标记位，允许后续任务覆盖
    let danmaku_update_video_ids = prepare_danmaku_updates(&video_source, connection, config).await?;
    if ARGS.scan_only {
        warn!("已开启仅扫描模式，跳过视频下载..");
    } else {
        // 从数据库中查找所有未下载的视频与分页，下载并处理
        let download_notify_info = download_unprocessed_videos(
            bili_client,
            &video_source,
            connection,
            template,
            config,
            &danmaku_update_video_ids,
        )
        .await?;
        if download_notify_info.should_notify() {
            notify(config, bili_client, download_notify_info);
        }
    }
    Ok(())
}

/// 请求接口，获取视频列表中所有新添加的视频信息，将其写入数据库
pub async fn refresh_video_source<'a>(
    video_source: &VideoSourceEnum,
    video_streams: Pin<Box<dyn Stream<Item = Result<VideoInfo>> + 'a + Send>>,
    connection: &DatabaseConnection,
) -> Result<()> {
    video_source.log_refresh_video_start();
    let is_manga = matches!(video_source, VideoSourceEnum::Manga(_));
    let latest_row_at = video_source.get_latest_row_at().and_utc();
    let now = chrono::Utc::now();
    // 漫画源若存量水位已被推到未来, 先钳制回当前时间
    let mut max_datetime = if is_manga && latest_row_at > now {
        now
    } else {
        latest_row_at
    };
    let mut error = Ok(());
    let mut video_streams = video_streams
        .enumerate()
        .take_while(|(idx, res)| {
            match res {
                Err(e) => {
                    // 这里拿到的 e 是引用，无法直接传递所有权
                    // 对于 BiliError，我们需要克隆内部的错误并附带原来的上下文，方便外部检查错误类型
                    // 对于其他错误只保留字符串信息用作提示
                    if let Some(inner) = e.downcast_ref::<BiliError>() {
                        error = Err(inner.clone()).context(e.to_string());
                    } else {
                        error = Err(anyhow!("{:#}", e));
                    }
                    futures::future::ready(false)
                }
                Ok(v) => {
                    // 虽然 video_streams 是从新到旧的，但由于此处是分页请求，极端情况下可能发生访问完第一页时插入了两整页视频的情况
                    // 此时获取到的第二页视频比第一页的还要新，因此为了确保正确，理应对每一页的第一个视频进行时间比较
                    // 但在 streams 的抽象下，无法判断具体是在哪里分页的，所以暂且对每个视频都进行比较，应该不会有太大性能损失
                    let release_datetime = v.release_datetime();
                    // 漫画源忽略未来排期章节对水位的推进, 避免水位被推到未来导致正常新章被跳过
                    if release_datetime > &max_datetime && !(is_manga && release_datetime > &now) {
                        max_datetime = *release_datetime;
                    }
                    futures::future::ready(video_source.should_take(*idx, release_datetime, &latest_row_at))
                }
            }
        })
        .filter_map(|(idx, res)| futures::future::ready(video_source.should_filter(idx, res, &latest_row_at)))
        .chunks(30);
    let mut count = 0;
    while let Some(videos_info) = video_streams.next().await {
        count += videos_info.len();
        create_videos(videos_info, video_source, connection).await?;
    }
    // 如果获取视频分页过程中发生了错误，直接在此处返回，不更新 latest_row_at
    error?;
    if max_datetime != latest_row_at {
        video_source
            .update_latest_row_at(max_datetime.naive_utc())
            .save(connection)
            .await?;
    }
    video_source.log_refresh_video_end(count);
    Ok(())
}

/// 筛选出所有未获取到全部信息的视频，尝试补充其详细信息
pub async fn fetch_video_details(
    bili_client: &BiliClient,
    video_source: &VideoSourceEnum,
    connection: &DatabaseConnection,
    config: &Config,
) -> Result<()> {
    video_source.log_fetch_video_start();
    let videos_model = filter_unfilled_videos(video_source.filter_expr(), connection).await?;
    let mut tasks = stream::iter(videos_model)
        .map(|video_model| async move {
            let video = Video::new(bili_client, video_model.bvid.as_str(), &config.credential);
            match tokio::try_join!(video.get_tags(), video.get_view_info()) {
                Err(e) => {
                    error!(
                        "获取视频 {} - {} 的详细信息失败，错误为：{:#}",
                        &video_model.bvid, &video_model.name, e
                    );
                    if let Some(BiliError::ErrorResponse { code: -404, .. }) = e.downcast_ref::<BiliError>() {
                        Some(VideoDetailUpdate::Invalid(video_model.id))
                    } else {
                        None
                    }
                }
                Ok((tags, mut view_info)) => {
                    let VideoInfo::Detail { pages, .. } = &mut view_info else {
                        unreachable!()
                    };
                    let pages = std::mem::take(pages);
                    // 更新 video model 的各项有关属性
                    let mut video = view_info.into_detail_model(video_model, config.try_upower_anyway);
                    video.single_page = Some(pages.len() == 1);
                    video.tags = Some(tags.into());
                    video.should_download = video_source.rule().evaluate(&video, pages.iter().map(|p| p.duration));
                    Some(VideoDetailUpdate::Detail(pages, video))
                }
            }
        })
        .buffer_unordered(config.concurrent_limit.video)
        .filter_map(futures::future::ready)
        .chunks(15);
    while let Some(details) = tasks.next().await {
        let mut invalid_video_ids = Vec::new();
        let mut pages = Vec::new();
        let mut videos = Vec::new();
        details.into_iter().for_each(|detail| match detail {
            VideoDetailUpdate::Invalid(video_id) => invalid_video_ids.push(video_id),
            VideoDetailUpdate::Detail(video_pages, video) => {
                pages.extend(video_pages.into_iter().map(|p| p.into_active_model(video.id)));
                videos.push(video);
            }
        });
        let txn = connection.begin().await?;
        update_video_detail_models(videos, &txn).await?;
        set_video_models_invalid(invalid_video_ids, &txn).await?;
        create_pages(pages, &txn).await?;
        txn.commit().await?;
    }
    video_source.log_fetch_video_end();
    Ok(())
}

/// 下载所有未处理成功的视频
pub async fn download_unprocessed_videos(
    bili_client: &BiliClient,
    video_source: &VideoSourceEnum,
    connection: &DatabaseConnection,
    template: &handlebars::Handlebars<'_>,
    config: &Config,
    danmaku_update_video_ids: &HashSet<i32>,
) -> Result<DownloadNotifyInfo> {
    video_source.log_download_video_start();
    let downloader = Downloader::new(
        bili_client.client.clone(),
        config.download_chunk_size,
        config.cdn_sorting,
    );
    let source_filter_option = video_source
        .filter_option()
        .as_ref()
        .map(|value| serde_json::from_value(value.clone()))
        .transpose()?;
    let filter_option = source_filter_option.as_ref().unwrap_or(&config.filter_option);
    let cx = DownloadContext::new(
        bili_client,
        video_source,
        template,
        connection,
        &downloader,
        config,
        filter_option,
    );
    let unhandled_videos_pages = filter_unhandled_video_pages(video_source.filter_expr(), connection).await?;
    let mut assigned_upper_ids = HashSet::new();
    let tasks = stream::iter(unhandled_videos_pages)
        .map(|(mut video_model, pages_model)| {
            // 这里按理说是可以直接拿到 assigned_uppers 的，但rust 会错误地认为它引用了 local variable
            // 导致编译出错，暂时先这样单独提取出一个 owned 的 upper id 列表，再在任务内部筛选
            let task_uids = video_model
                .uppers()
                .map(|u| u.mid)
                .filter(|uid| assigned_upper_ids.insert(*uid))
                .collect::<Vec<_>>();
            async move {
                // b 站接口调整导致一段时间内的 tag 被错误保存为 []，迁移文件会将当前的 [] 更新为 None
                // 此处在下载前发现 None 的 tag 尝试重新填充以修复错误
                if video_model.tags.is_none() {
                    video_model.tags = Some(
                        Video::new(cx.bili_client, video_model.bvid.as_str(), &cx.config.credential)
                            .get_tags()
                            .await?
                            .into(),
                    );
                }
                download_video_pages(video_model, pages_model, task_uids, cx).await
            }
        })
        .buffer_unordered(config.concurrent_limit.video);
    let mut risk_control_related_error = None;
    let mut stream = tasks
        // 触发风控时设置 download_aborted 标记并终止流
        .take_while(|res| {
            if let Err(e) = res
                && let Some(e) = e.downcast_ref::<BiliError>()
                && e.is_risk_control_related()
            {
                risk_control_related_error = Some(e.clone());
            }
            futures::future::ready(risk_control_related_error.is_none())
        })
        // 过滤掉没有触发风控的普通 Err，只保留正确返回的 Model
        .filter_map(|res| match res {
            Ok(model) => futures::future::ready(Some(model)),
            Err(error) => {
                // 风控错误已由上面的 take_while 记录并在流结束后 bail, 其余错误在此记录日志, 避免静默丢弃
                let is_risk_control = error
                    .downcast_ref::<BiliError>()
                    .is_some_and(BiliError::is_risk_control_related);
                if !is_risk_control {
                    error!("处理视频失败: {:#}", error);
                }
                futures::future::ready(None)
            }
        })
        // 将成功返回的 Model 按十个一组合并
        .chunks(10);
    let mut download_notify_info = DownloadNotifyInfo::new(video_source.display_name().into());
    while let Some(models) = stream.next().await {
        download_notify_info.record(&models, danmaku_update_video_ids);
        update_videos_model(models, connection).await?;
    }
    if let Some(e) = risk_control_related_error {
        bail!(e);
    }
    video_source.log_download_video_end();
    Ok(download_notify_info)
}

async fn prepare_danmaku_updates(
    video_source: &VideoSourceEnum,
    connection: &DatabaseConnection,
    config: &Config,
) -> Result<HashSet<i32>> {
    if !config.danmaku_update_policy.enabled
        || config.danmaku_update_policy.milestones.is_empty()
        || config.skip_option.no_danmaku
    {
        return Ok(HashSet::new());
    }
    let now = chrono::Utc::now();
    // safety: milestones are checked to be non-empty
    let (first_milestone, last_milestone) = (
        config.danmaku_update_policy.milestones.first().unwrap(),
        config.danmaku_update_policy.milestones.last().unwrap(),
    );
    let (start_hours, end_days) = (first_milestone.start_hours(), last_milestone.end_days());
    let (milestone_newest_pubtime, milestone_oldest_pubtime) = (
        now - chrono::Duration::hours(start_hours),
        now - chrono::Duration::days(end_days),
    );
    let within_schedule = video::Column::Pubtime.gte(milestone_oldest_pubtime.naive_utc());
    let final_sync_pending = page::Column::DanmakuLastSyncedAt
        .is_null()
        .or(page::Column::DanmakuLastSyncedAt
            .into_simple_expr()
            .lt(Func::cust(Alias::new("datetime"))
                .arg(video::Column::Pubtime.into_simple_expr())
                .arg(format!("+{} days", end_days))));
    let candidates = video::Entity::find()
        .filter(
            video::Column::Valid
                .eq(true)
                .and(video::Column::Category.eq(2))
                .and(video::Column::SinglePage.is_not_null())
                .and(video::Column::ShouldDownload.eq(true))
                .and(video::Column::Pubtime.lte(milestone_newest_pubtime.naive_utc()))
                .and(video_source.filter_expr()),
        )
        .find_with_related(page::Entity)
        .filter(PageStatus::query_builder().subtask_succeeded(DANMAKU_STATUS_OFFSET))
        .filter(within_schedule.or(final_sync_pending))
        .all(connection)
        .await?;
    let mut due_page_ids = Vec::new();
    let mut due_video_ids = Vec::new();
    for (video_model, pages) in candidates {
        let page_count_before = due_page_ids.len();
        for page_model in pages {
            if should_sync_danmaku(
                &config.danmaku_update_policy.milestones,
                video_model.pubtime.and_utc(),
                page_model.danmaku_last_synced_at.map(|time| time.and_utc()),
                now,
            ) {
                due_page_ids.push(page_model.id);
            }
        }
        if due_page_ids.len() > page_count_before {
            due_video_ids.push(video_model.id);
        }
    }
    if due_page_ids.is_empty() {
        return Ok(HashSet::new());
    }
    let (reset_video_count, reset_page_count) = (due_video_ids.len(), due_page_ids.len());
    let txn = connection.begin().await?;
    page::Entity::update_many()
        .col_expr(
            page::Column::DownloadStatus,
            PageStatus::query_builder().reset_subtask(DANMAKU_STATUS_OFFSET),
        )
        .filter(page::Column::Id.is_in(due_page_ids))
        .exec(&txn)
        .await?;
    video::Entity::update_many()
        .col_expr(
            video::Column::DownloadStatus,
            VideoStatus::query_builder().reset_subtask(VIDEO_PAGE_STATUS_OFFSET),
        )
        .filter(video::Column::Id.is_in(due_video_ids.iter().copied()))
        .exec(&txn)
        .await?;
    txn.commit().await?;
    if reset_video_count > 0 && reset_page_count > 0 {
        info!(
            "已将 {} 个视频中的 {} 分页加入本次弹幕更新",
            reset_video_count, reset_page_count
        );
    }
    Ok(due_video_ids.into_iter().collect())
}

pub async fn download_video_pages(
    mut video_model: video::Model,
    page_models: Vec<page::Model>,
    upper_uids: Vec<i64>,
    cx: DownloadContext<'_>,
) -> Result<video::Model> {
    if matches!(cx.video_source, VideoSourceEnum::Manga(_)) {
        return crate::manga_download::download_manga_chapter(video_model, page_models, cx).await;
    }
    let mut status = VideoStatus::from(video_model.download_status);
    let separate_status = status.should_run();
    // 未记录路径时填充，已经填充过路径时使用现有的
    let base_path = if !video_model.path.is_empty() {
        PathBuf::from(&video_model.path)
    } else {
        cx.video_source.path().join(
            cx.template
                .path_safe_render("video", &video_format_args(&video_model, &cx.config.time_format))?,
        )
    };
    fs::create_dir_all(&base_path).await?;

    let base_path = dunce::canonicalize(base_path).context("canonicalize video path failed")?;
    let is_single_page = video_model.single_page.context("single_page is null")?;
    let uppers_with_path = video_model
        .uppers()
        .filter_map(|u| {
            if !upper_uids.contains(&u.mid) {
                None
            } else {
                let id_string = u.mid.to_string();
                Some((
                    u,
                    cx.config
                        .upper_path
                        .join(id_string.chars().next()?.to_string())
                        .join(id_string),
                ))
            }
        })
        .collect::<Vec<_>>();
    // 对于单页视频，page 的下载已经足够
    // 对于多页视频，page 下载仅包含了分集内容，需要额外补上视频的 poster 的 tvshow.nfo
    let (res_1, res_2, res_3, res_4, res_5) = tokio::join!(
        // 下载视频封面
        fetch_video_poster(
            separate_status[0] && !is_single_page && !cx.config.skip_option.no_poster,
            &video_model,
            base_path.join("poster.jpg"),
            base_path.join("fanart.jpg"),
            cx
        ),
        // 生成视频信息的 nfo
        generate_video_nfo(
            separate_status[1] && !is_single_page && !cx.config.skip_option.no_video_nfo,
            &video_model,
            base_path.join("tvshow.nfo"),
            cx
        ),
        // 下载 Up 主头像
        fetch_upper_face(
            separate_status[2] && !cx.config.skip_option.no_upper,
            &uppers_with_path,
            cx
        ),
        // 生成 Up 主信息的 nfo
        generate_upper_nfo(
            separate_status[3] && !cx.config.skip_option.no_upper,
            &video_model,
            &uppers_with_path,
            cx,
        ),
        // 分发并执行分页下载的任务
        dispatch_download_page(separate_status[4], &video_model, page_models, &base_path, cx)
    );
    let results = [res_1.into(), res_2.into(), res_3.into(), res_4.into(), res_5.into()];
    status.update_status(&results);
    results
        .iter()
        .take(4)
        .zip(["封面", "详情", "作者头像", "作者详情"])
        .for_each(|(res, task_name)| match res {
            ExecutionStatus::Skipped => info!("处理视频「{}」{}已成功过，跳过", &video_model.name, task_name),
            ExecutionStatus::Succeeded => info!("处理视频「{}」{}成功", &video_model.name, task_name),
            ExecutionStatus::Ignored(e) => {
                error!(
                    "处理视频「{}」{}出现常见错误，已忽略：{:#}",
                    &video_model.name, task_name, e
                )
            }
            ExecutionStatus::Failed(e) => {
                error!("处理视频「{}」{}失败：{:#}", &video_model.name, task_name, e)
            }
            ExecutionStatus::Fixed(_) => unreachable!(),
        });
    for result in results {
        if let ExecutionStatus::Failed(e) = result
            && let Ok(e) = e.downcast::<BiliError>()
            && e.is_risk_control_related()
        {
            bail!(e);
        }
    }
    video_model.download_status = status.into();
    video_model.path = base_path.to_string_lossy().into_owned();
    Ok(video_model)
}

/// 分发并执行分页下载任务，当且仅当所有分页成功下载或达到最大重试次数时返回 Ok，否则根据失败原因返回对应的错误
pub async fn dispatch_download_page(
    should_run: bool,
    video_model: &video::Model,
    page_models: Vec<page::Model>,
    base_path: &Path,
    cx: DownloadContext<'_>,
) -> Result<ExecutionStatus> {
    if !should_run {
        return Ok(ExecutionStatus::Skipped);
    }
    let tasks = stream::iter(page_models)
        .map(|page_model| download_page(video_model, page_model, base_path, cx))
        .buffer_unordered(cx.config.concurrent_limit.page);
    let (mut risk_control_related_error, mut target_status) = (None, STATUS_OK);
    let mut stream = tasks
        .take_while(|res| {
            match res {
                Ok(model) => {
                    // 该视频的所有分页的下载状态都会在此返回，需要根据这些状态确认视频层“分页下载”子任务的状态
                    // 在过去的实现中，此处仅仅根据 page_download_status 的最高标志位来判断，如果最高标志位是 true 则认为完成
                    // 这样会导致即使分页中有失败到 MAX_RETRY 的情况，视频层的分页下载状态也会被认为是 Succeeded，不够准确
                    // 新版本实现会将此处取值为所有子任务状态的最小值，这样只有所有分页的子任务全部成功时才会认为视频层的分页下载状态是 Succeeded
                    let separate_status: [u32; 5] = PageStatus::from(model.download_status).into();
                    for status in separate_status {
                        target_status = target_status.min(status);
                    }
                }
                Err(e) => {
                    if let Some(e) = e.downcast_ref::<BiliError>()
                        && e.is_risk_control_related()
                    {
                        risk_control_related_error = Some(e.clone());
                    }
                }
            }
            // 仅在发生风控时终止流，其它情况继续执行
            futures::future::ready(risk_control_related_error.is_none())
        })
        .filter_map(|res| futures::future::ready(res.ok()))
        .chunks(10);
    while let Some(models) = stream.next().await {
        update_pages_model(models, cx.connection).await?;
    }
    if let Some(e) = risk_control_related_error {
        bail!(e);
    }
    // 视频中“分页下载”任务的状态始终与所有分页的最小状态一致
    Ok(ExecutionStatus::Fixed(target_status))
}

/// 下载分页并返回更新了下载状态的分页模型，发生风控时返回错误
pub async fn download_page(
    video_model: &video::Model,
    mut page_model: page::Model,
    base_path: &Path,
    cx: DownloadContext<'_>,
) -> Result<page::Model> {
    let mut status = PageStatus::from(page_model.download_status);
    let separate_status = status.should_run();
    let is_single_page = video_model.single_page.context("single_page is null")?;
    // 未记录路径时填充，已经填充过路径时使用现有的
    let (base_path, base_name) = if let Some(old_video_path) = &page_model.path
        && !old_video_path.is_empty()
    {
        let old_video_path = Path::new(old_video_path);
        let old_video_filename = old_video_path
            .file_name()
            .context("invalid page path format")?
            .to_string_lossy();
        if is_single_page {
            // 单页下的路径是 {base_path}/{base_name}.mp4
            (
                old_video_path.parent().context("invalid page path format")?,
                old_video_filename.trim_end_matches(".mp4").to_string(),
            )
        } else {
            // 多页下的路径是 {base_path}/Season 1/{base_name} - S01Exx.mp4
            (
                old_video_path
                    .parent()
                    .and_then(|p| p.parent())
                    .context("invalid page path format")?,
                old_video_filename
                    .rsplit_once(" - ")
                    .context("invalid page path format")?
                    .0
                    .to_string(),
            )
        }
    } else {
        (
            base_path,
            cx.template.path_safe_render(
                "page",
                &page_format_args(video_model, &page_model, &cx.config.time_format),
            )?,
        )
    };
    let base_path = dunce::canonicalize(base_path).context("canonicalize base path failed")?;
    let (poster_path, video_path, nfo_path, danmaku_path, fanart_path, subtitle_path) = if is_single_page {
        (
            base_path.join(format!("{}-poster.jpg", base_name)),
            base_path.join(format!("{}.mp4", base_name)),
            base_path.join(format!("{}.nfo", base_name)),
            base_path.join(format!("{}.zh-CN.default.ass", base_name)),
            Some(base_path.join(format!("{}-fanart.jpg", base_name))),
            base_path.join(format!("{}.srt", base_name)),
        )
    } else {
        (
            base_path
                .join("Season 1")
                .join(format!("{} - S01E{:0>2}-thumb.jpg", base_name, page_model.pid)),
            base_path
                .join("Season 1")
                .join(format!("{} - S01E{:0>2}.mp4", base_name, page_model.pid)),
            base_path
                .join("Season 1")
                .join(format!("{} - S01E{:0>2}.nfo", base_name, page_model.pid)),
            base_path
                .join("Season 1")
                .join(format!("{} - S01E{:0>2}.zh-CN.default.ass", base_name, page_model.pid)),
            // 对于多页视频，会在上一步 fetch_video_poster 中获取剧集的 fanart，无需在此处下载单集的
            None,
            base_path
                .join("Season 1")
                .join(format!("{} - S01E{:0>2}.srt", base_name, page_model.pid)),
        )
    };
    let dimension = match (page_model.width, page_model.height) {
        (Some(width), Some(height)) => Some(Dimension {
            width: width as u32,
            height: height as u32,
            rotate: 0,
        }),
        _ => None,
    };
    let page_info = PageInfo {
        cid: page_model.cid,
        duration: page_model.duration as u32,
        dimension,
        ..Default::default()
    };
    let (res_1, res_2, res_3, res_4, res_5) = tokio::join!(
        // 下载分页封面
        fetch_page_poster(
            separate_status[0] && !cx.config.skip_option.no_poster,
            video_model,
            &page_model,
            poster_path,
            fanart_path,
            cx
        ),
        // 下载分页视频
        fetch_page_video(separate_status[1], video_model, &page_info, &video_path, cx),
        // 生成分页视频信息的 nfo
        generate_page_nfo(
            separate_status[2] && !cx.config.skip_option.no_video_nfo,
            video_model,
            &page_model,
            nfo_path,
            cx,
        ),
        // 下载分页弹幕
        fetch_page_danmaku(
            separate_status[3] && !cx.config.skip_option.no_danmaku,
            video_model,
            &page_info,
            danmaku_path,
            cx,
        ),
        // 下载分页字幕
        fetch_page_subtitle(
            separate_status[4] && !cx.config.skip_option.no_subtitle,
            video_model,
            &page_info,
            &subtitle_path,
            cx
        )
    );
    let results = [res_1.into(), res_2.into(), res_3.into(), res_4.into(), res_5.into()];
    status.update_status(&results);
    let danmaku_succeeded = matches!(&results[DANMAKU_STATUS_OFFSET], ExecutionStatus::Succeeded);
    results
        .iter()
        .zip(["封面", "视频", "详情", "弹幕", "字幕"])
        .for_each(|(res, task_name)| match res {
            ExecutionStatus::Skipped => info!(
                "处理视频「{}」第 {} 页{}已成功过，跳过",
                &video_model.name, page_model.pid, task_name
            ),
            ExecutionStatus::Succeeded => info!(
                "处理视频「{}」第 {} 页{}成功",
                &video_model.name, page_model.pid, task_name
            ),
            ExecutionStatus::Ignored(e) => {
                error!(
                    "处理视频「{}」第 {} 页{}出现常见错误，已忽略：{:#}",
                    &video_model.name, page_model.pid, task_name, e
                )
            }
            ExecutionStatus::Failed(e) => error!(
                "处理视频「{}」第 {} 页{}失败：{:#}",
                &video_model.name, page_model.pid, task_name, e
            ),
            ExecutionStatus::Fixed(_) => unreachable!(),
        });
    for result in results {
        if let ExecutionStatus::Failed(e) = result
            && let Ok(e) = e.downcast::<BiliError>()
            && e.is_risk_control_related()
        {
            bail!(e);
        }
    }
    page_model.download_status = status.into();
    page_model.path = Some(video_path.to_string_lossy().into_owned());
    if danmaku_succeeded {
        page_model.danmaku_last_synced_at = Some(chrono::Utc::now().naive_utc());
    }
    Ok(page_model)
}

pub async fn fetch_page_poster(
    should_run: bool,
    video_model: &video::Model,
    page_model: &page::Model,
    poster_path: PathBuf,
    fanart_path: Option<PathBuf>,
    cx: DownloadContext<'_>,
) -> Result<ExecutionStatus> {
    if !should_run {
        return Ok(ExecutionStatus::Skipped);
    }
    let single_page = video_model.single_page.context("single_page is null")?;
    let url = if single_page {
        // 单页视频直接用视频的封面
        video_model.cover.as_str()
    } else {
        // 多页视频，如果单页没有封面，就使用视频的封面
        match &page_model.image {
            Some(url) => url.as_str(),
            None => video_model.cover.as_str(),
        }
    };
    cx.downloader.fetch_image(url, &poster_path).await?;
    if let Some(fanart_path) = fanart_path {
        fs::copy(&poster_path, &fanart_path).await?;
    }
    Ok(ExecutionStatus::Succeeded)
}

pub async fn fetch_page_video(
    should_run: bool,
    video_model: &video::Model,
    page_info: &PageInfo,
    page_path: &Path,
    cx: DownloadContext<'_>,
) -> Result<ExecutionStatus> {
    if !should_run {
        return Ok(ExecutionStatus::Skipped);
    }
    let bili_video = Video::new(cx.bili_client, video_model.bvid.as_str(), &cx.config.credential);
    let streams = bili_video
        .get_page_analyzer(page_info)
        .await?
        .best_stream(cx.filter_option)?;
    cx.downloader.fetch_video(&streams, page_path).await?;
    Ok(ExecutionStatus::Succeeded)
}

pub async fn fetch_page_danmaku(
    should_run: bool,
    video_model: &video::Model,
    page_info: &PageInfo,
    danmaku_path: PathBuf,
    cx: DownloadContext<'_>,
) -> Result<ExecutionStatus> {
    if !should_run {
        return Ok(ExecutionStatus::Skipped);
    }
    let bili_video = Video::new(cx.bili_client, video_model.bvid.as_str(), &cx.config.credential);
    bili_video
        .get_danmaku_writer(page_info)
        .await?
        .write(danmaku_path, &cx.config.danmaku_option)
        .await?;
    Ok(ExecutionStatus::Succeeded)
}

pub async fn fetch_page_subtitle(
    should_run: bool,
    video_model: &video::Model,
    page_info: &PageInfo,
    subtitle_path: &Path,
    cx: DownloadContext<'_>,
) -> Result<ExecutionStatus> {
    if !should_run {
        return Ok(ExecutionStatus::Skipped);
    }
    let bili_video = Video::new(cx.bili_client, video_model.bvid.as_str(), &cx.config.credential);
    let subtitles = bili_video.get_subtitles(page_info).await?;
    let tasks = subtitles
        .into_iter()
        .map(|subtitle| async move {
            let path = subtitle_path.with_extension(format!("{}.srt", subtitle.lan));
            tokio::fs::write(path, subtitle.body.to_string()).await
        })
        .collect::<FuturesUnordered<_>>();
    tasks.try_collect::<()>().await?;
    Ok(ExecutionStatus::Succeeded)
}

pub async fn generate_page_nfo(
    should_run: bool,
    video_model: &video::Model,
    page_model: &page::Model,
    nfo_path: PathBuf,
    cx: DownloadContext<'_>,
) -> Result<ExecutionStatus> {
    if !should_run {
        return Ok(ExecutionStatus::Skipped);
    }
    let single_page = video_model.single_page.context("single_page is null")?;
    let nfo = if single_page {
        NFO::Movie(video_model.to_nfo(cx.config.nfo_time_type))
    } else {
        NFO::Episode(page_model.to_nfo(cx.config.nfo_time_type))
    };
    generate_nfo(nfo, nfo_path).await?;
    Ok(ExecutionStatus::Succeeded)
}

pub async fn fetch_video_poster(
    should_run: bool,
    video_model: &video::Model,
    poster_path: PathBuf,
    fanart_path: PathBuf,
    cx: DownloadContext<'_>,
) -> Result<ExecutionStatus> {
    if !should_run {
        return Ok(ExecutionStatus::Skipped);
    }
    cx.downloader.fetch_image(&video_model.cover, &poster_path).await?;
    fs::copy(&poster_path, &fanart_path).await?;
    Ok(ExecutionStatus::Succeeded)
}

pub async fn fetch_upper_face(
    should_run: bool,
    uppers_with_path: &[(Upper<i64, &str>, PathBuf)],
    cx: DownloadContext<'_>,
) -> Result<ExecutionStatus> {
    if !should_run || uppers_with_path.is_empty() {
        return Ok(ExecutionStatus::Skipped);
    }
    let tasks = uppers_with_path
        .iter()
        .map(|(upper, base_path)| async move {
            cx.downloader
                .fetch_image(upper.face, &base_path.join("folder.jpg"))
                .await?;
            Ok::<(), anyhow::Error>(())
        })
        .collect::<FuturesUnordered<_>>();
    tasks.try_collect::<()>().await?;
    Ok(ExecutionStatus::Succeeded)
}

pub async fn generate_upper_nfo(
    should_run: bool,
    video_model: &video::Model,
    uppers_with_path: &[(Upper<i64, &str>, PathBuf)],
    cx: DownloadContext<'_>,
) -> Result<ExecutionStatus> {
    if !should_run {
        return Ok(ExecutionStatus::Skipped);
    }
    let tasks = uppers_with_path
        .iter()
        .map(|(upper, base_path)| {
            generate_nfo(
                NFO::Upper((video_model, upper).to_nfo(cx.config.nfo_time_type)),
                base_path.join("person.nfo"),
            )
        })
        .collect::<FuturesUnordered<_>>();
    tasks.try_collect::<()>().await?;
    Ok(ExecutionStatus::Succeeded)
}

pub async fn generate_video_nfo(
    should_run: bool,
    video_model: &video::Model,
    nfo_path: PathBuf,
    cx: DownloadContext<'_>,
) -> Result<ExecutionStatus> {
    if !should_run {
        return Ok(ExecutionStatus::Skipped);
    }
    generate_nfo(NFO::TVShow(video_model.to_nfo(cx.config.nfo_time_type)), nfo_path).await?;
    Ok(ExecutionStatus::Succeeded)
}

/// 创建 nfo_path 的父目录，然后写入 nfo 文件
async fn generate_nfo(nfo: NFO<'_>, nfo_path: PathBuf) -> Result<()> {
    if let Some(parent) = nfo_path.parent() {
        fs::create_dir_all(parent).await?;
    }
    fs::write(nfo_path, nfo.generate_nfo().await?.as_bytes()).await?;
    Ok(())
}

/// 处理单个漫画源的一轮同步:
/// 拉取一次作品详情 -> 同步已有章节元数据与锁定状态 -> 按 pubtime 增量收录新章节
/// -> 纯本地填充分页 -> 下载待处理章节.
async fn process_manga_source(
    mut manga_source: manga::Model,
    bili_client: &BiliClient,
    connection: &DatabaseConnection,
    template: &handlebars::Handlebars<'_>,
    config: &Config,
) -> Result<()> {
    let manga_context = MangaContext::new(bili_client, &config.credential);
    // fail-closed: 详情拉取失败直接返回 Err, 不做任何元数据修改或下载
    let comic = fetch_comic_detail(&manga_source.comic_id.to_string(), &manga_context).await?;
    // 必须在 refresh_video_source 插入新章节之前查询首次扫描标记与 latest_row_at
    let (is_first_scan, latest_row_at) = manga_first_scan_and_latest(&manga_source, connection).await?;
    let manga_id = manga_source.id;
    crate::adapter::refresh_manga_metadata(&mut manga_source, &comic, connection).await?;

    let video_source = VideoSourceEnum::Manga(manga_source);
    refresh_manga_video_stream(
        &video_source,
        manga_id,
        &comic,
        is_first_scan,
        latest_row_at,
        connection,
    )
    .await?;

    video_source.log_fetch_video_start();
    fill_manga_videos(&video_source, &comic, connection).await?;
    video_source.log_fetch_video_end();

    if ARGS.scan_only {
        warn!("已开启仅扫描模式，跳过视频下载..");
        return Ok(());
    }
    let download_notify_info = download_unprocessed_videos(
        bili_client,
        &video_source,
        connection,
        template,
        config,
        &HashSet::new(),
    )
    .await?;
    if download_notify_info.should_notify() {
        notify(config, bili_client, download_notify_info);
    }
    Ok(())
}

/// 计算本轮漫画增量筛选的 ep_id 集合: 在 pubtime > latest_row_at 的基础上,
/// 排除数据库中已存在的章节, 避免未来 pubtime 的已入库章节每轮重复进入增量流.
async fn manga_incremental_filter_ids(
    manga_id: i32,
    comic: &MangaComic,
    is_first_scan: bool,
    latest_row_at: chrono::DateTime<chrono::Utc>,
    connection: &DatabaseConnection,
) -> Result<HashSet<String>> {
    let mut filter_ep_ids = manga_incremental_ep_ids(comic, is_first_scan, latest_row_at);
    if !filter_ep_ids.is_empty() {
        let existing_bvids: Vec<String> = video::Entity::find()
            .filter(video::Column::MangaId.eq(manga_id))
            .filter(video::Column::Bvid.is_in(filter_ep_ids.iter().cloned()))
            .select_only()
            .column(video::Column::Bvid)
            .into_tuple::<String>()
            .all(connection)
            .await?;
        for bvid in existing_bvids {
            filter_ep_ids.remove(&bvid);
        }
    }
    Ok(filter_ep_ids)
}

/// 计算本轮漫画增量筛选实际使用的 (是否首次扫描, 截止时间):
/// 若存量水位已被推到未来(且已有行, 即非首次扫描), 说明上次真实扫描到 now 之间的章节可能被跳过,
/// 本轮按首次扫描处理(传 UNIX_EPOCH 并返回 is_first_scan=true), 由调用方按 DB 已存在 bvid 做差集避免重复入库.
fn effective_incremental_args(
    is_first_scan: bool,
    latest_row_at: chrono::DateTime<chrono::Utc>,
    now: chrono::DateTime<chrono::Utc>,
) -> (bool, chrono::DateTime<chrono::Utc>) {
    if !is_first_scan && latest_row_at > now {
        let epoch = chrono::DateTime::<chrono::Utc>::from_timestamp(0, 0).expect("UNIX_EPOCH is valid");
        (true, epoch)
    } else {
        (is_first_scan, latest_row_at)
    }
}

/// 刷新漫画源视频流并钳制水位:
/// 1) 旧版本可能已把 latest_row_at 推到未来, 本轮按首次扫描全量差集补回缺失章节, 避免永久漏章;
/// 2) refresh_video_source 已忽略未来章节对水位的推进, 这里再兜底把仍大于当前时间的存量水位钳回当前时间.
async fn refresh_manga_video_stream(
    video_source: &VideoSourceEnum,
    manga_id: i32,
    comic: &MangaComic,
    is_first_scan: bool,
    latest_row_at: chrono::DateTime<chrono::Utc>,
    connection: &DatabaseConnection,
) -> Result<()> {
    let now = chrono::Utc::now();
    let (effective_first_scan, effective_latest) = effective_incremental_args(is_first_scan, latest_row_at, now);
    let filter_ep_ids =
        manga_incremental_filter_ids(manga_id, comic, effective_first_scan, effective_latest, connection).await?;
    let video_stream = comic_into_video_stream(comic.clone(), Some(filter_ep_ids));
    refresh_video_source(video_source, video_stream, connection).await?;
    let stored = manga::Entity::find_by_id(manga_id).one(connection).await?;
    if let Some(stored) = stored {
        let now = chrono::Utc::now();
        if stored.latest_row_at.and_utc() > now {
            video_source
                .update_latest_row_at(now.naive_utc())
                .save(connection)
                .await?;
        }
    }
    Ok(())
}

/// 用作品详情中的 image_count 在本地为未填充章节填充分页, 不发起任何网络请求, 也不执行规则过滤.
pub(crate) async fn fill_manga_videos(
    video_source: &VideoSourceEnum,
    comic: &MangaComic,
    connection: &DatabaseConnection,
) -> Result<()> {
    let VideoSourceEnum::Manga(manga_source) = video_source else {
        return Ok(());
    };
    let videos_model = filter_unfilled_videos(video_source.filter_expr(), connection).await?;
    if videos_model.is_empty() {
        return Ok(());
    }
    let now = chrono::Utc::now();
    let episodes = comic
        .episodes
        .iter()
        .map(|episode| (episode.ep_id.as_str(), episode))
        .collect::<HashMap<_, _>>();

    for video_model in videos_model {
        if video_model.is_locked {
            continue;
        }
        let Some(episode) = episodes.get(video_model.bvid.as_str()) else {
            warn!(
                "漫画章节「{}」({}) 未在作品详情中找到, 保留未填充状态等待下轮重试",
                video_model.name, video_model.bvid
            );
            continue;
        };
        // 未来排期章节(且未锁定)暂不填充, 避免提前进入下载; 发布后每轮扫描仍会查询未填充行并补填
        if episode.is_locked || episode.pubtime > now {
            continue;
        }
        // 详情页数为 0 时先按 1 页临时填充, 由下载阶段 reconcile_pages 按真实页数校正
        let page_count = episode.image_count.clamp(1, MAX_PAGES_PER_CHAPTER);
        let chapter_label = format!("{} ({})", video_model.name, video_model.bvid);
        if let Err(error) = process_manga_video(video_model, page_count, connection, manga_source).await {
            error!("填充漫画章节「{}」分页失败: {:#}", chapter_label, error);
        }
    }
    Ok(())
}

/// 在单个事务内插入分页行并规范化漫画章节的 single_page / tags / should_download / download_status.
async fn process_manga_video(
    video_model: video::Model,
    page_count: u32,
    connection: &DatabaseConnection,
    manga_source: &manga::Model,
) -> Result<()> {
    let page_count = page_count.clamp(1, MAX_PAGES_PER_CHAPTER);
    let txn = connection.begin().await?;

    let existing = page::Entity::find()
        .filter(page::Column::VideoId.eq(video_model.id))
        .count(&txn)
        .await?;
    if existing == 0 {
        let page_models = (1..=page_count as i32)
            .map(|pid| page::ActiveModel {
                video_id: Set(video_model.id),
                cid: Set(pid as i64),
                pid: Set(pid),
                name: Set(format!("第{}页", pid)),
                duration: Set(0),
                download_status: Set(0),
                ..Default::default()
            })
            .collect::<Vec<_>>();
        page::Entity::insert_many(page_models).exec(&txn).await?;
    }

    let status = VideoStatus::from(video_model.download_status);
    let download_status =
        if !status.get_completed() && status.should_run()[crate::manga_download::CHAPTER_SUBTASK_OFFSET] {
            let old_subtask4 = <[u32; 5]>::from(status)[crate::manga_download::CHAPTER_SUBTASK_OFFSET];
            i64::from(VideoStatus::from([
                STATUS_OK,
                STATUS_OK,
                STATUS_OK,
                STATUS_OK,
                old_subtask4,
            ]))
        } else {
            video_model.download_status
        };

    video::ActiveModel {
        id: Unchanged(video_model.id),
        manga_id: Set(Some(manga_source.id)),
        single_page: Set(Some(page_count <= 1)),
        tags: Set(Some(Vec::<String>::new().into())),
        should_download: Set(!video_model.is_locked),
        download_status: Set(download_status),
        ..Default::default()
    }
    .update(&txn)
    .await?;
    txn.commit().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use chrono::{TimeZone, Utc};
    use sea_orm::QueryOrder;

    use super::*;
    use crate::bilibili::manga::MangaEpisode;
    use crate::database::{database_url, setup_database};
    use crate::utils::model::create_videos;

    fn manga_video_info(ep: &MangaEpisode, comic_title: &str, comic_cover: &str) -> VideoInfo {
        let (share_copy, episode_number) = crate::bilibili::manga::episode_share_copy(comic_title, ep);
        VideoInfo::Manga {
            __marker: (),
            title: comic_title.to_string(),
            bvid: ep.ep_id.clone(),
            cover: if !ep.cover.is_empty() {
                ep.cover.clone()
            } else {
                comic_cover.to_string()
            },
            intro: String::new(),
            pubtime: ep.pubtime,
            show_title: Some(ep.title.clone()),
            episode_number,
            share_copy: Some(share_copy),
            author: Some("作者".to_string()),
            is_locked: ep.is_locked,
        }
    }

    async fn setup_temp_db(test_name: &str) -> (PathBuf, DatabaseConnection) {
        let dir = std::env::temp_dir().join(format!(
            "bili-sync-workflow-{test_name}-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let connection = setup_database(&database_url(&dir.join("test.sqlite"))).await.unwrap();
        (dir, connection)
    }

    async fn setup_manga_source(connection: &DatabaseConnection, latest_row_at: chrono::NaiveDateTime) -> manga::Model {
        let result = manga::Entity::insert(manga::ActiveModel {
            comic_id: Set(25969),
            name: Set("测试漫画".to_string()),
            path: Set("/tmp/bili-sync-manga-test".to_string()),
            latest_row_at: Set(latest_row_at),
            enabled: Set(true),
            ..Default::default()
        })
        .exec(connection)
        .await
        .unwrap();
        manga::Entity::find_by_id(result.last_insert_id)
            .one(connection)
            .await
            .unwrap()
            .unwrap()
    }

    fn sample_episode(ep_id: &str, ord: f64, pubtime: chrono::DateTime<Utc>, is_locked: bool) -> MangaEpisode {
        MangaEpisode {
            ep_id: ep_id.to_string(),
            ord,
            title: format!("标题{}", ep_id),
            short_title: String::new(),
            image_count: 3,
            is_locked,
            pubtime,
            cover: String::new(),
            extra: 0,
            ep_type: 0,
        }
    }

    #[test]
    fn manga_incremental_ep_ids_first_and_incremental() {
        let t0 = Utc.with_ymd_and_hms(2026, 1, 10, 0, 0, 0).unwrap();
        let epoch = chrono::DateTime::<Utc>::from_timestamp(0, 0).unwrap();
        let comic = MangaComic {
            title: "测试漫画".to_string(),
            author: "作者".to_string(),
            intro: String::new(),
            cover: String::new(),
            is_finish: false,
            episodes: vec![
                sample_episode("101", 1.0, t0 - chrono::Duration::days(10), false),
                sample_episode("102", 2.0, t0, true),
                sample_episode("103", 3.0, t0 + chrono::Duration::hours(1), false),
                sample_episode("104", 4.0, t0 + chrono::Duration::hours(2), true),
                sample_episode("105", 5.0, epoch, true),
            ],
        };
        let first = manga_incremental_ep_ids(&comic, true, t0);
        assert_eq!(first.len(), 5);
        // 同秒章节使用 >= 纳入, 避免同秒新章被漏收; 未知 pubtime (epoch) 章节始终放行
        let inc = manga_incremental_ep_ids(&comic, false, t0);
        assert_eq!(
            inc,
            HashSet::from([
                "102".to_string(),
                "103".to_string(),
                "104".to_string(),
                "105".to_string(),
            ])
        );
    }

    #[tokio::test]
    async fn process_manga_video_fills_pages_and_normalizes_status() {
        let (dir, db) = setup_temp_db("fill-manga").await;
        let pubtime = Utc.with_ymd_and_hms(2026, 1, 5, 0, 0, 0).unwrap();
        let source = setup_manga_source(&db, pubtime.naive_utc()).await;
        let source_enum = VideoSourceEnum::Manga(source.clone());
        let ep = sample_episode("2001", 1.0, pubtime, false);
        create_videos(vec![manga_video_info(&ep, "测试漫画", "")], &source_enum, &db)
            .await
            .unwrap();
        let video_model = video::Entity::find()
            .filter(video::Column::MangaId.eq(source.id))
            .one(&db)
            .await
            .unwrap()
            .unwrap();
        let video_id = video_model.id;
        assert!(video_model.single_page.is_none());
        assert_eq!(video_model.download_status, 0);

        process_manga_video(video_model, 3, &db, &source).await.unwrap();

        let updated = video::Entity::find_by_id(video_id).one(&db).await.unwrap().unwrap();
        assert_eq!(updated.single_page, Some(false));
        assert!(updated.should_download);
        assert!(updated.tags.is_some());
        let st = VideoStatus::from(updated.download_status);
        assert!(!st.get_completed());
        assert!(st.should_run()[4]);
        assert_eq!(<[u32; 5]>::from(st), [7, 7, 7, 7, 0]);

        let pending = filter_unfilled_videos(source_enum.filter_expr(), &db).await.unwrap();
        assert!(pending.is_empty());
        let unhandled = filter_unhandled_video_pages(source_enum.filter_expr(), &db)
            .await
            .unwrap();
        assert_eq!(unhandled.len(), 1);
        assert_eq!(unhandled[0].1.len(), 3);

        // 分页已存在时重复填充不重复插入
        process_manga_video(updated, 3, &db, &source).await.unwrap();
        let page_count = page::Entity::find()
            .filter(page::Column::VideoId.eq(video_id))
            .count(&db)
            .await
            .unwrap();
        assert_eq!(page_count, 3);

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn manga_locked_skipped_and_unlocked_filled_in_same_round() {
        let (dir, db) = setup_temp_db("manga-locked-unlock").await;
        // 迁移默认 initial latest_row_at 为 1970-01-01, 首次扫描后推进到流内最大 pubtime (2026-01-05)
        let latest = Utc.with_ymd_and_hms(1970, 1, 1, 0, 0, 0).unwrap();
        let mut source = setup_manga_source(&db, latest.naive_utc()).await;

        // 模拟首次扫描: 老 pubtime 的未锁定章节与锁定章节都入库
        let old_pub = Utc.with_ymd_and_hms(2025, 1, 1, 0, 0, 0).unwrap();
        let new_pub = Utc.with_ymd_and_hms(2026, 1, 5, 0, 0, 0).unwrap();
        let mut comic = MangaComic {
            title: "测试漫画".to_string(),
            author: "作者".to_string(),
            intro: "简介".to_string(),
            cover: String::new(),
            is_finish: false,
            episodes: vec![
                sample_episode("3001", 1.0, old_pub, false),
                sample_episode("3002", 2.0, old_pub, true),
                sample_episode("3003", 3.0, new_pub, true),
            ],
        };

        let (is_first, last_row_at) = manga_first_scan_and_latest(&source, &db).await.unwrap();
        assert!(is_first);
        let filter_ids = manga_incremental_ep_ids(&comic, is_first, last_row_at);
        let source_enum = VideoSourceEnum::Manga(source.clone());
        refresh_video_source(
            &source_enum,
            comic_into_video_stream(comic.clone(), Some(filter_ids)),
            &db,
        )
        .await
        .unwrap();

        let all_rows = video::Entity::find()
            .filter(video::Column::MangaId.eq(source.id))
            .order_by_asc(video::Column::Bvid)
            .all(&db)
            .await
            .unwrap();
        assert_eq!(all_rows.len(), 3, "first scan persists locked and unlocked chapters");
        let locked_row = all_rows.iter().find(|r| r.bvid == "3002").unwrap();
        assert!(locked_row.is_locked);
        assert!(!locked_row.should_download);
        assert!(locked_row.single_page.is_none());

        fill_manga_videos(&source_enum, &comic, &db).await.unwrap();
        let unfilled_after_first = filter_unfilled_videos(source_enum.filter_expr(), &db).await.unwrap();
        assert!(unfilled_after_first.is_empty(), "locked chapters stay unfilled");
        let pending_first = filter_unhandled_video_pages(source_enum.filter_expr(), &db)
            .await
            .unwrap();
        assert_eq!(pending_first.len(), 1);
        assert_eq!(pending_first[0].0.bvid, "3001");

        // 非首次扫描: latest_row_at 已推进, 老 pubtime 的新章节不再收录, 只收 pubtime >= latest_row_at
        // (3003 与水位同秒按 >= 纳入, 已存在章节由入库去重; 3004 早于水位被排除)
        source = manga::Entity::find_by_id(source.id).one(&db).await.unwrap().unwrap();
        assert!(source.latest_row_at > latest.naive_utc());
        let mut comic2 = comic.clone();
        comic2.episodes.push(sample_episode("3004", 4.0, old_pub, false));
        let even_newer = source.latest_row_at.and_utc() + chrono::Duration::hours(1);
        comic2.episodes.push(sample_episode("3005", 5.0, even_newer, false));
        let (is_first2, last_row2) = manga_first_scan_and_latest(&source, &db).await.unwrap();
        assert!(!is_first2);
        let filter_ids2 = manga_incremental_ep_ids(&comic2, is_first2, last_row2);
        assert_eq!(filter_ids2, HashSet::from(["3003".to_string(), "3005".to_string()]));
        refresh_video_source(
            &source_enum,
            comic_into_video_stream(comic2.clone(), Some(filter_ids2)),
            &db,
        )
        .await
        .unwrap();
        let bvids = video::Entity::find()
            .filter(video::Column::MangaId.eq(source.id))
            .all(&db)
            .await
            .unwrap()
            .into_iter()
            .map(|v| v.bvid)
            .collect::<HashSet<_>>();
        assert!(!bvids.contains("3004"));
        assert!(bvids.contains("3005"));

        // 上游解锁 3002: refresh_manga_metadata 保持 single_page=None, fill_manga_videos 当轮填充
        for ep in &mut comic.episodes {
            if ep.ep_id == "3002" {
                ep.is_locked = false;
            }
        }
        for ep in &mut comic2.episodes {
            if ep.ep_id == "3002" {
                ep.is_locked = false;
            }
        }
        crate::adapter::refresh_manga_metadata(&mut source, &comic2, &db)
            .await
            .unwrap();
        let unlocked_before_fill = video::Entity::find()
            .filter(video::Column::Bvid.eq("3002"))
            .one(&db)
            .await
            .unwrap()
            .unwrap();
        assert!(!unlocked_before_fill.is_locked);
        assert!(unlocked_before_fill.should_download);
        assert!(unlocked_before_fill.single_page.is_none());
        assert_eq!(unlocked_before_fill.download_status, 0);
        let unfilled_ready = filter_unfilled_videos(source_enum.filter_expr(), &db).await.unwrap();
        assert!(unfilled_ready.iter().any(|v| v.bvid == "3002"));

        fill_manga_videos(&source_enum, &comic2, &db).await.unwrap();
        let unlocked_after_fill = video::Entity::find()
            .filter(video::Column::Bvid.eq("3002"))
            .one(&db)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(unlocked_after_fill.single_page, Some(false));
        assert!(unlocked_after_fill.tags.is_some());
        assert!(unlocked_after_fill.should_download);
        let pending_after = filter_unhandled_video_pages(source_enum.filter_expr(), &db)
            .await
            .unwrap();
        let pending_bvids = pending_after
            .iter()
            .map(|(v, _)| v.bvid.as_str())
            .collect::<HashSet<_>>();
        assert_eq!(pending_bvids, HashSet::from(["3001", "3002", "3005"]));

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn manga_watermark_clamped_and_future_episode_not_reselected() {
        let (dir, db) = setup_temp_db("manga-watermark").await;
        let epoch = chrono::DateTime::<Utc>::from_timestamp(0, 0).unwrap();
        let source = setup_manga_source(&db, epoch.naive_utc()).await;
        let source_enum = VideoSourceEnum::Manga(source.clone());
        let now = Utc::now();
        let old_pub = now - chrono::Duration::days(1);
        let future_pub = now + chrono::Duration::days(2);
        let mut comic = MangaComic {
            title: "测试漫画".to_string(),
            author: "作者".to_string(),
            intro: "简介".to_string(),
            cover: String::new(),
            is_finish: false,
            episodes: vec![
                sample_episode("4001", 1.0, old_pub, false),
                sample_episode("4002", 2.0, future_pub, false),
            ],
        };

        // (a) 首次扫描含未来 pubtime 章节: 正常入库, 水位不得被推到未来
        let (is_first, latest) = manga_first_scan_and_latest(&source, &db).await.unwrap();
        assert!(is_first);
        refresh_manga_video_stream(&source_enum, source.id, &comic, is_first, latest, &db)
            .await
            .unwrap();
        let reloaded = manga::Entity::find_by_id(source.id).one(&db).await.unwrap().unwrap();
        assert!(
            reloaded.latest_row_at.and_utc() <= Utc::now(),
            "watermark must be clamped to now, got {}",
            reloaded.latest_row_at
        );
        let bvids: HashSet<String> = video::Entity::find()
            .filter(video::Column::MangaId.eq(source.id))
            .all(&db)
            .await
            .unwrap()
            .into_iter()
            .map(|v| v.bvid)
            .collect();
        assert_eq!(bvids, HashSet::from(["4001".to_string(), "4002".to_string()]));

        // (b) 下一轮: 已入库的未来章节不再进入增量流, 新发布的正常章节(now - 1min)能被收进
        let normal_pub = Utc::now() - chrono::Duration::minutes(1);
        comic.episodes.push(sample_episode("4003", 3.0, normal_pub, false));
        let (is_first2, latest2) = manga_first_scan_and_latest(&reloaded, &db).await.unwrap();
        assert!(!is_first2);
        let filter_ids = manga_incremental_filter_ids(source.id, &comic, is_first2, latest2, &db)
            .await
            .unwrap();
        assert_eq!(filter_ids, HashSet::from(["4003".to_string()]));
        refresh_manga_video_stream(&source_enum, source.id, &comic, is_first2, latest2, &db)
            .await
            .unwrap();
        let reloaded2 = manga::Entity::find_by_id(source.id).one(&db).await.unwrap().unwrap();
        assert!(reloaded2.latest_row_at.and_utc() <= Utc::now());
        let bvids2: HashSet<String> = video::Entity::find()
            .filter(video::Column::MangaId.eq(source.id))
            .all(&db)
            .await
            .unwrap()
            .into_iter()
            .map(|v| v.bvid)
            .collect();
        assert_eq!(
            bvids2,
            HashSet::from(["4001".to_string(), "4002".to_string(), "4003".to_string()])
        );

        // 再次下一轮: 无新章节时增量筛选为空, 未来章节不会每轮重复选中
        let (is_first3, latest3) = manga_first_scan_and_latest(&reloaded2, &db).await.unwrap();
        assert!(!is_first3);
        let filter_ids3 = manga_incremental_filter_ids(source.id, &comic, is_first3, latest3, &db)
            .await
            .unwrap();
        assert!(filter_ids3.is_empty(), "unexpected incremental ids: {filter_ids3:?}");

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn manga_refresh_clamps_legacy_future_watermark() {
        let (dir, db) = setup_temp_db("manga-watermark-legacy").await;
        let now = Utc::now();
        let source = setup_manga_source(&db, (now + chrono::Duration::days(1)).naive_utc()).await;
        let source_enum = VideoSourceEnum::Manga(source.clone());
        let comic = MangaComic {
            title: "测试漫画".to_string(),
            author: "作者".to_string(),
            intro: String::new(),
            cover: String::new(),
            is_finish: false,
            episodes: vec![sample_episode("4101", 1.0, now - chrono::Duration::minutes(5), false)],
        };
        let (is_first, latest) = manga_first_scan_and_latest(&source, &db).await.unwrap();
        assert!(is_first);
        refresh_manga_video_stream(&source_enum, source.id, &comic, is_first, latest, &db)
            .await
            .unwrap();
        let reloaded = manga::Entity::find_by_id(source.id).one(&db).await.unwrap().unwrap();
        assert!(
            reloaded.latest_row_at.and_utc() <= Utc::now(),
            "legacy future watermark must be clamped, got {}",
            reloaded.latest_row_at
        );

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[test]
    fn effective_incremental_args_resets_legacy_future_watermark() {
        let now = Utc.with_ymd_and_hms(2026, 2, 1, 0, 0, 0).unwrap();
        let past = now - chrono::Duration::hours(1);
        let future = now + chrono::Duration::hours(1);
        let epoch = chrono::DateTime::<Utc>::from_timestamp(0, 0).unwrap();
        // 非首次扫描且存量水位在未来: 回退到首次扫描语义
        assert_eq!(effective_incremental_args(false, future, now), (true, epoch));
        // 正常非未来水位保持严格增量
        assert_eq!(effective_incremental_args(false, past, now), (false, past));
        // 首次扫描原样保留
        assert_eq!(effective_incremental_args(true, future, now), (true, future));
    }

    #[tokio::test]
    async fn manga_legacy_future_watermark_refills_missing_old_chapters() {
        let (dir, db) = setup_temp_db("manga-watermark-legacy-missing").await;
        let now = Utc::now();
        let source = setup_manga_source(&db, (now + chrono::Duration::days(1)).naive_utc()).await;
        let source_enum = VideoSourceEnum::Manga(source.clone());
        let last_real_scan = now - chrono::Duration::hours(2);
        // 已有章节行, 但存量水位被推到未来
        let existing_ep = sample_episode("4200", 1.0, last_real_scan, false);
        create_videos(vec![manga_video_info(&existing_ep, "测试漫画", "")], &source_enum, &db)
            .await
            .unwrap();
        // 缺失旧章节: 发布于上次真实扫描与 now 之间
        let missing_pub = now - chrono::Duration::minutes(30);
        let future_pub = now + chrono::Duration::hours(2);
        let comic = MangaComic {
            title: "测试漫画".to_string(),
            author: "作者".to_string(),
            intro: String::new(),
            cover: String::new(),
            is_finish: false,
            episodes: vec![
                existing_ep,
                sample_episode("4201", 2.0, missing_pub, false),
                sample_episode("4202", 3.0, future_pub, false),
            ],
        };

        let (is_first, latest) = manga_first_scan_and_latest(&source, &db).await.unwrap();
        assert!(!is_first, "existing rows mean non-first scan");
        assert!(latest > now);
        let (effective_first, effective_latest) = effective_incremental_args(is_first, latest, now);
        let filter_ids = manga_incremental_filter_ids(source.id, &comic, effective_first, effective_latest, &db)
            .await
            .unwrap();
        assert_eq!(
            filter_ids,
            HashSet::from(["4201".to_string(), "4202".to_string()]),
            "missing old chapter and unseen future chapter selected, existing chapter excluded"
        );

        refresh_manga_video_stream(&source_enum, source.id, &comic, is_first, latest, &db)
            .await
            .unwrap();
        let bvids: HashSet<String> = video::Entity::find()
            .filter(video::Column::MangaId.eq(source.id))
            .all(&db)
            .await
            .unwrap()
            .into_iter()
            .map(|v| v.bvid)
            .collect();
        assert_eq!(
            bvids,
            HashSet::from(["4200".to_string(), "4201".to_string(), "4202".to_string()])
        );
        let reloaded = manga::Entity::find_by_id(source.id).one(&db).await.unwrap().unwrap();
        assert!(reloaded.latest_row_at.and_utc() <= Utc::now());

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn fill_manga_videos_skips_future_scheduled_chapters() {
        let (dir, db) = setup_temp_db("fill-manga-future").await;
        let now = Utc::now();
        let source = setup_manga_source(&db, (now - chrono::Duration::days(1)).naive_utc()).await;
        let source_enum = VideoSourceEnum::Manga(source.clone());
        let epoch = chrono::DateTime::<Utc>::from_timestamp(0, 0).unwrap();
        let past_ep = sample_episode("5001", 1.0, now - chrono::Duration::hours(1), false);
        let future_ep = sample_episode("5002", 2.0, now + chrono::Duration::hours(1), false);
        let unknown_ep = sample_episode("5003", 3.0, epoch, false);
        create_videos(
            vec![
                manga_video_info(&past_ep, "测试漫画", ""),
                manga_video_info(&future_ep, "测试漫画", ""),
                manga_video_info(&unknown_ep, "测试漫画", ""),
            ],
            &source_enum,
            &db,
        )
        .await
        .unwrap();
        let comic = MangaComic {
            title: "测试漫画".to_string(),
            author: "作者".to_string(),
            intro: String::new(),
            cover: String::new(),
            is_finish: false,
            episodes: vec![past_ep, future_ep.clone(), unknown_ep],
        };

        fill_manga_videos(&source_enum, &comic, &db).await.unwrap();
        let past_row = video::Entity::find()
            .filter(video::Column::Bvid.eq("5001"))
            .one(&db)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(past_row.single_page, Some(false));
        assert!(past_row.tags.is_some());
        let unknown_row = video::Entity::find()
            .filter(video::Column::Bvid.eq("5003"))
            .one(&db)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(unknown_row.single_page, Some(false));
        let future_row = video::Entity::find()
            .filter(video::Column::Bvid.eq("5002"))
            .one(&db)
            .await
            .unwrap()
            .unwrap();
        assert!(future_row.single_page.is_none(), "future chapter must stay unfilled");
        assert_eq!(future_row.download_status, 0);
        assert!(future_row.tags.is_none());
        let unfilled = filter_unfilled_videos(source_enum.filter_expr(), &db).await.unwrap();
        assert_eq!(
            unfilled.iter().map(|v| v.bvid.as_str()).collect::<HashSet<_>>(),
            HashSet::from(["5002"])
        );

        // 章节发布后下一轮扫描可以正常填充
        let mut comic2 = comic.clone();
        for ep in &mut comic2.episodes {
            if ep.ep_id == "5002" {
                ep.pubtime = Utc::now() - chrono::Duration::seconds(1);
            }
        }
        fill_manga_videos(&source_enum, &comic2, &db).await.unwrap();
        let published_row = video::Entity::find()
            .filter(video::Column::Bvid.eq("5002"))
            .one(&db)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(published_row.single_page, Some(false));
        assert!(published_row.tags.is_some());
        let unfilled2 = filter_unfilled_videos(source_enum.filter_expr(), &db).await.unwrap();
        assert!(unfilled2.is_empty());

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}
