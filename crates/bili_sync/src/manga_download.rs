//! 哔哩哔哩漫画章节下载与 CBZ 打包
//!
//! 目录布局 (源 path 即作品目录, 默认模板 `漫画/{{name}}`):
//! ```text
//! <系列目录>/
//! ├── 作品名 - 0001 话标题.cbz
//! ├── Specials/作品名 SP01 特典标题.cbz
//! ├── cover.jpg
//! └── .nomedia
//! ```
//! 暂存目录为 `<系列目录>/.pages/<ep_id>`, 断点续传看分页状态位下标 4、有效缓存文件与
//! `manifest.json` 中的 URL 指纹(去 query), 章节成功后在一个事务里更新所有 `page` 行与
//! `video` 行, 随后清理暂存目录

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use bili_sync_entity::{page, video};
use chrono::FixedOffset;
use futures::StreamExt;
use sea_orm::ActiveValue::{Set, Unchanged};
use sea_orm::prelude::*;
use sea_orm::{PaginatorTrait, QuerySelect, TransactionTrait};
use tokio::io::AsyncReadExt;
use tokio::sync::{Mutex as AsyncMutex, Semaphore};
use tracing::{debug, info, warn};

use crate::adapter::VideoSourceEnum;
use crate::bilibili::BiliError;
use crate::bilibili::manga::{
    EncryptedPageRequest, MangaContext, MangaPage, fetch_chapter_pages, fetch_page_images, short_url,
};
use crate::utils::download_context::DownloadContext;
use crate::utils::filenamify::filenamify;
use crate::utils::status::{PageStatus, STATUS_OK, VideoStatus};

/// 漫画章节与分页只使用下标 4 的子任务位表示状态, 下标 0~3 固定为 STATUS_OK (未填充除外)
pub(crate) const CHAPTER_SUBTASK_OFFSET: usize = 4;
const MAX_RETRY: u32 = 4;
const STAGING_ROOT_NAME: &str = ".pages";
const SPECIALS_DIR_NAME: &str = "Specials";
const ENCRYPTED_BATCH_SIZE: usize = 16;
const STAGING_MANIFEST_NAME: &str = "manifest.json";
const PREVIOUS_CBZ_MARKER_NAME: &str = ".previous_cbz";
const MANIFEST_FLUSH_THRESHOLD: usize = 16;
const MAX_IMAGE_BYTES: usize = 128 * 1024 * 1024;
const IMAGE_FETCH_TIMEOUT: Duration = Duration::from_secs(180);

/// 保护特典选号与 `video.path` 落库这一小段临界区, 保证并发特典不重号且重启后可复用同一编号
static SPECIAL_ALLOC_LOCK: OnceLock<AsyncMutex<()>> = OnceLock::new();

/// 下载并打包一话漫画.
///
/// 未填充 (`single_page` 为 `None`) 的章节直接返回, 由填充器处理.
/// 下标 4 不需要运行 (已完成或已达最大重试次数) 的已填充章节规范化状态后早退, 不联网.
/// 非风控失败将下标 4 加 1 写库; 风控错误不消耗重试次数, 原样向上传播.
pub async fn download_manga_chapter(
    mut video_model: video::Model,
    pages: Vec<page::Model>,
    cx: DownloadContext<'_>,
) -> Result<video::Model> {
    let status = VideoStatus::from(video_model.download_status);
    let subtasks: [u32; 5] = status.into();

    if video_model.single_page.is_none() {
        return Ok(video_model);
    }
    // 尚未到发布时间的已填充章节等下一轮再下载: 不修改状态、不联网、不消耗重试
    if video_model.pubtime.and_utc() > chrono::Utc::now() {
        return Ok(video_model);
    }
    if !status.should_run()[CHAPTER_SUBTASK_OFFSET] {
        let normalized = i64::from(VideoStatus::from(chapter_values(subtasks[CHAPTER_SUBTASK_OFFSET])));
        if normalized != video_model.download_status {
            set_video_status(video_model.id, normalized, cx.connection).await?;
            video_model.download_status = normalized;
        }
        return Ok(video_model);
    }

    let initial_sub4 = subtasks[CHAPTER_SUBTASK_OFFSET];
    match download_manga_chapter_inner(video_model.clone(), pages, cx).await {
        Ok(model) => Ok(model),
        Err(error) => {
            if is_risk_control_error(&error) {
                return Err(error);
            }
            let new_sub4 = if initial_sub4 < MAX_RETRY {
                initial_sub4 + 1
            } else {
                initial_sub4
            };
            let new_status = i64::from(VideoStatus::from(chapter_values(new_sub4)));
            if let Err(save_error) = set_video_status(video_model.id, new_status, cx.connection).await {
                warn!("记录漫画章节失败状态失败: {save_error:#}");
            }
            let suffix = if new_sub4 >= MAX_RETRY {
                ", 已达最大重试次数, 需重置后再试"
            } else {
                ""
            };
            Err(error.context(format!(
                "漫画章节「{}」下载失败(第 {} 次失败{})",
                video_model.name, new_sub4, suffix
            )))
        }
    }
}

fn chapter_values(sub4: u32) -> [u32; 5] {
    [STATUS_OK, STATUS_OK, STATUS_OK, STATUS_OK, sub4]
}

async fn set_video_status(video_id: i32, status: i64, connection: &DatabaseConnection) -> Result<()> {
    video::ActiveModel {
        id: Unchanged(video_id),
        download_status: Set(status),
        ..Default::default()
    }
    .update(connection)
    .await
    .context("更新漫画章节状态失败")?;
    Ok(())
}

/// 删除指定章节的暂存目录 `<系列目录>/.pages/<ep_id>`, 并顺手移除变空的 `.pages` 根目录
pub async fn cleanup_staging_dir(series_dir: &Path, ep_id: &str) {
    if ep_id.is_empty() {
        return;
    }
    let staging_root = series_dir.join(STAGING_ROOT_NAME);
    let staging_dir = staging_root.join(filenamify(ep_id));
    if let Err(error) = tokio::fs::remove_dir_all(&staging_dir).await
        && error.kind() != std::io::ErrorKind::NotFound
    {
        debug!("清理漫画暂存目录失败: {} - {}", staging_dir.display(), error);
    }
    let _ = tokio::fs::remove_dir(&staging_root).await;
}

/// 删除共享 CBZ 路径的结果, 供调用方决定是否需要提示.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RemovalOutcome {
    Removed,
    Missing,
    SkippedShared,
}

/// 路径引用比较键: 非 Windows 原样返回; Windows 下统一分隔符并忽略大小写.
fn path_reference_key(path: &str, windows: bool) -> String {
    if !windows {
        return path.to_string();
    }
    path.replace('/', "\\").to_lowercase()
}

/// 统计除 `exclude_video_id` 外仍引用 `path` 的 video 行数.
/// 非 Windows 使用精确匹配查询; Windows 大小写不敏感文件系统下规范化路径后逐个比较.
async fn count_path_references(
    path: &str,
    exclude_video_id: Option<i32>,
    connection: &DatabaseConnection,
) -> Result<u64, sea_orm::DbErr> {
    if !cfg!(windows) {
        let mut query = video::Entity::find().filter(video::Column::Path.eq(path));
        if let Some(exclude_video_id) = exclude_video_id {
            query = query.filter(video::Column::Id.ne(exclude_video_id));
        }
        return query.count(connection).await;
    }
    let target_key = path_reference_key(path, true);
    let mut query = video::Entity::find();
    if let Some(exclude_video_id) = exclude_video_id {
        query = query.filter(video::Column::Id.ne(exclude_video_id));
    }
    let paths: Vec<String> = query
        .select_only()
        .column(video::Column::Path)
        .into_tuple::<String>()
        .all(connection)
        .await?;
    Ok(paths
        .iter()
        .filter(|other| path_reference_key(other.as_str(), true) == target_key)
        .count() as u64)
}

/// 删除漫画本地 CBZ（或目录）：文件不存在（NotFound）视为成功；
/// 若数据库中仍有其它 video 行引用同一路径，则跳过物理删除（避免误删共享路径文件）。
/// `exclude_video_id` 传当前正在操作的章节 ID（若行已被删除可传 None）。
pub(crate) async fn remove_manga_cbz_if_exists(
    path: &str,
    exclude_video_id: Option<i32>,
    connection: &DatabaseConnection,
) -> anyhow::Result<RemovalOutcome> {
    let path = path.trim();
    if path.is_empty() {
        return Ok(RemovalOutcome::Missing);
    }
    let ref_count = count_path_references(path, exclude_video_id, connection).await?;
    if ref_count > 0 {
        tracing::debug!("路径「{path}」仍被其它 {ref_count} 条视频记录引用, 跳过删除");
        return Ok(RemovalOutcome::SkippedShared);
    }
    let meta = match tokio::fs::metadata(path).await {
        Ok(meta) => meta,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(RemovalOutcome::Missing),
        Err(error) => return Err(anyhow::Error::new(error).context(format!("删除本地路径「{path}」失败"))),
    };
    let result = if meta.is_dir() {
        tokio::fs::remove_dir_all(path).await
    } else {
        tokio::fs::remove_file(path).await
    };
    match result {
        Ok(()) => Ok(RemovalOutcome::Removed),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(RemovalOutcome::Missing),
        Err(error) => Err(anyhow::Error::new(error).context(format!("删除本地路径「{path}」失败"))),
    }
}

type StagingManifest = BTreeMap<String, String>;

/// 图片 URL 去掉 query(时效 token)后的指纹, 用于判断暂存页是否对应当前页清单.
fn url_fingerprint(url: &str) -> &str {
    url.split_once('?').map(|(head, _)| head).unwrap_or(url)
}

/// 暂存页复用判定: 分页已完成、本地文件有效且 manifest 指纹与当前 URL 一致.
fn can_reuse_staged_page(
    page_done: bool,
    valid_file: bool,
    manifest_fingerprint: Option<&str>,
    current_url: &str,
) -> bool {
    page_done && valid_file && manifest_fingerprint == Some(url_fingerprint(current_url))
}

async fn read_staging_manifest(staging_dir: &Path) -> StagingManifest {
    let path = staging_dir.join(STAGING_MANIFEST_NAME);
    match tokio::fs::read(&path).await {
        Ok(bytes) => match serde_json::from_slice::<StagingManifest>(&bytes) {
            Ok(manifest) => manifest,
            Err(error) => {
                debug!("解析漫画暂存 manifest 失败, 按空处理: {} - {error}", path.display());
                StagingManifest::new()
            }
        },
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => StagingManifest::new(),
        Err(error) => {
            debug!("读取漫画暂存 manifest 失败, 按空处理: {} - {error}", path.display());
            StagingManifest::new()
        }
    }
}

async fn write_staging_manifest(staging_dir: &Path, manifest: &StagingManifest) {
    let path = staging_dir.join(STAGING_MANIFEST_NAME);
    let temp = staging_dir.join(format!(".manifest.{}.tmp", uuid::Uuid::new_v4()));
    let result = async {
        let bytes = serde_json::to_vec(manifest)?;
        tokio::fs::write(&temp, &bytes).await?;
        replace_file(&temp, &path).await?;
        Ok::<(), anyhow::Error>(())
    }
    .await;
    if let Err(error) = result {
        let _ = tokio::fs::remove_file(&temp).await;
        warn!("写入漫画暂存 manifest 失败(不影响下载): {} - {error:#}", path.display());
    }
}

/// 把已下载分页的当前 URL 指纹合并进内存 manifest; 返回是否有变化.
fn merge_manifest_fingerprints(
    manifest: &mut StagingManifest,
    fetched: &[MangaPage],
    downloaded: &HashMap<i32, PathBuf>,
) -> bool {
    let mut changed = false;
    for &pid in downloaded.keys() {
        let Some(page_info) = (pid >= 1).then(|| fetched.get((pid - 1) as usize)).flatten() else {
            continue;
        };
        let key = pid.to_string();
        let fingerprint = url_fingerprint(&page_info.url);
        if manifest.get(&key).map(String::as_str) != Some(fingerprint) {
            manifest.insert(key, fingerprint.to_string());
            changed = true;
        }
    }
    changed
}

async fn update_staging_manifest(
    staging_dir: &Path,
    manifest: &mut StagingManifest,
    fetched: &[MangaPage],
    downloaded: &HashMap<i32, PathBuf>,
) {
    if merge_manifest_fingerprints(manifest, fetched, downloaded) {
        write_staging_manifest(staging_dir, manifest).await;
    }
}

fn manifest_flush_due(pending_pages: usize) -> bool {
    pending_pages >= MANIFEST_FLUSH_THRESHOLD
}

enum DownloadJob {
    Plain { pid: i32, url: String },
    EncryptedBatch { key: Arc<str>, items: Vec<(i32, String)> },
}

async fn download_manga_chapter_inner(
    mut video_model: video::Model,
    pages: Vec<page::Model>,
    cx: DownloadContext<'_>,
) -> Result<video::Model> {
    let VideoSourceEnum::Manga(manga_source) = cx.video_source else {
        bail!("download_manga_chapter 只接受漫画源");
    };
    let ep_id = video_model.bvid.clone();
    if ep_id.trim().is_empty() {
        bail!("漫画章节「{}」缺少 ep_id", video_model.name);
    }

    let source_name = manga_source.name.clone();
    let series_name = truncate_utf8(&filenamify(&source_name), 100);
    let series_dir = PathBuf::from(&manga_source.path);
    tokio::fs::create_dir_all(&series_dir)
        .await
        .with_context(|| format!("创建漫画目录失败: {}", series_dir.display()))?;
    let staging_dir = series_dir.join(STAGING_ROOT_NAME).join(filenamify(&ep_id));

    let chapter_title = chapter_display_title(&video_model, &[&source_name, &series_name]);
    let is_special = video_model.episode_number.is_none();
    let marker_previous = if is_special {
        read_previous_cbz_marker(&staging_dir).await
    } else {
        None
    };
    let previous_cbz_path = resolve_previous_cbz_path(marker_previous, &video_model.path);
    let label = if is_special {
        allocate_special_label(
            manga_source.id,
            video_model.id,
            &series_dir,
            &series_name,
            &chapter_title,
            &video_model.path,
            cx.connection,
        )
        .await?
    } else {
        format!("{:04}", video_model.episode_number.unwrap_or_default())
    };
    let cbz_path = cbz_path_for(&series_dir, is_special, &series_name, &label, &chapter_title);
    let cbz_string = cbz_path.to_string_lossy().to_string();
    if is_special {
        video_model.path = cbz_string.clone();
        // 预写新路径后旧 CBZ 尚未清理: 把 previous 落到暂存目录, 保证首次失败重试仍能找到旧文件
        if should_persist_previous_cbz(&previous_cbz_path, &cbz_path) {
            write_previous_cbz_marker(&staging_dir, previous_cbz_path.trim()).await;
        }
    }

    let manga_context = MangaContext::new(cx.bili_client, &cx.config.credential);
    let (fetched, page_key) = fetch_chapter_pages(&ep_id, &manga_context)
        .await
        .with_context(|| format!("获取漫画章节 {ep_id} 的页面清单失败"))?;
    let page_total = fetched.len();

    ensure_series_assets(&series_dir, &video_model, cx).await?;
    let page_models = reconcile_pages(&video_model, pages, page_total, cx.connection).await?;

    // 更新 single_page, 并把纯 0 的 download_status 规范化为 [7,7,7,7,0] (下标 4 仍为 0, 不影响外层失败计数)
    let single_page = page_total <= 1;
    let normalized_status = (video_model.download_status == 0).then(|| i64::from(VideoStatus::from(chapter_values(0))));
    if video_model.single_page != Some(single_page) || normalized_status.is_some() {
        let status = normalized_status.unwrap_or(video_model.download_status);
        video::ActiveModel {
            id: Unchanged(video_model.id),
            single_page: Set(Some(single_page)),
            download_status: Set(status),
            ..Default::default()
        }
        .update(cx.connection)
        .await
        .context("更新漫画章节分页状态失败")?;
        video_model.single_page = Some(single_page);
        video_model.download_status = status;
    }

    let progress = PageProgress {
        video_id: video_model.id,
        page_models: &page_models,
        fetched: &fetched,
    };
    tokio::fs::create_dir_all(&staging_dir)
        .await
        .with_context(|| format!("创建漫画暂存目录失败: {}", staging_dir.display()))?;
    cleanup_stale_dec_files(&staging_dir).await;

    let concurrency = cx.config.concurrent_limit.page.max(1);
    let media_client = cx.bili_client.media_client().clone();
    let staged_pages = scan_staged_pages(&staging_dir).await;
    let mut staging_manifest = read_staging_manifest(&staging_dir).await;
    let page_map: HashMap<i32, &page::Model> = page_models.iter().map(|m| (m.pid, m)).collect();
    let mut downloaded: HashMap<i32, PathBuf> = HashMap::new();
    let mut pending: Vec<(i32, &MangaPage)> = Vec::new();
    for (index, page_info) in fetched.iter().enumerate() {
        let pid = index as i32 + 1;
        let model = page_map.get(&pid).copied();
        let page_done = model
            .map(|m| <[u32; 5]>::from(PageStatus::from(m.download_status))[CHAPTER_SUBTASK_OFFSET] == STATUS_OK)
            .unwrap_or(false);
        // DB 状态为完成且缓存文件仍有效时直接复用, 否则重下该页
        let cached_file = if page_done {
            let db_image = model
                .and_then(|m| m.image.as_deref())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(PathBuf::from)
                .filter(|p| p.is_absolute());
            match db_image {
                Some(p) if is_valid_image_file(&p).await => Some(p),
                _ => staged_pages.get(&pid).cloned(),
            }
        } else {
            None
        };
        // 额外要求 manifest 中该页指纹与当前 URL(去 query)一致, 避免同章上游换图时复用旧页
        let manifest_fp = staging_manifest.get(&pid.to_string()).map(String::as_str);
        let cached = if can_reuse_staged_page(page_done, cached_file.is_some(), manifest_fp, &page_info.url) {
            cached_file
        } else {
            None
        };
        match cached {
            Some(path) => {
                downloaded.insert(pid, path);
            }
            None => pending.push((pid, page_info)),
        }
    }
    if !downloaded.is_empty() {
        persist_page_progress(&progress, &downloaded, &cbz_path, cx.connection, false).await?;
        update_staging_manifest(&staging_dir, &mut staging_manifest, &fetched, &downloaded).await;
    }

    let page_key: Option<Arc<str>> = page_key.map(Arc::from);
    let jobs = build_download_jobs(&pending, page_key.as_deref())?;
    let download_semaphore = Arc::new(Semaphore::new(concurrency));
    let (staging_ref, ctx_ref, client_ref, sem_ref) =
        (&staging_dir, &manga_context, &media_client, &download_semaphore);
    let mut stream = futures::stream::iter(jobs.into_iter().map(move |job| {
        let semaphore = Arc::clone(sem_ref);
        async move { run_download_job(job, staging_ref, concurrency, client_ref, ctx_ref, semaphore).await }
    }))
    .buffer_unordered(concurrency);

    let mut failures: Vec<String> = Vec::new();
    let mut manifest_pending: usize = 0;
    while let Some(results) = stream.next().await {
        let mut changed = false;
        let mut dirty_pids: HashSet<i32> = HashSet::new();
        let mut risk_error: Option<anyhow::Error> = None;
        for (pid, result) in results {
            match result {
                Ok(path) => {
                    downloaded.insert(pid, path);
                    changed = true;
                    dirty_pids.insert(pid);
                    manifest_pending += 1;
                }
                Err(error) if is_risk_control_error(&error) => {
                    if risk_error.is_none() {
                        risk_error = Some(error);
                    }
                }
                Err(error) => failures.push(format!("第{pid}页: {error:#}")),
            }
        }
        if let Err(error) = persist_batch_progress_and_prioritize_risk(
            &progress,
            &downloaded,
            &mut dirty_pids,
            &cbz_path,
            cx.connection,
            risk_error,
        )
        .await
        {
            // 失败返回前刷新当前已完成页的指纹, 保证断点续传
            update_staging_manifest(&staging_dir, &mut staging_manifest, &fetched, &downloaded).await;
            return Err(error);
        }
        if changed && manifest_flush_due(manifest_pending) {
            update_staging_manifest(&staging_dir, &mut staging_manifest, &fetched, &downloaded).await;
            manifest_pending = 0;
        }
    }

    if !failures.is_empty() {
        update_staging_manifest(&staging_dir, &mut staging_manifest, &fetched, &downloaded).await;
        return Err(anyhow!(
            "漫画「{source_name}」{label}有 {} 页下载失败: {}",
            failures.len(),
            failures.join("; ")
        ));
    }
    if downloaded.len() != page_total {
        update_staging_manifest(&staging_dir, &mut staging_manifest, &fetched, &downloaded).await;
        bail!(
            "漫画「{source_name}」{label}下载页数不完整({}/{}), 暂不打包",
            downloaded.len(),
            page_total
        );
    }

    // 最终打包前写一次完整 manifest; 若阈值已刷过则 merge 无变化不会重复写盘
    update_staging_manifest(&staging_dir, &mut staging_manifest, &fetched, &downloaded).await;

    let is_webtoon = fetched
        .first()
        .and_then(|p| is_webtoon_page(p.width, p.height))
        .unwrap_or(false);
    let comic_info = build_comic_info(
        &video_model,
        &source_name,
        &series_name,
        &label,
        &chapter_title,
        &ComicInfoFlags {
            page_total,
            is_special,
            is_webtoon,
            comic_id: manga_source.comic_id.to_string(),
        },
    );
    let comic_info_path = staging_dir.join("ComicInfo.xml");
    tokio::fs::write(&comic_info_path, comic_info.as_bytes())
        .await
        .context("写入 ComicInfo.xml 失败")?;

    let mut entries: Vec<(String, PathBuf)> = Vec::with_capacity(page_total + 1);
    for (index, path) in (1..=page_total).map(|pid| (pid as i32, &downloaded[&(pid as i32)])) {
        let ext = path.extension().and_then(|ext| ext.to_str()).unwrap_or("jpg");
        entries.push((format!("{index:04}.{ext}"), path.clone()));
    }
    entries.push(("ComicInfo.xml".to_string(), comic_info_path));

    let zip_target = cbz_path.clone();
    tokio::task::spawn_blocking(move || write_cbz(&zip_target, &entries))
        .await
        .context("漫画打包任务失败")??;
    persist_page_progress(&progress, &downloaded, &cbz_path, cx.connection, true).await?;

    cleanup_staging_dir(&series_dir, &ep_id).await;
    cleanup_previous_chapter(
        &previous_cbz_path,
        &series_dir,
        &cbz_path,
        video_model.id,
        cx.connection,
    )
    .await;
    if is_special {
        remove_previous_cbz_marker(&staging_dir).await;
    }

    video_model.path = cbz_string;
    video_model.download_status = i64::from(VideoStatus::from([STATUS_OK; 5]));
    video_model.single_page = Some(single_page);
    info!(
        "漫画「{source_name}」{label}已打包: {} ({page_total} 页)",
        cbz_path.display()
    );
    Ok(video_model)
}

fn cbz_path_for(series_dir: &Path, is_special: bool, series_name: &str, label: &str, chapter_title: &str) -> PathBuf {
    let raw = if is_special {
        format!("{series_name} {label} {chapter_title}")
    } else {
        format!("{series_name} - {label} {chapter_title}")
    };
    let stem = truncate_utf8(&filenamify(raw), 200);
    let stem = stem.trim_end_matches([' ', '.']);
    let name = if stem.is_empty() {
        format!("{label}.cbz")
    } else {
        format!("{stem}.cbz")
    };
    if is_special {
        series_dir.join(SPECIALS_DIR_NAME).join(name)
    } else {
        series_dir.join(name)
    }
}

/// 从 CBZ 文件路径推导所属作品目录: 仅当扩展名为 cbz(大小写不敏感)且路径非空时返回;
/// 位于 `Specials` 子目录时返回其上一级作品目录, 普通视频路径/非 cbz 路径返回 None.
pub(crate) fn series_dir_from_cbz_path(path: &str) -> Option<PathBuf> {
    let path = path.trim();
    if path.is_empty() {
        return None;
    }
    let path = Path::new(path);
    let extension = path.extension().and_then(|ext| ext.to_str())?;
    if !extension.eq_ignore_ascii_case("cbz") {
        return None;
    }
    let parent = path.parent()?;
    if parent.file_name().and_then(|name| name.to_str()) == Some(SPECIALS_DIR_NAME) {
        return parent.parent().map(Path::to_path_buf);
    }
    Some(parent.to_path_buf())
}

/// 为特典选择标签并立即把对应 `cbz_path` 写入 `video.path`.
///
/// 优先复用当前行 `existing_path` 文件名里的 SP 标签; 否则在全局分配锁内取 DB 与磁盘最大 SP 号加一,
/// 并在释放锁前把新 `cbz_path` 落库. 返回标签字符串 (`SP01` 形式).
async fn allocate_special_label(
    manga_id: i32,
    current_video_id: i32,
    series_dir: &Path,
    series_name: &str,
    chapter_title: &str,
    existing_path: &str,
    connection: &DatabaseConnection,
) -> Result<String> {
    let lock = SPECIAL_ALLOC_LOCK.get_or_init(|| AsyncMutex::new(()));
    let _guard = lock.lock().await;
    let label = match existing_special_label(existing_path, series_name, Some(chapter_title)) {
        Some(label) => label,
        None => next_special_label(manga_id, current_video_id, series_dir, connection).await?,
    };
    let cbz_path = cbz_path_for(series_dir, true, series_name, &label, chapter_title);
    video::ActiveModel {
        id: Unchanged(current_video_id),
        path: Set(cbz_path.to_string_lossy().to_string()),
        ..Default::default()
    }
    .update(connection)
    .await
    .context("写入特典预分配路径失败")?;
    Ok(label)
}

async fn next_special_label(
    manga_id: i32,
    current_video_id: i32,
    series_dir: &Path,
    connection: &DatabaseConnection,
) -> Result<String> {
    let other_paths: Vec<String> = video::Entity::find()
        .filter(video::Column::MangaId.eq(manga_id))
        .filter(video::Column::EpisodeNumber.is_null())
        .filter(video::Column::Id.ne(current_video_id))
        .filter(video::Column::Path.ne(""))
        .select_only()
        .column(video::Column::Path)
        .into_tuple::<String>()
        .all(connection)
        .await
        .context("查询同源特典路径失败")?;
    let mut max_index = 0u32;
    for path in &other_paths {
        max_index = max_index.max(max_special_number_in_stem(path).unwrap_or(0));
    }
    let specials_dir = series_dir.join(SPECIALS_DIR_NAME);
    if let Ok(mut entries) = tokio::fs::read_dir(&specials_dir).await {
        while let Ok(Some(entry)) = entries.next_entry().await {
            let path = entry.path();
            let is_cbz = path
                .extension()
                .and_then(|ext| ext.to_str())
                .is_some_and(|ext| ext.eq_ignore_ascii_case("cbz"));
            if is_cbz {
                max_index = max_index.max(max_special_number_in_stem(&path.to_string_lossy()).unwrap_or(0));
            }
        }
    }
    Ok(format!("SP{:02}", max_index.saturating_add(1)))
}

/// 解析开头的连续 ASCII 数字, 返回 (数值, 数字字节长度)
fn parse_sp_digits(text: &str) -> Option<(u32, usize)> {
    let digits_len = text.bytes().take_while(|b| b.is_ascii_digit()).count();
    if digits_len == 0 {
        return None;
    }
    text[..digits_len].parse().ok().map(|n| (n, digits_len))
}

/// 从文本末尾的独立 token 解析 SP 标签 (要求 SP<digits> 完整占据末尾 token)
fn trailing_special_label(text: &str) -> Option<String> {
    let token = text.split_whitespace().next_back()?;
    let digits = token.strip_prefix("SP")?;
    let (number, len) = parse_sp_digits(digits)?;
    (len == digits.len()).then(|| format!("SP{number:02}"))
}

/// 剥离末尾标题并要求标题前是空白/token 边界, 避免把 `SP12` 从 token 中间截断成 `SP1`
fn strip_title_suffix_with_boundary<'a>(stem: &'a str, title: &str) -> Option<&'a str> {
    let head = stem.strip_suffix(title)?;
    (head.is_empty() || head.ends_with(char::is_whitespace)).then_some(head)
}

/// 从已分配的文件名中解析当前特典的 SP 标签 (用于重下时沿用原编号)
fn existing_special_label(path: &str, series_name: &str, chapter_title: Option<&str>) -> Option<String> {
    if path.trim().is_empty() {
        return None;
    }
    let stem = Path::new(path).file_stem()?.to_str()?;
    if !series_name.is_empty()
        && let Some(rest) = stem.strip_prefix(&format!("{series_name} SP"))
        && let Some((number, len)) = parse_sp_digits(rest)
        && (rest.len() == len || rest[len..].starts_with(char::is_whitespace))
    {
        return Some(format!("SP{number:02}"));
    }
    // 优先按当前标题剥离后缀, 再从 head 末尾解析 SP 标签:
    // 避免标题自身以 SP<digits> 结尾时把标题里的编号误当成标签
    if let Some(title) = chapter_title.map(str::trim).filter(|t| !t.is_empty()) {
        let safe_title = filenamify(title);
        let candidates = [
            Some(title),
            (safe_title != title && !safe_title.is_empty()).then_some(safe_title.as_str()),
        ];
        for candidate in candidates.into_iter().flatten() {
            let Some(head) = strip_title_suffix_with_boundary(stem, candidate) else {
                continue;
            };
            if let Some(label) = trailing_special_label(head) {
                return Some(label);
            }
        }
    }
    // 无标题或标题不匹配(如作品改名且标题已变化): 回退解析完整 stem 的末尾 token
    trailing_special_label(stem)
}

/// 宽松提取文件名 stem 里所有 ` SP<digits>` 中的最大数字 (偏大只会多分配新号, 不会撞号)
fn max_special_number_in_stem(path: &str) -> Option<u32> {
    let stem = Path::new(path).file_stem()?.to_str()?;
    let mut max_number = 0u32;
    let mut search = stem;
    while let Some(pos) = search.find(" SP") {
        let rest = &search[pos + 3..];
        if let Some((number, _)) = parse_sp_digits(rest) {
            max_number = max_number.max(number);
        }
        search = rest;
    }
    if max_number == 0 { None } else { Some(max_number) }
}

/// 话标题: 剥掉 `video.name` 开头的作品名前缀 (后随空白才剥离) 和匹配的 `{number:04} ` 话号前缀, 空则回退
fn chapter_display_title(video_model: &video::Model, source_prefixes: &[&str]) -> String {
    let mut current = video_model.name.trim();
    for prefix in source_prefixes {
        let prefix = prefix.trim();
        if !prefix.is_empty()
            && let Some(rest) = current.strip_prefix(prefix)
        {
            if rest.is_empty() {
                current = "";
                break;
            }
            if rest.starts_with(char::is_whitespace) {
                let rest = rest.trim_start();
                current = if rest.is_empty() { "" } else { rest };
                break;
            }
        }
    }
    if let Some(number) = video_model.episode_number
        && let Some(rest) = current.strip_prefix(&format!("{number:04} "))
    {
        current = rest.trim_start();
    }
    if !current.is_empty() {
        return current.to_string();
    }
    match video_model.episode_number {
        Some(number) => format!("第{number}话"),
        None => "特典".to_string(),
    }
}

fn truncate_utf8(value: &str, max_bytes: usize) -> String {
    if value.len() <= max_bytes {
        return value.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !value.is_char_boundary(end) {
        end -= 1;
    }
    value[..end].trim_end().to_string()
}

fn is_webtoon_page(width: Option<u32>, height: Option<u32>) -> Option<bool> {
    let (width, height) = (width?, height?);
    if width == 0 || height == 0 {
        return None;
    }
    Some(u64::from(height) > u64::from(width) * 2)
}

/// 按真实页数对齐 `page` 行: 保留已有 pid 的状态与字段, 插入缺失 pid, 删除多余或重复 pid 的行
async fn reconcile_pages(
    video_model: &video::Model,
    pages: Vec<page::Model>,
    page_total: usize,
    connection: &DatabaseConnection,
) -> Result<Vec<page::Model>> {
    let mut by_pid: HashMap<i32, page::Model> = HashMap::with_capacity(pages.len());
    for model in pages {
        if model.pid >= 1 && (model.pid as usize) <= page_total {
            by_pid.entry(model.pid).or_insert(model);
        }
    }
    let mut result = Vec::with_capacity(page_total);
    for pid in 1..=page_total as i32 {
        if let Some(model) = by_pid.remove(&pid) {
            result.push(model);
            continue;
        }
        let inserted = page::ActiveModel {
            video_id: Set(video_model.id),
            cid: Set(pid as i64),
            pid: Set(pid),
            name: Set(format!("第{pid}页")),
            duration: Set(0),
            download_status: Set(0),
            ..Default::default()
        }
        .insert(connection)
        .await
        .with_context(|| format!("插入漫画分页失败: pid={pid}"))?;
        result.push(inserted);
    }
    let keep_ids: Vec<i32> = result.iter().map(|m| m.id).collect();
    page::Entity::delete_many()
        .filter(page::Column::VideoId.eq(video_model.id))
        .filter(page::Column::Id.is_not_in(keep_ids))
        .exec(connection)
        .await
        .context("删除多余漫画分页行失败")?;
    Ok(result)
}

async fn scan_staged_pages(staging_dir: &Path) -> HashMap<i32, PathBuf> {
    let mut result: HashMap<i32, PathBuf> = HashMap::new();
    let mut mtimes: HashMap<i32, std::time::SystemTime> = HashMap::new();
    let Ok(mut entries) = tokio::fs::read_dir(staging_dir).await else {
        return result;
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        if !entry.file_type().await.map(|t| t.is_file()).unwrap_or(false) {
            continue;
        }
        let path = entry.path();
        let Some((stem, ext)) = path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.rsplit_once('.'))
        else {
            continue;
        };
        if !matches!(
            ext.to_ascii_lowercase().as_str(),
            "jpg" | "jpeg" | "png" | "webp" | "avif"
        ) {
            continue;
        }
        let Ok(pid) = stem.parse::<i32>() else {
            continue;
        };
        if pid <= 0 || !is_valid_image_file(&path).await {
            continue;
        }
        let mtime = tokio::fs::metadata(&path)
            .await
            .ok()
            .and_then(|m| m.modified().ok())
            .unwrap_or(std::time::UNIX_EPOCH);
        if mtimes.get(&pid).is_none_or(|prev| mtime >= *prev) {
            mtimes.insert(pid, mtime);
            result.insert(pid, path);
        }
    }
    result
}

async fn is_valid_image_file(path: &Path) -> bool {
    let Ok(meta) = tokio::fs::metadata(path).await else {
        return false;
    };
    meta.is_file() && meta.len() > 0 && sniff_file_format(path).await.is_some()
}

fn build_download_jobs(pending: &[(i32, &MangaPage)], page_key: Option<&str>) -> Result<Vec<DownloadJob>> {
    let mut jobs: Vec<DownloadJob> = Vec::new();
    for &(pid, page_info) in pending {
        if page_info.encrypted {
            let key = page_key
                .filter(|key| !key.is_empty())
                .ok_or_else(|| anyhow!("第{pid}页为加密页但缺少解密密钥"))?;
            let item = (pid, page_info.url.clone());
            match jobs.last_mut() {
                Some(DownloadJob::EncryptedBatch { items, .. }) if items.len() < ENCRYPTED_BATCH_SIZE => {
                    items.push(item)
                }
                _ => jobs.push(DownloadJob::EncryptedBatch {
                    key: Arc::from(key),
                    items: vec![item],
                }),
            }
        } else {
            jobs.push(DownloadJob::Plain {
                pid,
                url: page_info.url.clone(),
            });
        }
    }
    Ok(jobs)
}

async fn cleanup_stale_dec_files(staging_dir: &Path) {
    let Ok(mut entries) = tokio::fs::read_dir(staging_dir).await else {
        return;
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        let path = entry.path();
        let is_dec = path
            .extension()
            .and_then(|ext| ext.to_str())
            .is_some_and(|ext| ext.eq_ignore_ascii_case("dec"));
        if !is_dec {
            continue;
        }
        if let Err(error) = tokio::fs::remove_file(&path).await
            && error.kind() != std::io::ErrorKind::NotFound
        {
            debug!("清理漫画暂存解密临时文件失败: {} - {error}", path.display());
        }
    }
}

/// 单个下载任务需要占用的并发预算: plain 1 个, 加密批次为页数与总预算的较小值
fn job_permit_count(job: &DownloadJob, concurrency: usize) -> usize {
    match job {
        DownloadJob::Plain { .. } => 1,
        DownloadJob::EncryptedBatch { items, .. } => items.len().min(concurrency.max(1)),
    }
}

fn encrypted_page_temp_path(staging_dir: &Path, pid: i32) -> PathBuf {
    staging_dir.join(format!(".{pid:04}.{}.dec", uuid::Uuid::new_v4()))
}

async fn run_download_job(
    job: DownloadJob,
    staging_dir: &Path,
    concurrency: usize,
    media_client: &reqwest::Client,
    manga_context: &MangaContext<'_>,
    semaphore: Arc<Semaphore>,
) -> Vec<(i32, Result<PathBuf>)> {
    let permits = job_permit_count(&job, concurrency);
    let Ok(permit_count) = u32::try_from(permits) else {
        let message = "并发许可数量超出上限";
        return match &job {
            DownloadJob::Plain { pid, .. } => vec![(*pid, Err(anyhow!("第{pid}页{message}")))],
            DownloadJob::EncryptedBatch { items, .. } => items
                .iter()
                .map(|(pid, _)| (*pid, Err(anyhow!("第{pid}页{message}"))))
                .collect(),
        };
    };
    let _permit = match semaphore.acquire_many_owned(permit_count).await {
        Ok(permit) => permit,
        Err(error) => {
            return match &job {
                DownloadJob::Plain { pid, .. } => vec![(*pid, Err(anyhow!("获取下载并发许可失败: {error}")))],
                DownloadJob::EncryptedBatch { items, .. } => items
                    .iter()
                    .map(|(pid, _)| (*pid, Err(anyhow!("获取下载并发许可失败: {error}"))))
                    .collect(),
            };
        }
    };
    match job {
        DownloadJob::Plain { pid, url } => vec![(pid, download_plain_page(media_client, staging_dir, pid, &url).await)],
        DownloadJob::EncryptedBatch { key, items } => {
            let requests: Vec<EncryptedPageRequest> = items
                .iter()
                .map(|(pid, url)| EncryptedPageRequest {
                    url: url.clone(),
                    key: key.to_string(),
                    out: encrypted_page_temp_path(staging_dir, *pid),
                })
                .collect();
            // 传给 sidecar 的并发上限不超过实际持有的 permit 数
            match fetch_page_images(&requests, permits, manga_context).await {
                Ok(per_page_results) => {
                    let mut out = Vec::with_capacity(requests.len());
                    for ((pid, _), (request, page_result)) in items.iter().zip(requests.iter().zip(per_page_results)) {
                        let page_result = match page_result {
                            Ok(format) => finalize_decrypted_page(staging_dir, *pid, &request.out, &format).await,
                            Err(error) => {
                                let _ = tokio::fs::remove_file(&request.out).await;
                                Err(error).context(format!("下载并解密第{pid}页失败"))
                            }
                        };
                        out.push((*pid, page_result));
                    }
                    out
                }
                Err(batch_err) => salvage_encrypted_batch_failure(&items, &requests, staging_dir, &batch_err).await,
            }
        }
    }
}

/// 加密批次整体失败时只抢救本次请求各自唯一临时路径已写出的合法图片, 不复用遗留 `.dec`
async fn salvage_encrypted_batch_failure(
    items: &[(i32, String)],
    requests: &[EncryptedPageRequest],
    staging_dir: &Path,
    batch_err: &anyhow::Error,
) -> Vec<(i32, Result<PathBuf>)> {
    let risk_control = is_risk_control_error(batch_err);
    let batch_message = format!("{batch_err:#}");
    let mut out = Vec::with_capacity(requests.len());
    for ((pid, _), request) in items.iter().zip(requests.iter()) {
        if is_valid_image_file(&request.out).await
            && let Ok(path) = finalize_decrypted_page(staging_dir, *pid, &request.out, "salvage").await
        {
            out.push((*pid, Ok(path)));
            continue;
        }
        let _ = tokio::fs::remove_file(&request.out).await;
        let error = if risk_control {
            anyhow!(BiliError::RiskControlOccurred(batch_message.clone()))
        } else {
            anyhow!("第{pid}页解密失败: {batch_message}")
        };
        out.push((*pid, Err(error)));
    }
    out
}

async fn download_plain_page(client: &reqwest::Client, staging_dir: &Path, pid: i32, url: &str) -> Result<PathBuf> {
    let bytes = fetch_image_bytes(client, url)
        .await
        .with_context(|| format!("下载第{pid}页失败"))?;
    let ext = sniff_image_ext(&bytes).ok_or_else(|| {
        anyhow!(
            "第{pid}页响应不是有效图片({} 字节, 首 4 字节 {}): {}",
            bytes.len(),
            bytes
                .iter()
                .take(4)
                .map(|b| format!("{b:02X}"))
                .collect::<Vec<_>>()
                .join(" "),
            short_url(url)
        )
    })?;
    let target = staging_dir.join(format!("{pid:04}.{ext}"));
    let temp = staging_dir.join(format!(".{pid:04}.{ext}.{}.tmp", uuid::Uuid::new_v4()));
    if let Err(error) = tokio::fs::write(&temp, &bytes).await {
        let _ = tokio::fs::remove_file(&temp).await;
        return Err(error).with_context(|| format!("写入分页失败: {}", temp.display()));
    }
    if let Err(error) = replace_file(&temp, &target).await {
        let _ = tokio::fs::remove_file(&temp).await;
        return Err(error).with_context(|| format!("重命名分页失败: {}", target.display()));
    }
    remove_sibling_page_files(staging_dir, pid, &target).await;
    Ok(target)
}

async fn finalize_decrypted_page(staging_dir: &Path, pid: i32, dec_path: &Path, format: &str) -> Result<PathBuf> {
    let Some(actual_ext) = sniff_file_format(dec_path).await else {
        let _ = tokio::fs::remove_file(dec_path).await;
        bail!(
            "第{pid}页解密输出不是有效图片(声明格式 {format}): {}",
            dec_path.display()
        );
    };
    let target = staging_dir.join(format!("{pid:04}.{actual_ext}"));
    if let Err(error) = replace_file(dec_path, &target).await {
        let _ = tokio::fs::remove_file(dec_path).await;
        return Err(error).with_context(|| format!("重命名解密分页失败: {}", target.display()));
    }
    remove_sibling_page_files(staging_dir, pid, &target).await;
    Ok(target)
}

fn replace_backup_path(to: &Path) -> PathBuf {
    to.with_file_name(format!(
        ".{}.{}.old",
        to.file_name().and_then(|n| n.to_str()).unwrap_or("file"),
        uuid::Uuid::new_v4()
    ))
}

/// 异步替换文件: 直接 rename; 目标已存在导致失败时移走旧目标再替换, 失败恢复备份并清理
async fn replace_file(from: &Path, to: &Path) -> std::io::Result<()> {
    match tokio::fs::rename(from, to).await {
        Ok(()) => Ok(()),
        Err(first_err) => {
            let backup = replace_backup_path(to);
            match tokio::fs::rename(to, &backup).await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Err(first_err),
                Err(error) => return Err(error),
            }
            match tokio::fs::rename(from, to).await {
                Ok(()) => {
                    let _ = tokio::fs::remove_file(&backup).await;
                    Ok(())
                }
                Err(err) => {
                    let _ = tokio::fs::rename(&backup, to).await;
                    Err(err)
                }
            }
        }
    }
}

/// 同步替换文件版本, 供 `spawn_blocking` 中的 CBZ 打包使用
fn replace_file_sync(from: &Path, to: &Path) -> std::io::Result<()> {
    match std::fs::rename(from, to) {
        Ok(()) => Ok(()),
        Err(first_err) => {
            let backup = replace_backup_path(to);
            match std::fs::rename(to, &backup) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Err(first_err),
                Err(error) => return Err(error),
            }
            match std::fs::rename(from, to) {
                Ok(()) => {
                    let _ = std::fs::remove_file(&backup);
                    Ok(())
                }
                Err(err) => {
                    let _ = std::fs::rename(&backup, to);
                    Err(err)
                }
            }
        }
    }
}

async fn remove_sibling_page_files(staging_dir: &Path, pid: i32, keep: &Path) {
    for ext in ["jpg", "jpeg", "png", "webp", "avif"] {
        let sibling = staging_dir.join(format!("{pid:04}.{ext}"));
        if sibling != keep {
            let _ = tokio::fs::remove_file(&sibling).await;
        }
    }
}

async fn fetch_image_bytes(client: &reqwest::Client, url: &str) -> Result<Vec<u8>> {
    fetch_image_bytes_with_limits(client, url, MAX_IMAGE_BYTES, IMAGE_FETCH_TIMEOUT).await
}

async fn fetch_image_bytes_with_limits(
    client: &reqwest::Client,
    url: &str,
    max_bytes: usize,
    timeout: Duration,
) -> Result<Vec<u8>> {
    let short = short_url(url);
    let fetch = async {
        let response = client
            .get(url)
            .header(reqwest::header::REFERER, "https://manga.bilibili.com/")
            .send()
            .await
            .map_err(reqwest::Error::without_url)
            .with_context(|| format!("请求漫画图片失败: {short}"))?;
        let status = response.status();
        if !status.is_success() {
            if status.as_u16() == 412 {
                bail!(BiliError::RiskControlOccurred(format!(
                    "漫画图片 CDN 返回 HTTP 412 ({short})"
                )));
            }
            bail!("漫画图片 CDN 返回 {} ({short})", status.as_u16());
        }
        let declared = response.content_length();
        if let Some(len) = declared
            && len > max_bytes as u64
        {
            bail!("漫画图片响应过大({len} 字节, 上限 {max_bytes} 字节): {short}");
        }
        let capacity = declared
            .map(|len| (len as usize).min(max_bytes).min(8 * 1024 * 1024))
            .unwrap_or(0);
        let mut bytes: Vec<u8> = Vec::with_capacity(capacity);
        let mut stream = response.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk
                .map_err(reqwest::Error::without_url)
                .context("读取漫画图片响应失败")?;
            if bytes.len().saturating_add(chunk.len()) > max_bytes {
                bail!("漫画图片响应过大(超过上限 {max_bytes} 字节): {short}");
            }
            bytes.extend_from_slice(&chunk);
        }
        if bytes.is_empty() {
            bail!("漫画图片响应为空 ({short})");
        }
        Ok(bytes)
    };
    match tokio::time::timeout(timeout, fetch).await {
        Ok(result) => result,
        Err(_) => bail!(
            "下载漫画图片超时(超过 {} 秒): {}",
            timeout.as_secs_f64(),
            short_url(url)
        ),
    }
}

async fn ensure_series_assets(series_dir: &Path, video_model: &video::Model, cx: DownloadContext<'_>) -> Result<()> {
    let nomedia = series_dir.join(".nomedia");
    if !tokio::fs::try_exists(&nomedia).await.unwrap_or(false)
        && let Err(error) = tokio::fs::write(&nomedia, b"").await
    {
        debug!("写入 .nomedia 失败(不影响下载): {error}");
    }
    if cx.config.skip_option.no_poster || video_model.cover.trim().is_empty() {
        return Ok(());
    }
    ensure_series_cover(series_dir, video_model.cover.trim(), cx.bili_client.media_client()).await
}

async fn ensure_series_cover(series_dir: &Path, cover_url: &str, media_client: &reqwest::Client) -> Result<()> {
    for ext in ["jpg", "jpeg", "png", "webp"] {
        if tokio::fs::try_exists(series_dir.join(format!("cover.{ext}")))
            .await
            .unwrap_or(false)
        {
            return Ok(());
        }
    }
    let bytes = match fetch_image_bytes(media_client, cover_url).await {
        Ok(bytes) => bytes,
        Err(error) if is_risk_control_error(&error) => return Err(error),
        Err(error) => {
            debug!("下载漫画封面失败(不影响下载): {error:#}");
            return Ok(());
        }
    };
    let Some(ext) = sniff_image_ext(&bytes).filter(|ext| matches!(*ext, "jpg" | "png" | "webp")) else {
        debug!("漫画封面不是 jpg/png/webp 图片, 跳过写盘: {}", short_url(cover_url));
        return Ok(());
    };
    let cover = series_dir.join(format!("cover.{ext}"));
    let temp = series_dir.join(format!(".cover.{ext}.{}.tmp", uuid::Uuid::new_v4()));
    let write_result = async {
        tokio::fs::write(&temp, &bytes).await?;
        replace_file(&temp, &cover).await?;
        Ok::<(), std::io::Error>(())
    }
    .await;
    if let Err(error) = write_result {
        let _ = tokio::fs::remove_file(&temp).await;
        debug!("写入漫画封面失败(不影响下载): {} - {error}", cover.display());
    }
    Ok(())
}

fn is_risk_control_error(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<BiliError>()
        .is_some_and(|e| e.is_risk_control_related())
}

struct PageProgress<'a> {
    video_id: i32,
    page_models: &'a [page::Model],
    fetched: &'a [MangaPage],
}

/// 在单个事务里更新已下载分页的状态; `packaged=true` 时同时更新 `page.path`/`image` 与 `video` 完成状态
async fn persist_page_progress(
    progress: &PageProgress<'_>,
    downloaded: &HashMap<i32, PathBuf>,
    cbz_path: &Path,
    connection: &DatabaseConnection,
    packaged: bool,
) -> Result<()> {
    persist_page_progress_inner(progress, downloaded, None, cbz_path, connection, packaged).await
}

async fn persist_page_progress_incremental(
    progress: &PageProgress<'_>,
    downloaded: &HashMap<i32, PathBuf>,
    dirty_pids: &HashSet<i32>,
    cbz_path: &Path,
    connection: &DatabaseConnection,
) -> Result<()> {
    persist_page_progress_inner(progress, downloaded, Some(dirty_pids), cbz_path, connection, false).await
}

async fn persist_page_progress_inner(
    progress: &PageProgress<'_>,
    downloaded: &HashMap<i32, PathBuf>,
    only_pids: Option<&HashSet<i32>>,
    cbz_path: &Path,
    connection: &DatabaseConnection,
    packaged: bool,
) -> Result<()> {
    let PageProgress {
        video_id,
        page_models,
        fetched,
    } = *progress;
    let complete: i64 = PageStatus::from([STATUS_OK; 5]).into();
    let cbz_string = cbz_path.to_string_lossy().to_string();
    let models_by_pid: HashMap<i32, &page::Model> = page_models.iter().map(|m| (m.pid, m)).collect();
    let txn = connection.begin().await.context("开启漫画分页状态事务失败")?;
    for (index, page_info) in fetched.iter().enumerate() {
        let pid = index as i32 + 1;
        if let Some(only_pids) = only_pids
            && !only_pids.contains(&pid)
        {
            continue;
        }
        let (Some(model), Some(path)) = (models_by_pid.get(&pid), downloaded.get(&pid)) else {
            continue;
        };
        let ext = path.extension().and_then(|e| e.to_str()).unwrap_or("jpg");
        let active_model = page::ActiveModel {
            id: Unchanged(model.id),
            width: Set(page_info.width.and_then(|v| i32::try_from(v).ok())),
            height: Set(page_info.height.and_then(|v| i32::try_from(v).ok())),
            download_status: Set(complete),
            path: Set(if packaged { Some(cbz_string.clone()) } else { None }),
            image: Set(Some(if packaged {
                format!("{pid:04}.{ext}")
            } else {
                path.to_string_lossy().to_string()
            })),
            ..Default::default()
        };
        active_model
            .update(&txn)
            .await
            .with_context(|| format!("更新漫画分页状态失败: pid={pid}"))?;
    }
    if packaged {
        video::ActiveModel {
            id: Unchanged(video_id),
            path: Set(cbz_string),
            download_status: Set(i64::from(VideoStatus::from([STATUS_OK; 5]))),
            single_page: Set(Some(fetched.len() <= 1)),
            ..Default::default()
        }
        .update(&txn)
        .await
        .context("更新漫画章节完成状态失败")?;
    }
    txn.commit().await.context("提交漫画分页状态事务失败")
}

/// 保存本轮新完成分页的增量进度; 风控错误始终优先返回 (保存失败仅记录日志)
async fn persist_batch_progress_and_prioritize_risk(
    progress: &PageProgress<'_>,
    downloaded: &HashMap<i32, PathBuf>,
    dirty_pids: &mut HashSet<i32>,
    cbz_path: &Path,
    connection: &DatabaseConnection,
    risk_error: Option<anyhow::Error>,
) -> Result<()> {
    if dirty_pids.is_empty() {
        return match risk_error {
            Some(error) => Err(error),
            None => Ok(()),
        };
    }
    let persist_result =
        persist_page_progress_incremental(progress, downloaded, dirty_pids, cbz_path, connection).await;
    if let Some(error) = risk_error {
        if let Err(persist_error) = persist_result {
            warn!("风控中止时保存漫画分页进度失败(忽略): {persist_error:#}");
        } else {
            dirty_pids.clear();
        }
        return Err(error);
    }
    persist_result?;
    dirty_pids.clear();
    Ok(())
}

struct ComicInfoFlags {
    page_total: usize,
    is_special: bool,
    is_webtoon: bool,
    comic_id: String,
}

fn build_comic_info(
    video_model: &video::Model,
    source_name: &str,
    series_name: &str,
    label: &str,
    chapter_title: &str,
    flags: &ComicInfoFlags,
) -> String {
    let ComicInfoFlags {
        page_total,
        is_special,
        is_webtoon,
        comic_id: _,
    } = flags;
    let beijing = FixedOffset::east_opt(8 * 3600).expect("valid beijing offset");
    let utc = video_model.pubtime.and_utc();
    let date = utc.with_timezone(&beijing).date_naive();
    let mut xml = String::with_capacity(1024);
    xml.push_str("<?xml version=\"1.0\" encoding=\"utf-8\"?>\n");
    xml.push_str("<ComicInfo xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" xmlns:xsd=\"http://www.w3.org/2001/XMLSchema\">\n");
    let mut push = |tag: &str, value: &str| {
        let value = value.trim();
        if !value.is_empty() {
            xml.push_str(&format!("  <{tag}>{}</{tag}>\n", escape_xml(value)));
        }
    };
    push("Series", source_name);
    push("Number", label);
    push("Title", chapter_title);
    push("Summary", &video_model.intro);
    push("Writer", &video_model.upper_name);
    push("Penciller", &video_model.upper_name);
    push(
        "Web",
        &format!("https://manga.bilibili.com/detail/mc{}", flags.comic_id),
    );
    push("PageCount", &page_total.to_string());
    push("LanguageISO", "zh");
    if utc.timestamp() > 0 {
        push("Year", &date.format("%Y").to_string());
        push("Month", &date.format("%m").to_string());
        push("Day", &date.format("%d").to_string());
    }
    push("Manga", if *is_webtoon { "Yes" } else { "YesAndRightToLeft" });
    if *is_special {
        push("Format", "Special");
    }
    xml.push_str(&format!("  <Notes>{}</Notes>\n", escape_xml(series_name)));
    xml.push_str("</ComicInfo>\n");
    xml
}

fn escape_xml(value: &str) -> String {
    let sanitized: String = value
        .chars()
        .filter(|ch| matches!(*ch as u32, 0x9 | 0xA | 0xD | 0x20..=0xD7FF | 0xE000..=0xFFFD | 0x10000..=0x10FFFF))
        .collect();
    sanitized
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

/// 以 store 方式打包 CBZ, 写入唯一 `.part` 临时文件后原子 rename 到目标路径
fn write_cbz(path: &Path, entries: &[(String, PathBuf)]) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).with_context(|| format!("创建目录失败: {}", parent.display()))?;
    }
    let temp = path.with_file_name(format!(
        ".{}.{}.part",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("cbz"),
        uuid::Uuid::new_v4()
    ));
    let result = (|| -> Result<()> {
        let file = std::fs::File::create(&temp).with_context(|| format!("创建 CBZ 失败: {}", temp.display()))?;
        let mut zip = zip::ZipWriter::new(std::io::BufWriter::new(file));
        let options = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored)
            .unix_permissions(0o644);
        for (name, source) in entries {
            let mut input =
                std::fs::File::open(source).with_context(|| format!("读取分页失败: {}", source.display()))?;
            zip.start_file(name.as_str(), options)
                .with_context(|| format!("写入 CBZ 条目失败: {name}"))?;
            std::io::copy(&mut input, &mut zip).with_context(|| format!("写入 CBZ 数据失败: {name}"))?;
        }
        let mut writer = zip.finish().context("完成 CBZ 写入失败")?;
        writer.flush().context("刷新 CBZ 写入失败")?;
        drop(writer);
        replace_file_sync(&temp, path).with_context(|| format!("重命名 CBZ 失败: {}", path.display()))?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
    result
}

fn resolve_previous_cbz_path(marker: Option<String>, current_path: &str) -> String {
    match marker {
        Some(previous) if !previous.trim().is_empty() => previous.trim().to_string(),
        _ => current_path.to_string(),
    }
}

fn should_persist_previous_cbz(previous: &str, new_cbz_path: &Path) -> bool {
    let previous = previous.trim();
    !previous.is_empty() && Path::new(previous) != new_cbz_path
}

async fn read_previous_cbz_marker(staging_dir: &Path) -> Option<String> {
    let path = staging_dir.join(PREVIOUS_CBZ_MARKER_NAME);
    match tokio::fs::read_to_string(&path).await {
        Ok(content) => {
            let content = content.trim();
            (!content.is_empty()).then(|| content.to_string())
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => {
            debug!("读取漫画旧 CBZ 标记失败, 忽略: {} - {error}", path.display());
            None
        }
    }
}

/// 读取指定章节暂存目录 `<series_dir>/.pages/<filenamify(ep_id)>/.previous_cbz` 中记录的旧 CBZ 路径.
pub(crate) async fn read_previous_cbz_marker_for_episode(series_dir: &Path, ep_id: &str) -> Option<String> {
    if ep_id.trim().is_empty() {
        return None;
    }
    let staging_dir = series_dir.join(STAGING_ROOT_NAME).join(filenamify(ep_id));
    read_previous_cbz_marker(&staging_dir).await
}

async fn write_previous_cbz_marker(staging_dir: &Path, previous: &str) {
    let path = staging_dir.join(PREVIOUS_CBZ_MARKER_NAME);
    let result = async {
        tokio::fs::create_dir_all(staging_dir).await?;
        tokio::fs::write(&path, previous.as_bytes()).await?;
        Ok::<(), std::io::Error>(())
    }
    .await;
    if let Err(error) = result {
        warn!("写入漫画旧 CBZ 标记失败(不影响下载): {} - {error}", path.display());
    }
}

async fn remove_previous_cbz_marker(staging_dir: &Path) {
    let path = staging_dir.join(PREVIOUS_CBZ_MARKER_NAME);
    if let Err(error) = tokio::fs::remove_file(&path).await
        && error.kind() != std::io::ErrorKind::NotFound
    {
        debug!("删除漫画旧 CBZ 标记失败: {} - {error}", path.display());
    }
}

async fn cleanup_previous_chapter(
    previous: &str,
    series_dir: &Path,
    keep_cbz: &Path,
    current_video_id: i32,
    connection: &DatabaseConnection,
) {
    if previous.trim().is_empty() {
        return;
    }
    let previous_path = Path::new(previous);
    if same_path_identity(previous_path, keep_cbz).await {
        return;
    }
    let is_cbz = previous_path
        .extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("cbz"));
    if !is_cbz {
        return;
    }
    let parent = previous_path.parent().unwrap_or_else(|| Path::new(""));
    let specials_dir = series_dir.join(SPECIALS_DIR_NAME);
    if !same_path_identity(parent, series_dir).await && !same_path_identity(parent, &specials_dir).await {
        return;
    }
    // 仍有其它 video 行引用该路径时跳过物理删除, 避免误删共享路径文件; 查询失败时同样保守跳过
    match count_path_references(previous, Some(current_video_id), connection).await {
        Ok(0) => {}
        Ok(count) => {
            debug!(
                "旧漫画 CBZ 仍被其它 {count} 条记录引用, 跳过删除: {}",
                previous_path.display()
            );
            return;
        }
        Err(error) => {
            debug!(
                "检查旧漫画 CBZ 引用失败, 跳过删除: {} - {error}",
                previous_path.display()
            );
            return;
        }
    }
    if let Err(error) = tokio::fs::remove_file(previous_path).await
        && error.kind() != std::io::ErrorKind::NotFound
    {
        debug!(
            "删除旧漫画 CBZ 失败(不影响结果): {} - {}",
            previous_path.display(),
            error
        );
    }
}

async fn same_path_identity(first: &Path, second: &Path) -> bool {
    if first == second {
        return true;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if let (Ok(a), Ok(b)) = (tokio::fs::metadata(first).await, tokio::fs::metadata(second).await)
            && a.dev() == b.dev()
            && a.ino() == b.ino()
        {
            return true;
        }
    }
    match (
        tokio::fs::canonicalize(first).await,
        tokio::fs::canonicalize(second).await,
    ) {
        (Ok(a), Ok(b)) => {
            #[cfg(windows)]
            {
                a.to_string_lossy().eq_ignore_ascii_case(&b.to_string_lossy())
            }
            #[cfg(not(windows))]
            {
                a == b
            }
        }
        _ => false,
    }
}

async fn sniff_file_format(path: &Path) -> Option<&'static str> {
    let mut file = tokio::fs::File::open(path).await.ok()?;
    let mut header = [0u8; 16];
    let read = file.read(&mut header).await.ok()?;
    sniff_image_ext(&header[..read])
}

fn sniff_image_ext(bytes: &[u8]) -> Option<&'static str> {
    if bytes.len() >= 3 && bytes[0] == 0xFF && bytes[1] == 0xD8 && bytes[2] == 0xFF {
        return Some("jpg");
    }
    if bytes.len() >= 12 && &bytes[4..12] == b"ftypavif" {
        return Some("avif");
    }
    if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return Some("webp");
    }
    if bytes.len() >= 8 && bytes[0..8] == [0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A] {
        return Some("png");
    }
    None
}

#[cfg(test)]
mod tests {
    use sea_orm::IntoActiveModel;

    use super::*;
    use crate::bilibili::{BiliClient, FilterOption};
    use crate::config::{Config, VersionedConfig};
    use crate::downloader::Downloader;

    fn sample_model() -> video::Model {
        video::Model {
            category: 2,
            ..Default::default()
        }
    }

    async fn setup_test_db(tag: &str) -> (PathBuf, DatabaseConnection) {
        let dir = std::env::temp_dir().join(format!(
            "bili-sync-manga-dl-{tag}-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let db = crate::database::setup_database(&crate::database::database_url(&dir.join("test.sqlite")))
            .await
            .unwrap();
        (dir, db)
    }

    async fn insert_test_manga(db: &DatabaseConnection, dir: &Path, comic_id: i64) -> bili_sync_entity::manga::Model {
        bili_sync_entity::manga::ActiveModel {
            id: sea_orm::ActiveValue::NotSet,
            comic_id: Set(comic_id),
            name: Set("测试作品".into()),
            path: Set(dir.to_string_lossy().to_string()),
            ..Default::default()
        }
        .insert(db)
        .await
        .unwrap()
    }

    async fn insert_test_video(
        db: &DatabaseConnection,
        manga_id: i32,
        bvid: &str,
        ep: Option<i32>,
        single: Option<bool>,
        status: i64,
    ) -> video::Model {
        video::ActiveModel {
            id: sea_orm::ActiveValue::NotSet,
            manga_id: Set(Some(manga_id)),
            episode_number: Set(ep),
            single_page: Set(single),
            download_status: Set(status),
            bvid: Set(bvid.into()),
            name: Set(format!("测试作品 {bvid}")),
            category: Set(2),
            valid: Set(true),
            should_download: Set(true),
            ..sample_model().into_active_model()
        }
        .insert(db)
        .await
        .unwrap()
    }

    #[test]
    fn sniff_image_ext_positive_and_negative() {
        assert_eq!(sniff_image_ext(b"\xff\xd8\xff\xe0DATA"), Some("jpg"));
        assert_eq!(sniff_image_ext(b"\x89PNG\r\n\x1a\nDATA"), Some("png"));
        assert_eq!(sniff_image_ext(b"RIFF\x10\x00\x00\x00WEBPVP8 "), Some("webp"));
        assert_eq!(
            sniff_image_ext(b"\x00\x00\x00\x18ftypavif\x00\x00\x00\x00"),
            Some("avif")
        );
        assert_eq!(sniff_image_ext(&[0x08, 0x71, 0x4B, 0xCD, 0x65, 0xFB, 0x66]), None);
        assert_eq!(sniff_image_ext(b"RIFF\x24\x00\x00\x00WAVEfmt "), None);
        assert_eq!(sniff_image_ext(b"\xff\xd8"), None);
        assert_eq!(sniff_image_ext(b"\x89PNG"), None);
        assert_eq!(sniff_image_ext(b""), None);
        assert_eq!(sniff_image_ext(b"<html>403</html>"), None);
    }

    #[test]
    fn chapter_display_title_cases() {
        let m = |name: &str, ep: Option<i32>| video::Model {
            name: name.to_string(),
            episode_number: ep,
            ..sample_model()
        };
        assert_eq!(
            chapter_display_title(&m("碧蓝之海 0001 我喜欢潜水", Some(1)), &["碧蓝之海"]),
            "我喜欢潜水"
        );
        assert_eq!(
            chapter_display_title(&m("进击的巨人2 贺图", None), &["进击的巨人"]),
            "进击的巨人2 贺图"
        );
        assert_eq!(
            chapter_display_title(&m("进击的巨人2 贺图", None), &["进击的巨人2"]),
            "贺图"
        );
        assert_eq!(
            chapter_display_title(&m("碧蓝之海 0005 2024 新年贺图", Some(5)), &["碧蓝之海"]),
            "2024 新年贺图"
        );
        assert_eq!(chapter_display_title(&m("贺图", Some(3)), &["碧蓝之海"]), "贺图");
        assert_eq!(chapter_display_title(&m("碧蓝之海", Some(7)), &["碧蓝之海"]), "第7话");
        assert_eq!(chapter_display_title(&m("碧蓝之海", None), &["碧蓝之海"]), "特典");
        assert_eq!(chapter_display_title(&m("", None), &["碧蓝之海"]), "特典");
    }

    #[test]
    fn webtoon_and_job_batching() {
        assert_eq!(is_webtoon_page(Some(800), Some(2400)), Some(true));
        assert_eq!(is_webtoon_page(Some(1000), Some(1400)), Some(false));
        assert_eq!(is_webtoon_page(Some(2400), Some(800)), Some(false));

        let plain = MangaPage {
            url: "https://example.invalid/1".into(),
            width: None,
            height: None,
            encrypted: false,
        };
        let enc = MangaPage {
            url: "https://example.invalid/2".into(),
            width: None,
            height: None,
            encrypted: true,
        };
        let pending: Vec<(i32, &MangaPage)> = (1..=70).map(|i| if i == 1 { (i, &plain) } else { (i, &enc) }).collect();
        assert!(build_download_jobs(&pending, None).is_err());
        let jobs = build_download_jobs(&pending, Some("key")).unwrap();
        assert_eq!(jobs.len(), 6);
        match &jobs[2] {
            DownloadJob::EncryptedBatch { items, .. } => assert_eq!(items.len(), ENCRYPTED_BATCH_SIZE),
            _ => panic!("expected full encrypted batch"),
        }
        match &jobs[5] {
            DownloadJob::EncryptedBatch { items, .. } => assert_eq!(items.len(), 5),
            _ => panic!("expected last encrypted batch"),
        }
    }

    #[tokio::test]
    async fn reconcile_pages_aligns_insert_and_delete() {
        let (dir, db) = setup_test_db("reconcile").await;
        let manga = insert_test_manga(&db, &dir, 101).await;
        let vm = insert_test_video(&db, manga.id, "9001", Some(1), Some(false), 4095).await;

        let initial = reconcile_pages(&vm, Vec::new(), 5, &db).await.unwrap();
        assert_eq!(initial.len(), 5);
        assert!(
            initial
                .iter()
                .enumerate()
                .all(|(i, m)| m.pid == i as i32 + 1 && m.cid == m.pid as i64)
        );

        let ok_status: i64 = PageStatus::from([STATUS_OK; 5]).into();
        for (model, status, path) in [
            (&initial[0], 0, Some("old-path".to_string())),
            (&initial[1], ok_status, None),
        ] {
            page::ActiveModel {
                id: Unchanged(model.id),
                download_status: Set(status),
                path: Set(path),
                ..Default::default()
            }
            .update(&db)
            .await
            .unwrap();
        }
        page::ActiveModel {
            id: Unchanged(initial[1].id),
            image: Set(Some("https://example.invalid/p2.jpg".into())),
            ..Default::default()
        }
        .update(&db)
        .await
        .unwrap();

        let fresh = page::Entity::find()
            .filter(page::Column::VideoId.eq(vm.id))
            .all(&db)
            .await
            .unwrap();
        let shrunk = reconcile_pages(&vm, fresh, 3, &db).await.unwrap();
        assert_eq!(shrunk.len(), 3);
        let fresh2 = page::Entity::find()
            .filter(page::Column::VideoId.eq(vm.id))
            .all(&db)
            .await
            .unwrap();
        let grown = reconcile_pages(&vm, fresh2, 4, &db).await.unwrap();
        assert_eq!(grown.len(), 4);
        assert_eq!(grown[0].path.as_deref(), Some("old-path"));
        assert_eq!(grown[1].download_status, ok_status);
        assert_eq!(grown[1].image.as_deref(), Some("https://example.invalid/p2.jpg"));
        assert_eq!((grown[3].pid, grown[3].download_status), (4, 0));
        let rows = page::Entity::find()
            .filter(page::Column::VideoId.eq(vm.id))
            .all(&db)
            .await
            .unwrap();
        assert_eq!(rows.len(), 4);

        db.close().await.unwrap();
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn special_label_concurrent_and_persistent() {
        let (dir, db) = setup_test_db("sp-alloc").await;
        let manga = insert_test_manga(&db, &dir, 202).await;
        let v1 = insert_test_video(&db, manga.id, "8001", None, Some(false), 4095).await;
        let v2 = insert_test_video(&db, manga.id, "8002", None, Some(false), 4095).await;

        let (la, lb) = tokio::join!(
            allocate_special_label(manga.id, v1.id, &dir, "测试作品", "贺图A", &v1.path, &db),
            allocate_special_label(manga.id, v2.id, &dir, "测试作品", "贺图B", &v2.path, &db)
        );
        let (la, lb) = (la.unwrap(), lb.unwrap());
        assert_ne!(la, lb);
        let mut pair = [la.clone(), lb.clone()];
        pair.sort();
        assert_eq!(pair, ["SP01".to_string(), "SP02".to_string()]);

        // 模拟进程重启: 重新从 DB 读取 path 再次分配, 标签保持不变
        for (vid, expected, title) in [(v1.id, &la, "贺图A"), (v2.id, &lb, "贺图B")] {
            let reloaded = video::Entity::find_by_id(vid).one(&db).await.unwrap().unwrap();
            assert!(reloaded.path.contains(expected.as_str()));
            let again = allocate_special_label(manga.id, vid, &dir, "测试作品", title, &reloaded.path, &db)
                .await
                .unwrap();
            assert_eq!(&again, expected);
        }

        // 磁盘孤儿 CBZ 编号纳入上界, 且旧名改名后剥末尾标题仍能解析旧标签
        tokio::fs::create_dir_all(dir.join(SPECIALS_DIR_NAME)).await.unwrap();
        tokio::fs::write(dir.join(SPECIALS_DIR_NAME).join("测试作品 SP07 孤儿.cbz"), b"x")
            .await
            .unwrap();
        let v3 = insert_test_video(&db, manga.id, "8003", None, Some(false), 4095).await;
        let lc = allocate_special_label(manga.id, v3.id, &dir, "测试作品", "贺图C", &v3.path, &db)
            .await
            .unwrap();
        assert_eq!(lc, "SP08");
        assert_eq!(
            existing_special_label("/old/旧作品名 SP03 标题.cbz", "新作品名", Some("标题")).as_deref(),
            Some("SP03")
        );
        assert_eq!(existing_special_label("/a/测试作品 SP01X.cbz", "测试作品", None), None);
        // 标题后缀必须位于空白/token 边界, 不能从 SP12 token 中间截断
        assert_eq!(
            existing_special_label("/a/旧作品名 SP12 2.cbz", "新作品名", Some("2 2")),
            None
        );
        assert_eq!(
            existing_special_label("/a/旧作品名 SP12 我的标题.cbz", "新作品名", Some("我的标题")).as_deref(),
            Some("SP12")
        );
        assert_eq!(
            existing_special_label("/a/旧作品名 SP12 a_b.cbz", "新作品名", Some("a/b")).as_deref(),
            Some("SP12")
        );
        assert_eq!(
            existing_special_label("/a/旧作品名 SP12.cbz", "新作品名", None).as_deref(),
            Some("SP12")
        );
        // 标题自身以 SP<digits> 结尾时, 先剥离标题再从 head 末尾解析 SP 标签
        assert_eq!(
            existing_special_label("/a/旧名 SP07 标题 SP12.cbz", "新系列名", Some("标题 SP12")).as_deref(),
            Some("SP07")
        );
        // 无标题或标题不匹配时回退解析完整 stem 末尾 token
        assert_eq!(
            existing_special_label("/a/旧名 SP07 标题 SP12.cbz", "新系列名", None).as_deref(),
            Some("SP12")
        );
        assert_eq!(
            existing_special_label("/a/旧名 SP07 标题 SP12.cbz", "新系列名", Some("别的标题")).as_deref(),
            Some("SP12")
        );

        db.close().await.unwrap();
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn cleanup_staging_dir_keeps_sibling_episodes() {
        let dir = std::env::temp_dir().join(format!("bili-sync-clean-{}", uuid::Uuid::new_v4().simple()));
        let root = dir.join(STAGING_ROOT_NAME);
        tokio::fs::create_dir_all(root.join("epA")).await.unwrap();
        tokio::fs::create_dir_all(root.join("epB")).await.unwrap();
        tokio::fs::write(root.join("epB").join("0001.jpg"), b"\xff\xd8\xff\xdb")
            .await
            .unwrap();

        cleanup_staging_dir(&dir, "epA").await;
        assert!(!root.join("epA").exists());
        assert!(root.join("epB").join("0001.jpg").exists());

        cleanup_staging_dir(&dir, "missing").await;
        assert!(root.join("epB").exists());

        cleanup_staging_dir(&dir, "epB").await;
        assert!(!root.exists());
        assert!(dir.exists());
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn chapter_failure_progression_and_early_exit() {
        let mut sub4 = 0u32;
        for expected in 1..=4u32 {
            sub4 = if sub4 < MAX_RETRY { sub4 + 1 } else { sub4 };
            let status = VideoStatus::from(chapter_values(sub4));
            assert_eq!(sub4, expected);
            assert_eq!(status.should_run()[CHAPTER_SUBTASK_OFFSET], expected < 4);
            assert_eq!(status.get_completed(), expected == 4);
        }

        let (dir, db) = setup_test_db("status-machine").await;
        // 不调用 Config::default() 以免触发 CONFIG_DIR -> ARGS (clap 遇到测试过滤器参数会 exit(2))
        let config: Config = serde_json::from_value(serde_json::json!({
            "auth_token": "test-token",
            "bind_address": "127.0.0.1:12345",
            "credential": crate::bilibili::Credential::default(),
            "filter_option": FilterOption::default(),
            "danmaku_option": crate::bilibili::DanmakuOption::default(),
            "video_name": "{{title}}",
            "page_name": "{{bvid}}",
            "interval": 1200,
            "upper_path": dir.join("upper"),
            "nfo_time_type": "favtime",
            "concurrent_limit": { "video": 3, "page": 2, "rate_limit": null },
            "cdn_sorting": false,
            "time_format": "%Y-%m-%d",
            "version": 0,
        }))
        .unwrap();
        config.save_to_database(&db).await.unwrap();
        VersionedConfig::init_for_test(&db).await.unwrap();

        let manga_model = insert_test_manga(&db, &dir, 303).await;
        let video_source = VideoSourceEnum::Manga(manga_model.clone());
        let template = handlebars::Handlebars::new();
        let bili_client = BiliClient::new();
        let downloader = Downloader::new(bili_client.client.clone(), 32, false);
        let filter_option = FilterOption::default();
        let make_cx = || {
            DownloadContext::new(
                &bili_client,
                &video_source,
                &template,
                &db,
                &downloader,
                &config,
                &filter_option,
            )
        };

        // 未填充 (single_page=None) 不修改状态也不发请求
        let unfilled = insert_test_video(&db, manga_model.id, "7001", Some(1), None, 0).await;
        let out = download_manga_chapter(unfilled, Vec::new(), make_cx()).await.unwrap();
        assert_eq!((out.download_status, out.single_page), (0, None));

        // 已填充但发布时间在未来: 直接返回, 不修改状态, 不进入下载/不消耗重试
        let future_raw = 0;
        let future = insert_test_video(&db, manga_model.id, "7004", Some(4), Some(false), future_raw).await;
        let future_pubtime = (chrono::Utc::now() + chrono::Duration::days(1)).naive_utc();
        video::ActiveModel {
            id: Unchanged(future.id),
            pubtime: Set(future_pubtime),
            ..Default::default()
        }
        .update(&db)
        .await
        .unwrap();
        let future = video::Entity::find_by_id(future.id).one(&db).await.unwrap().unwrap();
        let out_future = download_manga_chapter(future, Vec::new(), make_cx()).await.unwrap();
        assert_eq!(out_future.download_status, future_raw);
        assert_eq!(out_future.single_page, Some(false));
        let future_db = video::Entity::find_by_id(out_future.id)
            .one(&db)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(future_db.download_status, future_raw);
        assert!(!dir.join(STAGING_ROOT_NAME).exists());

        // 已填充但下标 4 已达 MAX_RETRY: 规范化后早退, 不创建目录不发网络请求
        let exhausted_raw = i64::from(VideoStatus::from(chapter_values(4)));
        let exhausted = insert_test_video(&db, manga_model.id, "7002", Some(2), Some(false), exhausted_raw).await;
        let out2 = download_manga_chapter(exhausted, Vec::new(), make_cx()).await.unwrap();
        assert_eq!(out2.download_status, exhausted_raw);
        assert_eq!(out2.download_status, 0x8000_4FFF);
        let db_status = video::Entity::find_by_id(out2.id)
            .one(&db)
            .await
            .unwrap()
            .unwrap()
            .download_status;
        assert_eq!(db_status, exhausted_raw);
        assert!(!dir.join(STAGING_ROOT_NAME).exists());

        // 已完成但 0~3 位非 7: 规范化回 [7,7,7,7,7]
        let messy_status = i64::from(VideoStatus::from([1, 2, 3, 4, 7]));
        let messy = insert_test_video(&db, manga_model.id, "7003", Some(3), Some(false), messy_status).await;
        // [1,2,3,4,7] 下标 4 为 7 >= 4, should_run()[4] 为 false, 早退并规范化
        let out3 = download_manga_chapter(messy, Vec::new(), make_cx()).await.unwrap();
        assert_eq!(out3.download_status, i64::from(VideoStatus::from([STATUS_OK; 5])));
        assert!(!dir.join(STAGING_ROOT_NAME).exists());

        db.close().await.unwrap();
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn persist_packaged_and_comic_info_fields() {
        let (dir, db) = setup_test_db("persist").await;
        let manga = insert_test_manga(&db, &dir, 404).await;
        let vm = insert_test_video(&db, manga.id, "6001", None, Some(false), 4095).await;
        let models = reconcile_pages(&vm, Vec::new(), 2, &db).await.unwrap();
        let staging = dir.join("staging");
        tokio::fs::create_dir_all(&staging).await.unwrap();
        let p1 = staging.join("0001.jpg");
        let p2 = staging.join("0002.png");
        tokio::fs::write(&p1, b"\xff\xd8\xff\xdbDATA").await.unwrap();
        tokio::fs::write(&p2, b"\x89PNG\r\n\x1a\nDATA").await.unwrap();

        let mut downloaded = HashMap::new();
        downloaded.insert(1, p1.clone());
        downloaded.insert(2, p2.clone());
        let fetched = vec![
            MangaPage {
                url: "u1".into(),
                width: Some(800),
                height: Some(1200),
                encrypted: false,
            },
            MangaPage {
                url: "u2".into(),
                width: Some(800),
                height: Some(1200),
                encrypted: false,
            },
        ];
        let cbz = dir.join("测试作品 SP01 贺图.cbz");
        write_cbz(&cbz, &[("0001.jpg".into(), p1), ("0002.png".into(), p2)]).unwrap();
        persist_page_progress(
            &PageProgress {
                video_id: vm.id,
                page_models: &models,
                fetched: &fetched,
            },
            &downloaded,
            &cbz,
            &db,
            false,
        )
        .await
        .unwrap();
        let mid = page::Entity::find()
            .filter(page::Column::VideoId.eq(vm.id))
            .all(&db)
            .await
            .unwrap();
        assert!(
            mid.iter()
                .all(|m| m.path.is_none() && m.download_status == i64::from(PageStatus::from([STATUS_OK; 5])))
        );

        persist_page_progress(
            &PageProgress {
                video_id: vm.id,
                page_models: &models,
                fetched: &fetched,
            },
            &downloaded,
            &cbz,
            &db,
            true,
        )
        .await
        .unwrap();
        let saved_v = video::Entity::find_by_id(vm.id).one(&db).await.unwrap().unwrap();
        assert_eq!(saved_v.path, cbz.to_string_lossy());
        assert_eq!(saved_v.download_status, i64::from(VideoStatus::from([STATUS_OK; 5])));
        let saved_p = page::Entity::find()
            .filter(page::Column::VideoId.eq(vm.id))
            .all(&db)
            .await
            .unwrap();
        assert!(
            saved_p
                .iter()
                .all(|m| m.path.as_deref() == Some(cbz.to_string_lossy().as_ref()))
        );
        let mut images: Vec<&str> = saved_p.iter().map(|m| m.image.as_deref().unwrap()).collect();
        images.sort();
        assert_eq!(images, vec!["0001.jpg", "0002.png"]);

        let archive = zip::ZipArchive::new(std::fs::File::open(&cbz).unwrap()).unwrap();
        assert_eq!(archive.len(), 2);

        let model = video::Model {
            intro: "简介 & <tag>\u{0}".into(),
            upper_name: "作者".into(),
            pubtime: chrono::NaiveDate::from_ymd_opt(2025, 12, 31)
                .unwrap()
                .and_hms_opt(19, 0, 0)
                .unwrap(),
            ..sample_model()
        };
        let xml = build_comic_info(
            &model,
            "作品",
            "作品",
            "SP01",
            "贺图",
            &ComicInfoFlags {
                page_total: 2,
                is_special: true,
                is_webtoon: true,
                comic_id: "25969".into(),
            },
        );
        assert!(xml.contains("<Format>Special</Format>") && xml.contains("<Manga>Yes</Manga>"));
        assert!(xml.contains("<Year>2026</Year>") && xml.contains("&amp; &lt;tag&gt;"));
        let epoch = video::Model {
            pubtime: chrono::NaiveDate::from_ymd_opt(1970, 1, 1)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap(),
            ..sample_model()
        };
        assert!(
            !build_comic_info(
                &epoch,
                "作品",
                "作品",
                "0001",
                "第1话",
                &ComicInfoFlags {
                    page_total: 1,
                    is_special: false,
                    is_webtoon: false,
                    comic_id: "1".into()
                }
            )
            .contains("<Year>")
        );

        db.close().await.unwrap();
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    async fn insert_video_with_path(db: &DatabaseConnection, manga_id: i32, bvid: &str, path: &str) -> i32 {
        video::Entity::insert(video::ActiveModel {
            id: sea_orm::ActiveValue::NotSet,
            manga_id: Set(Some(manga_id)),
            bvid: Set(bvid.to_string()),
            name: Set(format!("测试 {bvid}")),
            category: Set(2),
            valid: Set(true),
            should_download: Set(true),
            path: Set(path.to_string()),
            ..sample_model().into_active_model()
        })
        .exec(db)
        .await
        .unwrap()
        .last_insert_id
    }

    #[tokio::test]
    async fn remove_manga_cbz_if_exists_handles_missing_dir_and_shared_reference() {
        let (dir, db) = setup_test_db("remove-cbz").await;
        let manga = insert_test_manga(&db, &dir, 505).await;

        // 空路径与不存在路径均视为成功且返回 Missing
        assert_eq!(
            remove_manga_cbz_if_exists("   ", Some(1), &db).await.unwrap(),
            RemovalOutcome::Missing
        );
        let missing = dir.join("missing.cbz");
        assert_eq!(
            remove_manga_cbz_if_exists(&missing.to_string_lossy(), None, &db)
                .await
                .unwrap(),
            RemovalOutcome::Missing
        );

        // 存在文件 -> 删除
        let file = dir.join("file.cbz");
        tokio::fs::write(&file, b"x").await.unwrap();
        assert_eq!(
            remove_manga_cbz_if_exists(&file.to_string_lossy(), None, &db)
                .await
                .unwrap(),
            RemovalOutcome::Removed
        );
        assert!(!file.exists());

        // 存在目录 -> 递归删除
        let subdir = dir.join("chapter-dir");
        tokio::fs::create_dir_all(&subdir).await.unwrap();
        tokio::fs::write(subdir.join("0001.jpg"), b"x").await.unwrap();
        assert_eq!(
            remove_manga_cbz_if_exists(&subdir.to_string_lossy(), None, &db)
                .await
                .unwrap(),
            RemovalOutcome::Removed
        );
        assert!(!subdir.exists());

        // 仍被其它 video 行引用时保留文件, 排除该行后才真正删除
        let shared = dir.join("shared.cbz");
        tokio::fs::write(&shared, b"shared").await.unwrap();
        let shared_str = shared.to_string_lossy().to_string();
        let owner_id = insert_video_with_path(&db, manga.id, "8101", &shared_str).await;
        assert_eq!(
            remove_manga_cbz_if_exists(&shared_str, None, &db).await.unwrap(),
            RemovalOutcome::SkippedShared
        );
        assert!(shared.exists(), "referenced path must be kept");
        assert_eq!(
            remove_manga_cbz_if_exists(&shared_str, Some(owner_id + 1), &db)
                .await
                .unwrap(),
            RemovalOutcome::SkippedShared
        );
        assert!(shared.exists(), "other rows still reference the path");
        assert_eq!(
            remove_manga_cbz_if_exists(&shared_str, Some(owner_id), &db)
                .await
                .unwrap(),
            RemovalOutcome::Removed
        );
        assert!(!shared.exists(), "last reference released, file should be removed");

        db.close().await.unwrap();
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[test]
    fn path_reference_key_normalizes_shared_references_only_on_windows() {
        assert_eq!(path_reference_key("/a/B/C.cbz", false), "/a/B/C.cbz");
        assert_ne!(
            path_reference_key("/a/B.cbz", false),
            path_reference_key("/a/b.cbz", false)
        );
        assert_eq!(
            path_reference_key(r"C:\Manga\Book\Ch.CBZ", true),
            r"c:\manga\book\ch.cbz"
        );
        assert_eq!(
            path_reference_key("C:/Manga/Book/Ch.CBZ", true),
            r"c:\manga\book\ch.cbz"
        );
        assert_eq!(
            path_reference_key(r"C:\Manga\Book\Ch.CBZ", true),
            path_reference_key("c:/manga/book/ch.cbz", true)
        );
    }

    #[test]
    fn series_dir_from_cbz_path_derives_series_directory() {
        assert_eq!(
            series_dir_from_cbz_path("/manga/作品名/作品名 - 0001 标题.cbz"),
            Some(PathBuf::from("/manga/作品名"))
        );
        assert_eq!(
            series_dir_from_cbz_path("/manga/作品名/Specials/作品名 SP01 特典.cbz"),
            Some(PathBuf::from("/manga/作品名"))
        );
        assert_eq!(
            series_dir_from_cbz_path("/manga/作品名/作品名 - 0001.CBZ"),
            Some(PathBuf::from("/manga/作品名"))
        );
        assert_eq!(
            series_dir_from_cbz_path("/manga/作品名/作品名 - 0001.cBz"),
            Some(PathBuf::from("/manga/作品名"))
        );
        assert_eq!(series_dir_from_cbz_path("/manga/作品名/BV123456.mp4"), None);
        assert_eq!(series_dir_from_cbz_path("/manga/作品名/BV123456"), None);
        assert_eq!(series_dir_from_cbz_path("/manga/作品名/Specials/README.txt"), None);
        assert_eq!(series_dir_from_cbz_path("/manga/作品名/Specials"), None);
        assert_eq!(series_dir_from_cbz_path(""), None);
        assert_eq!(series_dir_from_cbz_path("   "), None);
        assert_eq!(
            series_dir_from_cbz_path("相对目录/作品名/作品名 - 0001.cbz"),
            Some(PathBuf::from("相对目录/作品名"))
        );
        assert_eq!(series_dir_from_cbz_path("作品名 - 0001.cbz"), Some(PathBuf::from("")));
    }

    #[tokio::test]
    async fn staging_manifest_fingerprint_and_reuse_predicate() {
        // query(时效 token)变化不影响指纹, 路径变化会改变指纹
        let with_query = "https://cdn.example.com/path/0001.jpg?token=abc&x=1";
        let other_query = "https://cdn.example.com/path/0001.jpg?token=zzz";
        let other_path = "https://cdn.example.com/path/0002.jpg?token=abc";
        assert_eq!(url_fingerprint(with_query), "https://cdn.example.com/path/0001.jpg");
        assert_eq!(url_fingerprint(with_query), url_fingerprint(other_query));
        assert_ne!(url_fingerprint(with_query), url_fingerprint(other_path));
        assert_eq!(
            url_fingerprint("https://example.com/a.jpg"),
            "https://example.com/a.jpg"
        );

        // 复用判定: 需已完成、文件有效且 manifest 指纹匹配
        let fp = url_fingerprint(with_query);
        assert!(can_reuse_staged_page(true, true, Some(fp), with_query));
        assert!(can_reuse_staged_page(true, true, Some(fp), other_query));
        assert!(!can_reuse_staged_page(false, true, Some(fp), with_query));
        assert!(!can_reuse_staged_page(true, false, Some(fp), with_query));
        assert!(!can_reuse_staged_page(true, true, None, with_query));
        assert!(!can_reuse_staged_page(true, true, Some(fp), other_path));

        // manifest 读写 roundtrip 与损坏降级
        let dir = std::env::temp_dir().join(format!("bili-sync-manifest-{}", uuid::Uuid::new_v4().simple()));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        assert!(read_staging_manifest(&dir).await.is_empty());
        let mut manifest = StagingManifest::new();
        manifest.insert("1".into(), url_fingerprint(with_query).into());
        write_staging_manifest(&dir, &manifest).await;
        assert_eq!(read_staging_manifest(&dir).await, manifest);
        tokio::fs::write(dir.join(STAGING_MANIFEST_NAME), b"not-json")
            .await
            .unwrap();
        assert!(read_staging_manifest(&dir).await.is_empty());

        // merge: 保留已命中页原指纹, 补入新页, 重复合并无变化
        let mut merged = StagingManifest::new();
        merged.insert("1".into(), "https://cdn.example.com/path/0001.jpg".into());
        let fetched = vec![
            MangaPage {
                url: with_query.into(),
                width: None,
                height: None,
                encrypted: false,
            },
            MangaPage {
                url: other_path.into(),
                width: None,
                height: None,
                encrypted: false,
            },
        ];
        let mut downloaded = HashMap::new();
        downloaded.insert(1, PathBuf::from("a.jpg"));
        downloaded.insert(2, PathBuf::from("b.jpg"));
        assert!(merge_manifest_fingerprints(&mut merged, &fetched, &downloaded));
        assert_eq!(
            merged.get("1").map(String::as_str),
            Some("https://cdn.example.com/path/0001.jpg")
        );
        assert_eq!(
            merged.get("2").map(String::as_str),
            Some("https://cdn.example.com/path/0002.jpg")
        );
        assert!(!merge_manifest_fingerprints(&mut merged, &fetched, &downloaded));

        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn cleanup_previous_chapter_respects_shared_reference() {
        let (dir, db) = setup_test_db("cleanup-prev").await;
        let manga = insert_test_manga(&db, &dir, 606).await;
        let old_cbz = dir.join("测试作品 - 0001 旧话.cbz");
        let keep_cbz = dir.join("测试作品 - 0002 新话.cbz");
        tokio::fs::write(&old_cbz, b"old").await.unwrap();
        tokio::fs::write(&keep_cbz, b"new").await.unwrap();
        let old_str = old_cbz.to_string_lossy().to_string();
        let current_id = insert_video_with_path(&db, manga.id, "8201", &old_str).await;
        let other_id = insert_video_with_path(&db, manga.id, "8202", &old_str).await;

        // 另一行仍引用旧 CBZ 时保留
        cleanup_previous_chapter(&old_str, &dir, &keep_cbz, current_id, &db).await;
        assert!(old_cbz.exists());

        // 其它行改指向别处后允许删除
        video::ActiveModel {
            id: Unchanged(other_id),
            path: Set(String::new()),
            ..Default::default()
        }
        .update(&db)
        .await
        .unwrap();
        cleanup_previous_chapter(&old_str, &dir, &keep_cbz, current_id, &db).await;
        assert!(!old_cbz.exists());

        // NotFound 不报错
        cleanup_previous_chapter(&old_str, &dir, &keep_cbz, current_id, &db).await;

        db.close().await.unwrap();
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn download_job_permit_budget_respects_semaphore() {
        let plain = DownloadJob::Plain {
            pid: 1,
            url: "u1".into(),
        };
        let batch16 = DownloadJob::EncryptedBatch {
            key: Arc::from("k"),
            items: (1..=16).map(|i| (i, format!("u{i}"))).collect(),
        };
        let batch1 = DownloadJob::EncryptedBatch {
            key: Arc::from("k"),
            items: vec![(1, "u1".into())],
        };
        assert_eq!(job_permit_count(&plain, 2), 1);
        assert_eq!(job_permit_count(&batch16, 2), 2);
        assert_eq!(job_permit_count(&batch16, 4), 4);
        assert_eq!(job_permit_count(&batch1, 4), 1);

        // concurrency=2 时大加密批次独占 2 个 permit, 其余任务需等待
        let sem = Arc::new(Semaphore::new(2));
        let first = sem
            .clone()
            .acquire_many_owned(job_permit_count(&batch16, 2) as u32)
            .await
            .unwrap();
        assert_eq!(sem.available_permits(), 0);
        assert!(
            sem.clone()
                .try_acquire_many_owned(job_permit_count(&batch1, 2) as u32)
                .is_err()
        );
        drop(first);
        // plain + 单页加密批次可按预算并行
        let plain_guard = sem
            .clone()
            .acquire_many_owned(job_permit_count(&plain, 2) as u32)
            .await
            .unwrap();
        let small_guard = sem
            .clone()
            .try_acquire_many_owned(job_permit_count(&batch1, 2) as u32)
            .unwrap();
        assert_eq!(sem.available_permits(), 0);
        drop((plain_guard, small_guard));
        assert_eq!(sem.available_permits(), 2);
    }

    fn temp_test_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("bili-sync-{tag}-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[tokio::test]
    async fn stale_dec_cleanup_and_salvage_only_current_attempt() {
        let dir = temp_test_dir("stale-dec");
        let stale = dir.join("0001.dec");
        let old_attempt = dir.join(format!(".0001.{}.dec", uuid::Uuid::new_v4()));
        let keep = dir.join("0001.jpg");
        tokio::fs::write(&stale, b"\xff\xd8\xff\xdbSTALE").await.unwrap();
        tokio::fs::write(&old_attempt, b"\xff\xd8\xff\xdbOLD").await.unwrap();
        tokio::fs::write(&keep, b"\xff\xd8\xff\xdbKEEP").await.unwrap();

        cleanup_stale_dec_files(&dir).await;
        assert!(!stale.exists());
        assert!(!old_attempt.exists());
        assert!(keep.exists());

        // 预置 stale 0001.dec, 但本次请求唯一临时路径不存在: 不得被 salvage 当当前页
        tokio::fs::write(&stale, b"\xff\xd8\xff\xdbSTALE").await.unwrap();
        let request_out = encrypted_page_temp_path(&dir, 1);
        assert_ne!(request_out, stale);
        let items = vec![(1, "u1".to_string())];
        let requests = vec![EncryptedPageRequest {
            url: "u1".into(),
            key: "key".into(),
            out: request_out.clone(),
        }];
        let results = salvage_encrypted_batch_failure(&items, &requests, &dir, &anyhow!("batch failed")).await;
        assert!(results[0].1.is_err());
        assert!(stale.exists(), "stale dec must not be consumed");
        assert_eq!(tokio::fs::read(&keep).await.unwrap(), b"\xff\xd8\xff\xdbKEEP");

        // 当前 attempt 临时文件有效时正常 salvage 并完成重命名
        tokio::fs::write(&request_out, b"\xff\xd8\xff\xdbCURRENT")
            .await
            .unwrap();
        let results = salvage_encrypted_batch_failure(&items, &requests, &dir, &anyhow!("batch failed")).await;
        assert!(results[0].1.is_ok());
        assert!(!request_out.exists());
        assert_eq!(tokio::fs::read(&keep).await.unwrap(), b"\xff\xd8\xff\xdbCURRENT");

        // 风控批次错误保持 BiliError::RiskControlOccurred 分类
        let risk = anyhow!(BiliError::RiskControlOccurred("412".into()));
        let results = salvage_encrypted_batch_failure(&items, &requests, &dir, &risk).await;
        assert!(is_risk_control_error(results[0].1.as_ref().err().unwrap()));

        // finalize 失败时清理非法临时文件
        let invalid = encrypted_page_temp_path(&dir, 2);
        tokio::fs::write(&invalid, b"not-an-image").await.unwrap();
        let err = finalize_decrypted_page(&dir, 2, &invalid, "jpeg").await.unwrap_err();
        assert!(format!("{err:#}").contains("不是有效图片"));
        assert!(!invalid.exists());

        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn risk_error_takes_priority_over_persist_failure() {
        let (dir, db) = setup_test_db("risk-priority").await;
        let manga = insert_test_manga(&db, &dir, 707).await;
        let vm = insert_test_video(&db, manga.id, "8301", None, Some(false), 4095).await;
        let models = reconcile_pages(&vm, Vec::new(), 1, &db).await.unwrap();
        let fetched = vec![MangaPage {
            url: "u1".into(),
            width: None,
            height: None,
            encrypted: false,
        }];
        let staging = dir.join("staging");
        tokio::fs::create_dir_all(&staging).await.unwrap();
        let page_path = staging.join("0001.jpg");
        tokio::fs::write(&page_path, b"\xff\xd8\xff\xdbDATA").await.unwrap();
        let mut downloaded = HashMap::new();
        downloaded.insert(1, page_path);
        let progress = PageProgress {
            video_id: vm.id,
            page_models: &models,
            fetched: &fetched,
        };
        let cbz = dir.join("x.cbz");
        let make_risk = || anyhow!(BiliError::RiskControlOccurred("412".into()));

        // 正常路径: 增量持久化成功并清空 dirty set
        let mut dirty = HashSet::from([1]);
        persist_batch_progress_and_prioritize_risk(&progress, &downloaded, &mut dirty, &cbz, &db, None)
            .await
            .unwrap();
        assert!(dirty.is_empty());

        // 关闭连接池模拟 DB 写入失败
        let closed = db.clone();
        closed.close().await.unwrap();

        // dirty 为空 + 风控: 不开启事务, 直接返回风控错误
        let mut empty_dirty = HashSet::new();
        let err = persist_batch_progress_and_prioritize_risk(
            &progress,
            &downloaded,
            &mut empty_dirty,
            &cbz,
            &db,
            Some(make_risk()),
        )
        .await
        .unwrap_err();
        assert!(is_risk_control_error(&err));

        // dirty 非空 + 风控 + DB 失败: DB 失败不得覆盖风控错误
        let mut dirty = HashSet::from([1]);
        let err = persist_batch_progress_and_prioritize_risk(
            &progress,
            &downloaded,
            &mut dirty,
            &cbz,
            &db,
            Some(make_risk()),
        )
        .await
        .unwrap_err();
        assert!(
            is_risk_control_error(&err),
            "DB failure must not override risk control error: {err:#}"
        );
        assert!(!dirty.is_empty());

        // 无风控 + DB 失败: 仍向上返回 DB 错误
        let mut dirty = HashSet::from([1]);
        let err = persist_batch_progress_and_prioritize_risk(&progress, &downloaded, &mut dirty, &cbz, &db, None)
            .await
            .unwrap_err();
        assert!(!is_risk_control_error(&err));

        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn incremental_progress_updates_only_dirty_pages_and_manifest_threshold() {
        assert_eq!(MANIFEST_FLUSH_THRESHOLD, 16);
        assert!(!manifest_flush_due(0));
        assert!(!manifest_flush_due(15));
        assert!(manifest_flush_due(16));
        assert!(manifest_flush_due(17));

        let (dir, db) = setup_test_db("persist-dirty").await;
        let manga = insert_test_manga(&db, &dir, 708).await;
        let vm = insert_test_video(&db, manga.id, "8302", None, Some(false), 4095).await;
        let models = reconcile_pages(&vm, Vec::new(), 3, &db).await.unwrap();
        let staging = dir.join("staging");
        tokio::fs::create_dir_all(&staging).await.unwrap();
        let p1 = staging.join("0001.jpg");
        let p2 = staging.join("0002.jpg");
        tokio::fs::write(&p1, b"\xff\xd8\xff\xdbA").await.unwrap();
        tokio::fs::write(&p2, b"\xff\xd8\xff\xdbB").await.unwrap();
        let fetched: Vec<MangaPage> = (1..=3)
            .map(|i| MangaPage {
                url: format!("u{i}"),
                width: None,
                height: None,
                encrypted: false,
            })
            .collect();
        let mut downloaded = HashMap::new();
        downloaded.insert(1, p1);
        downloaded.insert(2, p2);
        let progress = PageProgress {
            video_id: vm.id,
            page_models: &models,
            fetched: &fetched,
        };
        let cbz = dir.join("x.cbz");

        persist_page_progress_incremental(&progress, &downloaded, &HashSet::from([2]), &cbz, &db)
            .await
            .unwrap();
        let rows = page::Entity::find()
            .filter(page::Column::VideoId.eq(vm.id))
            .all(&db)
            .await
            .unwrap();
        let status_of = |pid: i32| rows.iter().find(|m| m.pid == pid).map(|m| m.download_status).unwrap();
        let ok = i64::from(PageStatus::from([STATUS_OK; 5]));
        assert_eq!(status_of(1), 0);
        assert_eq!(status_of(2), ok);
        assert_eq!(status_of(3), 0);

        persist_page_progress_incremental(&progress, &downloaded, &HashSet::from([1]), &cbz, &db)
            .await
            .unwrap();
        let rows = page::Entity::find()
            .filter(page::Column::VideoId.eq(vm.id))
            .all(&db)
            .await
            .unwrap();
        assert_eq!(rows.iter().find(|m| m.pid == 1).unwrap().download_status, ok);
        assert_eq!(rows.iter().find(|m| m.pid == 3).unwrap().download_status, 0);

        db.close().await.unwrap();
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn previous_cbz_marker_roundtrip_and_retry_selection() {
        let dir = temp_test_dir("prev-marker");
        let staging = dir.join(STAGING_ROOT_NAME).join("ep-marker");
        assert_eq!(read_previous_cbz_marker(&staging).await, None);

        let old = dir.join("旧作品名 SP12 2.cbz");
        let new = dir.join("新作品名 SP12 2 2.cbz");
        let old_str = old.to_string_lossy().to_string();
        let new_str = new.to_string_lossy().to_string();
        assert!(should_persist_previous_cbz(&old_str, &new));
        assert!(!should_persist_previous_cbz("   ", &new));
        assert!(!should_persist_previous_cbz(&new_str, &new));

        write_previous_cbz_marker(&staging, &old_str).await;
        assert_eq!(
            read_previous_cbz_marker(&staging).await.as_deref(),
            Some(old_str.as_str())
        );
        // 重试时 DB 中 path 已是新路径, marker 优先给出旧 CBZ 路径
        assert_eq!(
            resolve_previous_cbz_path(read_previous_cbz_marker(&staging).await, &new_str),
            old_str
        );

        // 空 markdown 文件降级为当前 path
        tokio::fs::write(staging.join(PREVIOUS_CBZ_MARKER_NAME), b"  \n")
            .await
            .unwrap();
        assert_eq!(read_previous_cbz_marker(&staging).await, None);
        assert_eq!(
            resolve_previous_cbz_path(read_previous_cbz_marker(&staging).await, &new_str),
            new_str
        );

        // 成功后删除标记
        write_previous_cbz_marker(&staging, &old_str).await;
        remove_previous_cbz_marker(&staging).await;
        assert_eq!(read_previous_cbz_marker(&staging).await, None);

        // cleanup_staging_dir 会连同标记一起清理
        write_previous_cbz_marker(&staging, &old_str).await;
        cleanup_staging_dir(&dir, "ep-marker").await;
        assert!(!staging.exists());
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn read_previous_cbz_marker_for_episode_reuses_marker() {
        let dir = temp_test_dir("prev-marker-ep");
        assert_eq!(read_previous_cbz_marker_for_episode(&dir, "8001").await, None);
        assert_eq!(read_previous_cbz_marker_for_episode(&dir, "").await, None);
        assert_eq!(read_previous_cbz_marker_for_episode(&dir, "   ").await, None);

        let staging = dir.join(STAGING_ROOT_NAME).join("8001");
        let old = dir.join("旧作品名 SP01 旧标题.cbz");
        let old_str = old.to_string_lossy().to_string();
        write_previous_cbz_marker(&staging, &old_str).await;
        assert_eq!(
            read_previous_cbz_marker_for_episode(&dir, "8001").await.as_deref(),
            Some(old_str.as_str())
        );

        // ep_id 与 staging 目录同样经过 filenamify
        let raw_ep_id = "8001/../x";
        let staging_special = dir.join(STAGING_ROOT_NAME).join(filenamify(raw_ep_id));
        write_previous_cbz_marker(&staging_special, &old_str).await;
        assert_eq!(
            read_previous_cbz_marker_for_episode(&dir, raw_ep_id).await.as_deref(),
            Some(old_str.as_str())
        );

        // 空 marker 内容返回 None
        tokio::fs::write(staging.join(PREVIOUS_CBZ_MARKER_NAME), b" \n")
            .await
            .unwrap();
        assert_eq!(read_previous_cbz_marker_for_episode(&dir, "8001").await, None);

        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    fn local_http_client() -> reqwest::Client {
        // 复用 Client::try_new 的 rustls provider 初始化(不触发 VersionedConfig/ARGS), 避免 Once 冲突
        let _ = crate::bilibili::Client::try_new().expect("init rustls crypto provider");
        reqwest::Client::builder().no_proxy().build().unwrap()
    }

    fn raw_http_response(status_line: &str, extra_headers: &str, body: &[u8]) -> Vec<u8> {
        let mut response = format!("HTTP/1.1 {status_line}\r\n{extra_headers}Connection: close\r\n\r\n").into_bytes();
        response.extend_from_slice(body);
        response
    }

    async fn spawn_raw_http_server(response: Vec<u8>) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0u8; 2048];
                let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut buf).await;
                let _ = tokio::io::AsyncWriteExt::write_all(&mut stream, &response).await;
                let _ = tokio::io::AsyncWriteExt::shutdown(&mut stream).await;
            }
        });
        (format!("http://{addr}/image"), handle)
    }

    async fn spawn_delayed_http_server(delay: Duration) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0u8; 2048];
                let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut buf).await;
                tokio::time::sleep(delay).await;
                let _ = tokio::io::AsyncWriteExt::write_all(
                    &mut stream,
                    b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx",
                )
                .await;
            }
        });
        (format!("http://{addr}/slow"), handle)
    }

    #[tokio::test]
    async fn fetch_image_bytes_enforces_limits_timeout_and_risk_classification() {
        let client = local_http_client();
        assert_eq!(MAX_IMAGE_BYTES, 128 * 1024 * 1024);
        assert_eq!(IMAGE_FETCH_TIMEOUT, Duration::from_secs(180));

        // Content-Length 超限
        let response = raw_http_response("200 OK", "Content-Length: 11\r\n", b"01234567890");
        let (url, _handle) = spawn_raw_http_server(response).await;
        let err = fetch_image_bytes_with_limits(&client, &url, 10, Duration::from_secs(5))
            .await
            .unwrap_err();
        let message = format!("{err:#}");
        assert!(message.contains("过大") && message.contains("/image"));

        // 无 Content-Length 的流式响应按累积字节数超限
        let chunked = raw_http_response(
            "200 OK",
            "Transfer-Encoding: chunked\r\n",
            b"b\r\n01234567890\r\n0\r\n\r\n",
        );
        let (url, _handle) = spawn_raw_http_server(chunked).await;
        let err = fetch_image_bytes_with_limits(&client, &url, 10, Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("过大"));

        // 正常读取与空响应
        let response = raw_http_response("200 OK", "Content-Length: 4\r\n", b"DATA");
        let (url, _handle) = spawn_raw_http_server(response).await;
        let bytes = fetch_image_bytes_with_limits(&client, &url, 4, Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(bytes, b"DATA");
        let response = raw_http_response("200 OK", "Content-Length: 0\r\n", b"");
        let (url, _handle) = spawn_raw_http_server(response).await;
        let err = fetch_image_bytes_with_limits(&client, &url, 4, Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("为空"));

        // 412 归类为风控错误且错误信息脱敏 query
        let response = raw_http_response("412 Precondition Failed", "Content-Length: 0\r\n", b"");
        let (url, _handle) = spawn_raw_http_server(response).await;
        let secret_url = format!("{url}?token=super-secret");
        let err = fetch_image_bytes_with_limits(&client, &secret_url, MAX_IMAGE_BYTES, Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(is_risk_control_error(&err));
        let rendered = format!("{err:#}");
        assert!(rendered.contains("/image"));
        assert!(!rendered.contains("super-secret"));

        // 总超时
        let (url, handle) = spawn_delayed_http_server(Duration::from_millis(500)).await;
        let err = fetch_image_bytes_with_limits(&client, &url, MAX_IMAGE_BYTES, Duration::from_millis(50))
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("超时"));
        handle.abort();
    }

    #[tokio::test]
    async fn ensure_series_cover_propagates_risk_and_ignores_other_errors() {
        let client = local_http_client();

        // 412 风控错误必须向上传播
        let dir = temp_test_dir("cover-risk");
        let response = raw_http_response("412 Precondition Failed", "Content-Length: 0\r\n", b"");
        let (url, _handle) = spawn_raw_http_server(response).await;
        let err = ensure_series_cover(&dir, &url, &client).await.unwrap_err();
        assert!(is_risk_control_error(&err));
        assert!(!dir.join("cover.jpg").exists());
        let _ = tokio::fs::remove_dir_all(&dir).await;

        // 普通 HTTP 错误忽略
        let dir = temp_test_dir("cover-500");
        let response = raw_http_response("500 Internal Server Error", "Content-Length: 3\r\n", b"err");
        let (url, _handle) = spawn_raw_http_server(response).await;
        ensure_series_cover(&dir, &url, &client).await.unwrap();
        assert!(!dir.join("cover.jpg").exists());
        let _ = tokio::fs::remove_dir_all(&dir).await;

        // 有效封面正常写盘
        let dir = temp_test_dir("cover-ok");
        let response = raw_http_response("200 OK", "Content-Length: 7\r\n", b"\xff\xd8\xff\xdbIMG");
        let (url, _handle) = spawn_raw_http_server(response).await;
        ensure_series_cover(&dir, &url, &client).await.unwrap();
        assert_eq!(
            tokio::fs::read(dir.join("cover.jpg")).await.unwrap(),
            b"\xff\xd8\xff\xdbIMG"
        );
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn replace_file_async_and_sync_overwrite_target() {
        let dir = temp_test_dir("replace");
        let from = dir.join("from.tmp");
        let to = dir.join("to.cbz");
        tokio::fs::write(&from, b"new").await.unwrap();
        tokio::fs::write(&to, b"old").await.unwrap();
        replace_file(&from, &to).await.unwrap();
        assert_eq!(tokio::fs::read(&to).await.unwrap(), b"new");
        assert!(!from.exists());

        let missing = dir.join("missing");
        assert!(replace_file(&missing, &to).await.is_err());
        assert_eq!(tokio::fs::read(&to).await.unwrap(), b"new");

        let from2 = dir.join("from2.tmp");
        tokio::fs::write(&from2, b"sync").await.unwrap();
        replace_file_sync(&from2, &to).unwrap();
        assert_eq!(tokio::fs::read(&to).await.unwrap(), b"sync");
        assert!(!from2.exists());
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}
