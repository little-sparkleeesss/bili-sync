use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::pin::Pin;

use anyhow::Result;
use bili_sync_entity::rule::Rule;
use bili_sync_entity::*;
use futures::Stream;
use sea_orm::ActiveValue::{Set, Unchanged};
use sea_orm::entity::prelude::*;
use sea_orm::sea_query::SimpleExpr;
use sea_orm::{ActiveModelTrait, DatabaseConnection};
use tracing::warn;

use crate::adapter::{_ActiveModel, VideoSource, VideoSourceEnum};
use crate::bilibili::manga::{
    MangaComic, MangaContext, comic_into_video_stream, episode_share_copy, fetch_comic_detail,
};
use crate::bilibili::{BiliClient, Credential, VideoInfo};
use crate::manga_download::CHAPTER_SUBTASK_OFFSET;
use crate::utils::status::{STATUS_OK, VideoStatus};

impl VideoSource for manga::Model {
    fn display_name(&self) -> Cow<'static, str> {
        format!("漫画「{}」", self.name).into()
    }

    fn filter_expr(&self) -> SimpleExpr {
        video::Column::MangaId.eq(self.id)
    }

    fn set_relation_id(&self, video_model: &mut video::ActiveModel) {
        video_model.manga_id = Set(Some(self.id));
    }

    fn path(&self) -> &Path {
        Path::new(self.path.as_str())
    }

    fn get_latest_row_at(&self) -> DateTime {
        self.latest_row_at
    }

    fn update_latest_row_at(&self, datetime: DateTime) -> _ActiveModel {
        _ActiveModel::Manga(manga::ActiveModel {
            id: Unchanged(self.id),
            latest_row_at: Set(datetime),
            ..Default::default()
        })
    }

    fn should_take(
        &self,
        _idx: usize,
        _release_datetime: &chrono::DateTime<chrono::Utc>,
        _latest_row_at: &chrono::DateTime<chrono::Utc>,
    ) -> bool {
        // 时间截断在流产出前已由 manga_incremental_ep_ids 完成, 这里恒放行避免二次截断漏收
        true
    }

    fn rule(&self) -> &Option<Rule> {
        &self.rule
    }

    fn filter_option(&self) -> &Option<Json> {
        &self.filter_option
    }

    async fn refresh<'a>(
        mut self,
        bili_client: &'a BiliClient,
        credential: &'a Credential,
        connection: &'a DatabaseConnection,
    ) -> Result<(
        VideoSourceEnum,
        Pin<Box<dyn Stream<Item = Result<VideoInfo>> + Send + 'a>>,
    )> {
        let manga_context = MangaContext::new(bili_client, credential);
        let comic = fetch_comic_detail(&self.comic_id.to_string(), &manga_context).await?;
        let (is_first_scan, latest_row_at) = manga_first_scan_and_latest(&self, connection).await?;
        refresh_manga_metadata(&mut self, &comic, connection).await?;
        let filter_ep_ids = manga_incremental_ep_ids(&comic, is_first_scan, latest_row_at);
        let video_stream = comic_into_video_stream(comic, Some(filter_ep_ids));
        Ok((self.into(), video_stream))
    }

    async fn delete_from_db(self, conn: &impl ConnectionTrait) -> Result<()> {
        self.delete(conn).await?;
        Ok(())
    }
}

/// 同步作品名与 DB 已有章节的元数据及锁定状态(不受增量时间截断影响).
pub(crate) async fn refresh_manga_metadata(
    source: &mut manga::Model,
    comic: &MangaComic,
    connection: &DatabaseConnection,
) -> Result<()> {
    if source.name != comic.title {
        manga::ActiveModel {
            id: Unchanged(source.id),
            name: Set(comic.title.clone()),
            ..Default::default()
        }
        .update(connection)
        .await?;
        source.name = comic.title.clone();
    }

    let existing = video::Entity::find()
        .filter(video::Column::MangaId.eq(source.id))
        .all(connection)
        .await?;
    let by_bvid = existing
        .into_iter()
        .map(|model| (model.bvid.clone(), model))
        .collect::<HashMap<_, _>>();

    for episode in &comic.episodes {
        let Some(model) = by_bvid.get(&episode.ep_id) else {
            continue;
        };
        let packed_ok = <[u32; 5]>::from(VideoStatus::from(model.download_status))[CHAPTER_SUBTASK_OFFSET] == STATUS_OK;
        let cbz_on_disk =
            packed_ok && !model.path.is_empty() && tokio::fs::try_exists(&model.path).await.unwrap_or(false);
        if packed_ok && !cbz_on_disk {
            // DB 记录为已打包但 CBZ 实际缺失(或 path 为空): 回退到未打包分支同步元数据.
            // 不重置 download_status / single_page, 避免挂载瞬时不可用导致全库重下.
            warn!(
                "漫画章节 {} 的 CBZ 文件缺失或路径为空, 按未打包章节同步元数据: {}",
                model.bvid, model.path
            );
        }
        let (name, episode_number) = episode_share_copy(&comic.title, episode);

        if cbz_on_disk {
            // 已落盘 CBZ 的章节保持 path / download_status 不变, 但 name 与 episode_number 需成对同步,
            // 避免上游重编号后二者不一致; 曾因 CBZ 暂时缺失/重锁被置 should_download=false 的章节
            // 在 CBZ 确认存在后恢复 should_download=true, 避免后续永远被跳过.
            if model.name != name
                || model.episode_number != episode_number
                || model.is_locked != episode.is_locked
                || !model.should_download
            {
                video::ActiveModel {
                    id: Unchanged(model.id),
                    name: Set(name),
                    episode_number: Set(episode_number),
                    is_locked: Set(episode.is_locked),
                    should_download: Set(true),
                    ..Default::default()
                }
                .update(connection)
                .await?;
            }
            continue;
        }

        let has_pubtime = episode.pubtime.timestamp() > 0;
        let pubtime = if has_pubtime {
            episode.pubtime.naive_utc()
        } else {
            model.pubtime
        };
        let cover = if !episode.cover.is_empty() {
            episode.cover.clone()
        } else {
            comic.cover.clone()
        };
        let upper_name = if !comic.author.is_empty() {
            comic.author.clone()
        } else {
            model.upper_name.clone()
        };
        let should_download = !episode.is_locked;

        if model.name == name
            && model.episode_number == episode_number
            && model.is_locked == episode.is_locked
            && model.should_download == should_download
            && model.intro == comic.intro
            && (cover.is_empty() || model.cover == cover)
            && model.upper_name == upper_name
            && (!has_pubtime || model.pubtime == pubtime)
        {
            continue;
        }

        video::ActiveModel {
            id: Unchanged(model.id),
            name: Set(name),
            episode_number: Set(episode_number),
            is_locked: Set(episode.is_locked),
            should_download: Set(should_download),
            intro: Set(comic.intro.clone()),
            cover: if cover.is_empty() {
                Unchanged(model.cover.clone())
            } else {
                Set(cover)
            },
            upper_name: Set(upper_name),
            pubtime: Set(pubtime),
            ..Default::default()
        }
        .update(connection)
        .await?;
    }
    Ok(())
}

/// 返回 (是否首次扫描, 源 latest_row_at 转 UTC).
/// DB 中没有任何该源章节记录, 或 latest_row_at 仍是初始值 1970 时视为首次扫描.
pub(crate) async fn manga_first_scan_and_latest(
    source: &manga::Model,
    connection: &DatabaseConnection,
) -> Result<(bool, chrono::DateTime<chrono::Utc>)> {
    let count = video::Entity::find()
        .filter(video::Column::MangaId.eq(source.id))
        .count(connection)
        .await?;
    let has_rows = count > 0;
    let latest = source.latest_row_at.and_utc();
    if !has_rows || latest.timestamp() == 0 {
        Ok((true, latest))
    } else {
        Ok((false, latest))
    }
}

/// 计算本轮增量收录的 ep_id 集合: 首次扫描为全部章节, 非首次取 pubtime >= latest_row_at_utc 的章节;
/// 使用 `>=` 避免与水位同秒发布的新章节被永久漏收(已入库章节由调用方按 bvid 去重);
/// 未知 pubtime(解析失败回退 UNIX_EPOCH 或非正时间)的章节始终放行, 避免增量漏收.
pub(crate) fn manga_incremental_ep_ids(
    comic: &MangaComic,
    is_first_scan: bool,
    latest_row_at_utc: chrono::DateTime<chrono::Utc>,
) -> HashSet<String> {
    if is_first_scan {
        return comic.all_episode_ids();
    }
    comic
        .episodes
        .iter()
        .filter(|episode| episode.pubtime >= latest_row_at_utc || episode.pubtime.timestamp() <= 0)
        .map(|episode| episode.ep_id.clone())
        .collect()
}

#[cfg(test)]
mod tests {
    use chrono::{TimeZone, Utc};
    use sea_orm::ActiveValue::Set;

    use super::*;
    use crate::bilibili::manga::MangaEpisode;
    use crate::database::{database_url, setup_database};
    use crate::utils::model::filter_unfilled_videos;

    fn episode(ep_id: &str, ord: f64, pubtime: chrono::DateTime<Utc>, is_locked: bool) -> MangaEpisode {
        MangaEpisode {
            ep_id: ep_id.to_string(),
            ord,
            title: format!("话{}", ep_id),
            short_title: String::new(),
            image_count: 5,
            is_locked,
            pubtime,
            cover: format!("https://example.com/{}.jpg", ep_id),
            extra: 0,
            ep_type: 0,
        }
    }

    fn comic(title: &str, episodes: Vec<MangaEpisode>) -> MangaComic {
        MangaComic {
            title: title.to_string(),
            author: "作者A".to_string(),
            intro: "作品简介".to_string(),
            cover: "https://example.com/comic.jpg".to_string(),
            is_finish: false,
            episodes,
        }
    }

    async fn setup_temp_db(test_name: &str) -> (std::path::PathBuf, DatabaseConnection) {
        let dir = std::env::temp_dir().join(format!(
            "bili-sync-manga-adapter-{test_name}-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let connection = setup_database(&database_url(&dir.join("test.sqlite"))).await.unwrap();
        (dir, connection)
    }

    async fn insert_manga_source(
        connection: &DatabaseConnection,
        name: &str,
        latest_row_at: chrono::NaiveDateTime,
    ) -> manga::Model {
        static TEST_COMIC_ID_SEQ: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(300000);
        let next_comic_id = TEST_COMIC_ID_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let result = manga::Entity::insert(manga::ActiveModel {
            comic_id: Set(next_comic_id),
            name: Set(name.to_string()),
            path: Set("/tmp/bili-sync-manga-adapter-test".to_string()),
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

    async fn insert_chapter(
        connection: &DatabaseConnection,
        source_id: i32,
        ep_id: &str,
        is_locked: bool,
        pubtime: chrono::DateTime<Utc>,
    ) -> video::Model {
        let result = video::Entity::insert(video::ActiveModel {
            manga_id: Set(Some(source_id)),
            bvid: Set(ep_id.to_string()),
            name: Set(format!("旧名 {}", ep_id)),
            intro: Set(String::new()),
            cover: Set(String::new()),
            upper_id: Set(0),
            upper_name: Set("旧作者".to_string()),
            upper_face: Set(String::new()),
            path: Set(String::new()),
            category: Set(2),
            ctime: Set(pubtime.naive_utc()),
            pubtime: Set(pubtime.naive_utc()),
            favtime: Set(pubtime.naive_utc()),
            download_status: Set(0),
            valid: Set(true),
            should_download: Set(!is_locked),
            is_locked: Set(is_locked),
            episode_number: Set(Some(1)),
            ..Default::default()
        })
        .exec(connection)
        .await
        .unwrap();
        video::Entity::find_by_id(result.last_insert_id)
            .one(connection)
            .await
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn incremental_ep_ids_and_first_scan_detection() {
        let (dir, db) = setup_temp_db("incremental").await;
        let t0 = Utc.with_ymd_and_hms(2026, 1, 10, 0, 0, 0).unwrap();
        let epoch = chrono::DateTime::<Utc>::from_timestamp(0, 0).unwrap();
        let negative = chrono::DateTime::<Utc>::from_timestamp(-1, 0).unwrap();
        let c = comic(
            "测试漫画",
            vec![
                episode("1001", 1.0, t0 - chrono::Duration::days(5), false),
                episode("1002", 2.0, t0, true),
                episode("1003", 3.0, t0 + chrono::Duration::days(2), false),
                episode("1004", 4.0, t0 + chrono::Duration::days(2), true),
                episode("1005", 5.0, epoch, true),
                episode("1006", 6.0, negative, true),
            ],
        );

        let first = manga_incremental_ep_ids(&c, true, t0);
        assert_eq!(first, c.all_episode_ids());

        let inc = manga_incremental_ep_ids(&c, false, t0);
        // 1001 早于水位排除; 1002 与水位同秒使用 >= 纳入, 避免同秒新章漏收;
        // 1005(epoch)/1006(负时间) 视为未知 pubtime 放行, 避免增量漏收
        assert_eq!(
            inc,
            HashSet::from([
                "1002".to_string(),
                "1003".to_string(),
                "1004".to_string(),
                "1005".to_string(),
                "1006".to_string(),
            ])
        );

        let source = insert_manga_source(&db, "测试漫画", t0.naive_utc()).await;
        assert!(manga_first_scan_and_latest(&source, &db).await.unwrap().0);

        insert_chapter(&db, source.id, "1001", false, t0 - chrono::Duration::days(5)).await;
        let (is_first, latest) = manga_first_scan_and_latest(&source, &db).await.unwrap();
        assert!(!is_first);
        assert_eq!(latest, t0);

        let epoch_source = insert_manga_source(&db, "初始时间源", epoch.naive_utc()).await;
        assert!(manga_first_scan_and_latest(&epoch_source, &db).await.unwrap().0);

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn refresh_manga_metadata_unlocks_unfilled_and_preserves_packaged() {
        let (dir, db) = setup_temp_db("metadata-unlock").await;
        let t_old = Utc.with_ymd_and_hms(2025, 5, 1, 12, 0, 0).unwrap();
        let t_latest = Utc.with_ymd_and_hms(2026, 1, 10, 0, 0, 0).unwrap();
        let mut source = insert_manga_source(&db, "旧作品名", t_latest.naive_utc()).await;

        // 1: 未锁定未填充; 2: 锁定未填充(旧 pubtime); 3: 仍锁定; 4: 已落盘完成
        insert_chapter(&db, source.id, "1", false, t_old).await;
        let locked = insert_chapter(&db, source.id, "2", true, t_old).await;
        insert_chapter(&db, source.id, "3", true, t_old).await;
        let packaged = insert_chapter(&db, source.id, "4", true, t_old).await;
        let cbz_path = dir.join("old.cbz").to_string_lossy().into_owned();
        tokio::fs::write(&cbz_path, b"cbz").await.unwrap();
        video::ActiveModel {
            id: Unchanged(packaged.id),
            name: Set("旧作品名 0003 旧名".to_string()),
            path: Set(cbz_path.clone()),
            download_status: Set(i64::from(VideoStatus::from([STATUS_OK; 5]))),
            should_download: Set(true),
            ..Default::default()
        }
        .update(&db)
        .await
        .unwrap();

        let c = comic(
            "新作品名",
            vec![
                episode("1", 1.0, t_old, false),
                episode("2", 2.0, t_old, false),
                episode("3", 3.0, t_old, true),
                episode("4", 99.0, t_old, true),
            ],
        );
        refresh_manga_metadata(&mut source, &c, &db).await.unwrap();

        assert_eq!(source.name, "新作品名");
        let db_source = manga::Entity::find_by_id(source.id).one(&db).await.unwrap().unwrap();
        assert_eq!(db_source.name, "新作品名");

        let unfilled = filter_unfilled_videos(source.filter_expr(), &db).await.unwrap();
        let unfilled_ids = unfilled.iter().map(|m| m.bvid.as_str()).collect::<HashSet<_>>();
        assert_eq!(unfilled_ids, HashSet::from(["1", "2"]));

        let unlocked = video::Entity::find_by_id(locked.id).one(&db).await.unwrap().unwrap();
        assert!(!unlocked.is_locked);
        assert!(unlocked.should_download);
        assert!(unlocked.single_page.is_none());
        assert_eq!(unlocked.download_status, 0);
        assert_eq!(unlocked.episode_number, Some(2));
        assert_eq!(unlocked.intro, "作品简介");
        assert_eq!(unlocked.upper_name, "作者A");
        assert_eq!(unlocked.pubtime, t_old.naive_utc());
        assert_eq!(unlocked.path, "");

        let packaged_after = video::Entity::find_by_id(packaged.id).one(&db).await.unwrap().unwrap();
        let (expected_name, expected_episode_number) = episode_share_copy("新作品名", &c.episodes[3]);
        assert_eq!(expected_episode_number, Some(99));
        assert!(packaged_after.is_locked);
        assert!(packaged_after.should_download);
        assert_eq!(packaged_after.episode_number, expected_episode_number);
        assert_eq!(packaged_after.path, cbz_path);
        assert_eq!(
            packaged_after.download_status,
            i64::from(VideoStatus::from([STATUS_OK; 5]))
        );
        assert_eq!(packaged_after.name, expected_name);

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn refresh_manga_metadata_repairs_packaged_should_download() {
        let (dir, db) = setup_temp_db("metadata-cbz-flag").await;
        let t_old = Utc.with_ymd_and_hms(2025, 5, 1, 12, 0, 0).unwrap();
        let t_latest = Utc.with_ymd_and_hms(2026, 1, 10, 0, 0, 0).unwrap();
        let mut source = insert_manga_source(&db, "旧作品名", t_latest.naive_utc()).await;

        let mut packaged = Vec::new();
        for (ep_id, is_locked, file_name) in [("6", true, "locked.cbz"), ("7", false, "unlocked.cbz")] {
            let row = insert_chapter(&db, source.id, ep_id, is_locked, t_old).await;
            let cbz_path = dir.join(file_name);
            tokio::fs::write(&cbz_path, b"cbz").await.unwrap();
            video::ActiveModel {
                id: Unchanged(row.id),
                path: Set(cbz_path.to_string_lossy().into_owned()),
                download_status: Set(i64::from(VideoStatus::from([STATUS_OK; 5]))),
                should_download: Set(false),
                ..Default::default()
            }
            .update(&db)
            .await
            .unwrap();
            packaged.push((row.id, cbz_path.to_string_lossy().into_owned()));
        }

        let c = comic(
            "新作品名",
            vec![episode("6", 6.0, t_old, true), episode("7", 7.0, t_old, false)],
        );
        refresh_manga_metadata(&mut source, &c, &db).await.unwrap();

        for (index, (id, cbz_path)) in packaged.iter().enumerate() {
            let after = video::Entity::find_by_id(*id).one(&db).await.unwrap().unwrap();
            assert!(
                after.should_download,
                "packaged cbz present should restore should_download for case {index}"
            );
            assert_eq!(after.path, *cbz_path);
            assert_eq!(after.download_status, i64::from(VideoStatus::from([STATUS_OK; 5])));
            let (expected_name, expected_episode_number) = episode_share_copy("新作品名", &c.episodes[index]);
            assert_eq!(after.name, expected_name);
            assert_eq!(after.episode_number, expected_episode_number);
            assert_eq!(after.is_locked, c.episodes[index].is_locked);
        }

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn refresh_manga_metadata_missing_cbz_falls_back_to_unpackaged_sync() {
        let (dir, db) = setup_temp_db("metadata-missing-cbz").await;
        let t_old = Utc.with_ymd_and_hms(2025, 5, 1, 12, 0, 0).unwrap();
        let t_new = Utc.with_ymd_and_hms(2025, 6, 1, 12, 0, 0).unwrap();
        let t_latest = Utc.with_ymd_and_hms(2026, 1, 10, 0, 0, 0).unwrap();
        let mut source = insert_manga_source(&db, "旧作品名", t_latest.naive_utc()).await;

        let missing = insert_chapter(&db, source.id, "5", true, t_old).await;
        let cbz_path = dir.join("deleted.cbz");
        tokio::fs::write(&cbz_path, b"cbz").await.unwrap();
        video::ActiveModel {
            id: Unchanged(missing.id),
            name: Set("旧作品名 0001 旧名 5".to_string()),
            path: Set(cbz_path.to_string_lossy().into_owned()),
            download_status: Set(i64::from(VideoStatus::from([STATUS_OK; 5]))),
            should_download: Set(false),
            intro: Set("旧简介".to_string()),
            cover: Set("https://example.com/old.jpg".to_string()),
            ..Default::default()
        }
        .update(&db)
        .await
        .unwrap();
        // 模拟外部删除已落盘 CBZ
        tokio::fs::remove_file(&cbz_path).await.unwrap();

        let mut c = comic("新作品名", vec![episode("5", 7.0, t_new, false)]);
        c.intro = "新作品简介".to_string();
        c.cover = "https://example.com/new-comic.jpg".to_string();
        c.author = "作者B".to_string();
        c.episodes[0].cover.clear();
        refresh_manga_metadata(&mut source, &c, &db).await.unwrap();

        let after = video::Entity::find_by_id(missing.id).one(&db).await.unwrap().unwrap();
        let (expected_name, expected_episode_number) = episode_share_copy("新作品名", &c.episodes[0]);
        assert_eq!(expected_episode_number, Some(7));
        assert_eq!(after.name, expected_name);
        assert_eq!(after.episode_number, Some(7));
        assert!(!after.is_locked);
        assert!(after.should_download);
        assert_eq!(after.intro, "新作品简介");
        assert_eq!(after.cover, "https://example.com/new-comic.jpg");
        assert_eq!(after.upper_name, "作者B");
        assert_eq!(after.pubtime, t_new.naive_utc());
        // 缺失 CBZ 不重置下载状态与路径, 避免瞬时挂载失败导致全库重下
        assert_eq!(after.path, cbz_path.to_string_lossy());
        assert_eq!(after.download_status, i64::from(VideoStatus::from([STATUS_OK; 5])));
        assert!(after.single_page.is_none());

        drop(db);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}
