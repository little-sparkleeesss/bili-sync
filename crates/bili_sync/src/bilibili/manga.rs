//! 哔哩哔哩漫画(manga.bilibili.com)接口封装.
//!
//! 作品详情 / 单话页面清单 / 页面下载地址三个接口的请求体需要站点 wasm 生成的 `m2`,
//! URL 需要 `ultra_sign`, 响应需要解密, 另外还必须携带站点构建产物里的
//! `x-bili-data-sn` 常量.算法本身是 Go wasm, 且会随站点构建漂移, 因此这里复用
//! 项目已有的"Node 子进程签名器"模式: 把 `scripts/manga-signer.cjs` 内嵌进二进制,
//! 首次使用时释放到 `CONFIG_DIR/tools/manga/`, 再用 Node 现场运行站点 wasm.
//!
//! 签名器以常驻进程池(`node manga-signer.cjs serve`, stdin/stdout NDJSON 协议)运行,
//! 进程内最多同时存活 `SIDECAR_CONCURRENCY` 个 worker.每次请求从池中独占借出一个 worker,
//! 用毕归还; 发生 IO 错误, 超时, EOF 或协议损坏时 kill 该 worker 并换全新 worker 重试一次.
//!
//! 漫画 URL 形如 <https://manga.bilibili.com/detail/mc25969>, 其中的 `25969` 即 `comic_id`.

use std::collections::HashSet;
use std::path::PathBuf;
use std::pin::Pin;
use std::process::Stdio;
use std::sync::OnceLock;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use chrono::{DateTime, FixedOffset, NaiveDateTime, TimeZone, Utc};
use futures::Stream;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::{Mutex, Semaphore, SemaphorePermit};
use tracing::{info, warn};

use super::{BiliClient, BiliError, Credential, VideoInfo};
use crate::config::CONFIG_DIR;

/// 内嵌的漫画签名 sidecar(Node + 站点 wasm).
const MANGA_SIGNER_JS: &str = include_str!("../../../../scripts/manga-signer.cjs");
/// sidecar 单次请求超时(含首次下载 wasm 的时间).
const SIDECAR_TIMEOUT_SECS: u64 = 300;
/// 常驻 worker 池容量(同时运行的签名器子进程上限).
const SIDECAR_CONCURRENCY: usize = 2;
/// 单个章节的页数上限, 用于防御远端 `image_count` 异常导致的超大分配与批量插库.
pub const MAX_PAGES_PER_CHAPTER: u32 = 2000;

static SIDECAR_SEMAPHORE: Semaphore = Semaphore::const_new(SIDECAR_CONCURRENCY);
/// 空闲 worker 池: 使用同步互斥锁, 临界区只做 push/pop/len, 绝不跨 `.await` 持锁.
static IDLE_WORKERS: OnceLock<std::sync::Mutex<Vec<Worker>>> = OnceLock::new();
/// 尚未补扣的限流令牌欠账(挂在进程级计数上, 即使 worker 因异常销毁也不会丢失欠账).
static PENDING_RATE_DEBT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// 签名器落盘互斥锁: 每次启动 sidecar 前校验文件与内嵌版本一致, 避免外部删除/损坏后永久失败.
static MANGA_SIGNER_LOCK: Mutex<()> = Mutex::const_new(());

fn idle_workers() -> &'static std::sync::Mutex<Vec<Worker>> {
    IDLE_WORKERS.get_or_init(|| std::sync::Mutex::new(Vec::new()))
}

/// 漫画签名器落盘目录(CONFIG_DIR/tools/manga/).
fn manga_tools_dir() -> PathBuf {
    CONFIG_DIR.join("tools").join("manga")
}

/// sidecar 的 wasm / sn 缓存目录(跨进程复用, 避免每次调用重新下载站点资源).
fn manga_cache_dir() -> PathBuf {
    manga_tools_dir().join("cache")
}

/// 漫画接口调用上下文: 固定使用任务快照凭据, 并复用同一个 BiliClient(同一限流器与代理解析).
#[derive(Clone, Copy)]
pub struct MangaContext<'a> {
    pub bili_client: &'a BiliClient,
    pub credential: &'a Credential,
}

impl<'a> MangaContext<'a> {
    pub fn new(bili_client: &'a BiliClient, credential: &'a Credential) -> Self {
        Self {
            bili_client,
            credential,
        }
    }
}

/// 确保签名器与内嵌版本一致(缺失或内容不符时重新释放, 先写临时文件再原子替换).
async fn ensure_manga_signer() -> Result<PathBuf> {
    let _guard = MANGA_SIGNER_LOCK.lock().await;
    let dir = manga_tools_dir();
    tokio::fs::create_dir_all(&dir)
        .await
        .context("创建漫画签名器目录失败")?;
    let path = dir.join("manga-signer.cjs");
    let up_to_date = match tokio::fs::read(&path).await {
        Ok(existing) => existing == MANGA_SIGNER_JS.as_bytes(),
        Err(_) => false,
    };
    if !up_to_date {
        // 临时文件名带随机后缀, 避免多实例或异常残留时互相覆盖
        let temp = dir.join(format!(
            "manga-signer.cjs.{}.{}.tmp",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        let write_result = async {
            let mut file = tokio::fs::File::create(&temp)
                .await
                .with_context(|| format!("创建漫画签名器失败: {}", temp.display()))?;
            file.write_all(MANGA_SIGNER_JS.as_bytes())
                .await
                .context("写入漫画签名器失败")?;
            file.flush().await.context("刷新漫画签名器失败")?;
            Ok::<(), anyhow::Error>(())
        }
        .await;
        if let Err(error) = write_result {
            let _ = tokio::fs::remove_file(&temp).await;
            return Err(error);
        }
        #[cfg(windows)]
        let rename_result = match tokio::fs::rename(&temp, &path).await {
            Ok(()) => Ok(()),
            Err(_) => {
                // Windows 上 rename 可能因目标已存在而失败, 兜底先删再 rename
                let _ = tokio::fs::remove_file(&path).await;
                tokio::fs::rename(&temp, &path).await
            }
        };
        #[cfg(not(windows))]
        let rename_result = tokio::fs::rename(&temp, &path).await;
        if let Err(error) = rename_result {
            let _ = tokio::fs::remove_file(&temp).await;
            return Err(error).with_context(|| format!("替换漫画签名器失败: {}", path.display()));
        }
    }
    Ok(path)
}

/// 查找 Node.js 运行时: 优先 BILI_SYNC_MANGA_NODE, 其次 CONFIG_DIR 下的 bin/tools, 最后系统 PATH.
fn find_manga_node() -> Option<PathBuf> {
    let node_name = if cfg!(windows) { "node.exe" } else { "node" };
    if let Ok(configured) = std::env::var("BILI_SYNC_MANGA_NODE") {
        let path = PathBuf::from(configured);
        if path.is_file() {
            return Some(path);
        }
        let candidate = if path.is_dir() { path.join(node_name) } else { path };
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    let local_candidates = [
        CONFIG_DIR.join("bin").join(node_name),
        CONFIG_DIR.join("tools").join(node_name),
        manga_tools_dir().join(node_name),
    ];
    if let Some(path) = local_candidates.into_iter().find(|path| path.is_file()) {
        return Some(path);
    }
    #[cfg(windows)]
    {
        let candidates = [
            PathBuf::from(r"C:\Program Files\nodejs\node.exe"),
            PathBuf::from(r"C:\Program Files (x86)\nodejs\node.exe"),
        ];
        if let Some(path) = candidates.into_iter().find(|path| path.is_file()) {
            return Some(path);
        }
    }
    std::env::var_os("PATH").and_then(|paths| {
        std::env::split_paths(&paths)
            .map(|dir| dir.join(node_name))
            .find(|path| path.is_file())
    })
}

/// 把当前 B 站凭证拼成 Cookie 头(漫画接口按站点要求需要登录态).
fn cookie_header(credential: &Credential) -> String {
    let mut parts = Vec::new();
    for (name, value) in [
        ("SESSDATA", credential.sessdata.as_str()),
        ("bili_jct", credential.bili_jct.as_str()),
        ("buvid3", credential.buvid3.as_str()),
        ("DedeUserID", credential.dedeuserid.as_str()),
    ] {
        if !value.is_empty() {
            parts.push(format!("{name}={value}"));
        }
    }
    parts.join("; ")
}

/// 独占式常驻 worker: 借出期间由单一调用方独占持有, 无需内部锁也不会死锁.
///
/// 若未被归还到 `IDLE_WORKERS` 就离开作用域(超时取消, panic 展开, IO 损坏等),
/// Drop 会通过 `start_kill` 同步发出非阻塞 kill(配合 `kill_on_drop(true)` 兜底回收子进程).
struct Worker {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    next_id: u64,
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

impl Worker {
    async fn spawn() -> Result<Self> {
        let signer = ensure_manga_signer().await?;
        let node = find_manga_node().ok_or_else(|| {
            anyhow!(
                "未找到 Node.js 运行时: 哔哩哔哩漫画接口的签名/解密依赖站点 wasm, 需要 Node.js 执行签名器. 请安装 Node.js, 或通过环境变量 BILI_SYNC_MANGA_NODE 指定 node 路径"
            )
        })?;
        let mut cmd = Command::new(&node);
        cmd.arg(&signer).arg("serve");
        // 签名器会在沙箱中运行站点脚本, 清理继承环境, 尤其不能保留 NODE_OPTIONS(防止 preload 注入).
        cmd.env_clear();
        for key in [
            "PATH",
            "TMPDIR",
            "TMP",
            "TEMP",
            "SSL_CERT_FILE",
            "SSL_CERT_DIR",
            "SystemRoot",
            "WINDIR",
            "COMSPEC",
        ] {
            if let Some(value) = std::env::var_os(key) {
                cmd.env(key, value);
            }
        }
        cmd.env("MANGA_CACHE", manga_cache_dir());
        cmd.env("MANGA_QUIET", "1");
        // stderr 必须为 null: 若用 piped 而无人消费, 常驻进程 stderr 缓冲写满后会阻塞挂死.
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        #[cfg(windows)]
        cmd.creation_flags(0x0800_0000); // CREATE_NO_WINDOW, 避免后台常驻进程弹出黑框

        let mut child = cmd.spawn().context("启动漫画签名器常驻进程失败")?;
        let stdin = child.stdin.take().ok_or_else(|| anyhow!("无法获取漫画签名器 stdin"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| anyhow!("无法获取漫画签名器 stdout"))?;
        Ok(Self {
            child,
            stdin,
            stdout: BufReader::new(stdout),
            next_id: 1,
        })
    }
}

/// 可放入空闲池的 worker 抽象(便于单测使用假 worker 验证池上限与许可释放顺序).
trait PoolItem {
    fn is_alive(&mut self) -> bool;
    fn kill(&mut self);
}

impl PoolItem for Worker {
    fn is_alive(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
    }

    fn kill(&mut self) {
        let _ = self.child.start_kill();
    }
}

/// worker 池的 RAII guard: 同时持有 worker 与并发许可.
///
/// 所有退出路径(正常返回、`?` 提前返回、panic 展开、future 取消)都会在 `Drop::drop` 中
/// 先把健康 worker 归还 `IDLE_WORKERS`, 随后字段 `_permit` 才 drop 释放许可, 消除"许可已释放
/// 但 worker 尚未入池"导致新调用方重复新建进程的窗口.
struct PoolGuard<'a, T: PoolItem> {
    // 字段声明顺序很关键: Drop::drop 执行完后按声明顺序 drop 字段,
    // worker 先于 _permit 释放, 保证未入池(死亡/池满)时也是先 kill 子进程再释放许可.
    worker: Option<T>,
    _permit: Option<SemaphorePermit<'a>>,
    pool: &'a std::sync::Mutex<Vec<T>>,
    capacity: usize,
}

impl<'a, T: PoolItem> PoolGuard<'a, T> {
    fn new(worker: T, permit: SemaphorePermit<'a>, pool: &'a std::sync::Mutex<Vec<T>>, capacity: usize) -> Self {
        Self {
            worker: Some(worker),
            _permit: Some(permit),
            pool,
            capacity,
        }
    }

    fn worker_mut(&mut self) -> &mut T {
        self.worker.as_mut().expect("pool guard always holds a worker")
    }

    /// 丢弃已损坏/超时的 worker: kill 后不归还池中, 许可仍由 guard 统一释放.
    fn discard(&mut self) {
        if let Some(mut worker) = self.worker.take() {
            worker.kill();
        }
    }
}

impl<T: PoolItem> Drop for PoolGuard<'_, T> {
    fn drop(&mut self) {
        // 未入池(已死亡或池满)时 worker 在 if 块结束时 drop: Worker::Drop 会 start_kill,
        // 随后字段 _permit 才 drop 释放许可.
        if let Some(mut worker) = self.worker.take()
            && worker.is_alive()
        {
            let mut idle = self.pool.lock().unwrap_or_else(|error| error.into_inner());
            if idle.len() < self.capacity {
                idle.push(worker);
            }
        }
    }
}

/// 可重试一次的 worker 进程级错误(启动失败, IO 失败, 超时, EOF, 响应协议损坏等).
#[derive(Debug, thiserror::Error)]
#[error("漫画签名器进程异常: {0}")]
struct WorkerIoError(String);

fn worker_io_err(message: impl Into<String>) -> anyhow::Error {
    anyhow!(WorkerIoError(message.into()))
}

/// 隐藏文本中 URL 的 userinfo(例如代理地址里的账号密码), 并去掉 query 参数中的 token.
fn sanitize_error_text(text: &str) -> String {
    static CREDENTIAL_RE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"(?i)([a-z][a-z0-9+.-]*://)[^/@\s]+@").expect("valid url regex")
    });
    static QUERY_RE: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| regex::Regex::new(r#"\?[^\s"')\]]+"#).expect("valid query regex"));
    let text = CREDENTIAL_RE.replace_all(text.trim(), "${1}***@");
    let text = QUERY_RE.replace_all(&text, "?...").into_owned();
    const MAX_CHARS: usize = 300;
    if text.chars().count() > MAX_CHARS {
        let head: String = text.chars().take(MAX_CHARS).collect();
        format!("{head}...")
    } else {
        text
    }
}

/// 把风控信号映射为共享的 `BiliError`:
/// 只有显式 `[risk-control]` 标记, HTTP 412, B 站风控业务码 -352 / -412 才算账号级风控(中止整轮);
/// CDN / 静态资源的 403(token 过期等)与 429(单链接限流)按普通页面失败返回 `None`, 由章节重试计数收敛.
fn classify_risk_control_error(text: &str) -> Option<BiliError> {
    static HTTP_412_RE: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| regex::Regex::new(r"HTTP\s+412\b").expect("valid http status regex"));
    static CODE_RE: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| regex::Regex::new(r"code[=:\s]+(-352|-412)\b").expect("valid error code regex"));
    if text.contains("[risk-control]") || HTTP_412_RE.is_match(text) || CODE_RE.is_match(text) {
        return Some(BiliError::RiskControlOccurred(text.to_string()));
    }
    None
}

fn risk_control_anyhow(message: &str, context_desc: &str) -> anyhow::Error {
    let clean = sanitize_error_text(message);
    anyhow!(BiliError::RiskControlOccurred(clean.clone())).context(format!("{context_desc}: {clean}"))
}

/// 组装一条 NDJSON 请求(凭据与代理只通过 stdin 管道传递, 不进命令行或环境变量).
fn build_request_line(
    id: u64,
    command: &str,
    args: &Value,
    credential: &Credential,
    proxy: Option<&str>,
    no_proxy: Option<&str>,
) -> Result<String> {
    let args = match args {
        Value::Null => json!({}),
        Value::Object(_) => args.clone(),
        _ => bail!("漫画签名器参数必须是 JSON 对象"),
    };
    let mut envelope = serde_json::Map::new();
    envelope.insert("id".to_string(), json!(id));
    envelope.insert("cmd".to_string(), json!(command));
    envelope.insert("args".to_string(), args);
    let cookie = cookie_header(credential);
    // 四个会话字段始终显式下发(空值为 ""): sidecar 只覆盖"存在且为 string"的字段,
    // 省略会让常驻 worker 保留上一次请求的 cookie/buvid3/proxy/no_proxy.
    envelope.insert("cookie".to_string(), Value::String(cookie));
    envelope.insert("buvid3".to_string(), Value::String(credential.buvid3.clone()));
    envelope.insert("proxy".to_string(), Value::String(proxy.unwrap_or("").to_string()));
    envelope.insert(
        "no_proxy".to_string(),
        Value::String(no_proxy.unwrap_or("").to_string()),
    );
    Ok(Value::Object(envelope).to_string())
}

/// 在单个 worker 上执行一次 NDJSON 请求.
///
async fn execute_on_worker(
    worker: &mut Worker,
    command: &str,
    args: &Value,
    context: &MangaContext<'_>,
) -> Result<Value> {
    // 先原子取走上次响应欠下的限流令牌并还清(与预扣的 1 个合并为欠账 + 1 次), 避免与其它并发 worker 重复记账.
    let debt = PENDING_RATE_DEBT.swap(0, std::sync::atomic::Ordering::AcqRel);
    for _ in 0..debt.saturating_add(1) {
        context.bili_client.wait_rate_limit().await;
    }

    let id = worker.next_id;
    worker.next_id = worker.next_id.wrapping_add(1).max(1);
    let proxy = effective_proxy_env();
    let no_proxy = effective_no_proxy_env();
    let mut line = build_request_line(
        id,
        command,
        args,
        context.credential,
        proxy.as_deref(),
        no_proxy.as_deref(),
    )
    .map_err(|error| anyhow!("{error:#}"))?;
    line.push('\n');

    let exchange = async {
        worker.stdin.write_all(line.as_bytes()).await?;
        worker.stdin.flush().await?;
        let mut response_line = String::new();
        let read = worker.stdout.read_line(&mut response_line).await?;
        if read == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "签名器 stdout 提前关闭(EOF)",
            ));
        }
        Ok::<String, std::io::Error>(response_line)
    };
    let response_line = tokio::time::timeout(Duration::from_secs(SIDECAR_TIMEOUT_SECS), exchange)
        .await
        .map_err(|_| worker_io_err(format!("命令 {command} 执行超时({SIDECAR_TIMEOUT_SECS}s)")))?
        .map_err(|error| worker_io_err(format!("命令 {command} 管道通信失败: {error}")))?;

    let resp: Value = serde_json::from_str(response_line.trim())
        .map_err(|error| worker_io_err(format!("签名器输出不是合法 JSON: {error}")))?;
    let resp_id = resp.get("id").and_then(Value::as_u64);
    if resp_id != Some(id) {
        return Err(worker_io_err(format!(
            "签名器响应 id 不匹配(期望 {id}, 实际 {})",
            resp_id.map_or_else(|| "非整数".to_string(), |v| v.to_string())
        )));
    }
    if !resp.get("ok").is_some_and(Value::is_boolean) {
        return Err(worker_io_err("签名器响应缺少布尔型 ok 字段"));
    }
    // 即便本次业务失败, 已发出的 API 请求数仍要记账到下次派发前补扣.
    let api_calls = resp.get("api_calls").and_then(Value::as_u64).unwrap_or(1);
    PENDING_RATE_DEBT.fetch_add(api_calls.saturating_sub(1), std::sync::atomic::Ordering::AcqRel);

    if resp["ok"].as_bool() != Some(true) {
        let message = resp.get("error").and_then(Value::as_str).unwrap_or("未知错误");
        if classify_risk_control_error(message).is_some() {
            return Err(risk_control_anyhow(message, "漫画签名器触发风控"));
        }
        bail!("漫画签名器执行 {command} 失败: {}", sanitize_error_text(message));
    }

    Ok(resp.get("result").cloned().unwrap_or(Value::Null))
}

/// 通过常驻 worker 池执行签名器命令.
///
/// 只有进程级 IO / 超时 / 协议错误(`WorkerIoError`)会换全新 worker 重试一次;
/// `ok: false` 的业务错误与风控错误直接返回, 不重试.
async fn run_sidecar(command: &str, args: Value, context: &MangaContext<'_>) -> Result<Value> {
    let mut last_io_error: Option<anyhow::Error> = None;
    for attempt in 0..2 {
        match run_sidecar_once(command, &args, context).await {
            Ok(value) => return Ok(value),
            Err(error) => {
                if error.downcast_ref::<WorkerIoError>().is_none() {
                    return Err(error);
                }
                warn!(
                    "漫画签名器调用异常(第 {} 次), 准备{}: {error:#}",
                    attempt + 1,
                    if attempt == 0 {
                        "更换新进程重试"
                    } else {
                        "放弃"
                    }
                );
                last_io_error = Some(error);
            }
        }
    }
    Err(last_io_error.unwrap_or_else(|| worker_io_err("签名器重试耗尽")))
}

async fn run_sidecar_once(command: &str, args: &Value, context: &MangaContext<'_>) -> Result<Value> {
    // 先拿并发许可再取 worker 和扣限流令牌, 避免排队任务提前占着令牌.
    let permit = SIDECAR_SEMAPHORE
        .acquire()
        .await
        .map_err(|_| anyhow!("漫画签名器并发控制已关闭"))?;
    let mut worker = {
        let mut idle = idle_workers().lock().unwrap_or_else(|error| error.into_inner());
        idle.pop()
    };
    if worker.as_mut().is_some_and(|w| !w.is_alive()) {
        worker = None;
    }
    let worker = match worker {
        Some(worker) => worker,
        None => Worker::spawn()
            .await
            .map_err(|error| worker_io_err(format!("启动签名器失败: {error:#}")))?,
    };

    // RAII guard 保证任何退出路径(正常返回, 提前返回, panic 展开, future 取消)都先归还 worker 再释放 permit.
    let mut guard = PoolGuard::new(worker, permit, idle_workers(), SIDECAR_CONCURRENCY);
    match execute_on_worker(guard.worker_mut(), command, args, context).await {
        Ok(value) => Ok(value),
        Err(error) => {
            if error.downcast_ref::<WorkerIoError>().is_some() {
                // 进程级异常(超时/IO/EOF/协议损坏): kill 且不推回池, 由 run_sidecar 换新 worker 重试一次.
                guard.discard();
            }
            Err(error)
        }
    }
}

/// 确定传给签名器的代理地址: 优先 `MANGA_PROXY`, 未设置时复用常见的 HTTP(S)/ALL 代理环境变量.
///
/// 签名器的 `proxyAgent` 只支持 HTTP CONNECT(http/https); 当 `ALL_PROXY` 指向 SOCKS 代理
/// (例如 `ALL_PROXY=socks5://...`)时跳过该值继续找 HTTP(S) 代理, 避免泄露直连或报错.
pub(crate) fn effective_proxy_env() -> Option<String> {
    [
        "MANGA_PROXY",
        "HTTPS_PROXY",
        "https_proxy",
        "ALL_PROXY",
        "all_proxy",
        "HTTP_PROXY",
        "http_proxy",
    ]
    .into_iter()
    .filter_map(|key| std::env::var(key).ok())
    .map(|value| normalize_proxy_candidate(&value))
    .find(|value| !value.is_empty())
}

fn normalize_proxy_candidate(raw: &str) -> String {
    let value = raw.trim();
    if value.is_empty() || !is_http_proxy_url(value) {
        return String::new();
    }
    normalize_http_proxy_url(value)
}

/// 把未写 scheme 的 `host:port` 补成 `http://host:port`:
/// sidecar 用 WHATWG `new URL` 解析代理, 裸 `127.0.0.1:7890` 会被拒绝; 规范化后 Rust 与 sidecar 行为一致.
fn normalize_http_proxy_url(value: &str) -> String {
    if value.contains("://") {
        value.to_string()
    } else {
        format!("http://{value}")
    }
}

fn is_http_proxy_url(value: &str) -> bool {
    match value.split_once("://") {
        Some((scheme, rest)) => {
            (scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")) && !rest.trim().is_empty()
        }
        // 未写 scheme 的 `host:port` 视为 HTTP 代理(与 curl / reqwest 行为一致), 由 normalize_http_proxy_url 补全
        None => true,
    }
}

/// 传给签名器的代理排除列表: 优先 `MANGA_NO_PROXY`, 否则复用标准的 `NO_PROXY/no_proxy`.
pub(crate) fn effective_no_proxy_env() -> Option<String> {
    ["MANGA_NO_PROXY", "NO_PROXY", "no_proxy"]
        .into_iter()
        .filter_map(|key| std::env::var(key).ok())
        .map(|value| value.trim().to_string())
        .find(|value| !value.is_empty())
}

/// B 漫一话(章节).
#[derive(Debug, Clone)]
pub struct MangaEpisode {
    pub ep_id: String,
    pub ord: f64,
    pub title: String,
    pub short_title: String,
    pub image_count: u32,
    pub is_locked: bool,
    pub pubtime: DateTime<Utc>,
    pub cover: String,
    /// `extra != 0` 或 `type != 0` 时视为特典
    pub extra: i64,
    pub ep_type: i64,
}

impl MangaEpisode {
    /// 特典 / 番外 / 公告这类不属于正篇的话.
    ///
    /// `ord < 1`(如贺图/公告 ord 为 0 或 0.4), `extra != 0` 或 `ep_type != 0` 对齐上游原版;
    /// 另外对 `ord` 为小数的章节(如 37.5)不归入正篇, 避免 `round` 后与真正的第 38 话重号.
    pub fn is_special(&self) -> bool {
        self.ord < 1.0 || self.ord.fract() != 0.0 || self.extra != 0 || self.ep_type != 0
    }

    /// 正篇集序(特典返回 None).
    pub fn episode_number(&self) -> Option<i32> {
        if self.is_special() || !self.ord.is_finite() || self.ord < 1.0 || self.ord > i32::MAX as f64 {
            return None;
        }
        Some(self.ord.round() as i32)
    }

    /// 展示用标题: 优先非空 `title`, 其次非空 `short_title`, 回退 `第{n}话` 或 `特典`.
    pub fn display_title(&self) -> String {
        let title = self.title.trim();
        if !title.is_empty() {
            return title.to_string();
        }
        let short = self.short_title.trim();
        if !short.is_empty() {
            return short.to_string();
        }
        match self.episode_number() {
            Some(number) => format!("第{number}话"),
            None => "特典".to_string(),
        }
    }
}

/// B 漫作品详情(只保留同步需要的字段).
#[derive(Debug, Clone)]
pub struct MangaComic {
    pub title: String,
    pub author: String,
    pub intro: String,
    pub cover: String,
    pub is_finish: bool,
    pub episodes: Vec<MangaEpisode>,
}

impl MangaComic {
    /// 作品全部章节 ID(含锁定章节).
    ///
    /// 全量同步差集必须包含锁定章节: 已下载章节可能因会员到期重新变为锁定,
    /// 若按可下载章节做差集会把本地记录误删.
    pub fn all_episode_ids(&self) -> HashSet<String> {
        self.episodes.iter().map(|episode| episode.ep_id.clone()).collect()
    }
}

/// B 漫一页.
#[derive(Debug, Clone)]
pub struct MangaPage {
    pub url: String,
    pub width: Option<u32>,
    pub height: Option<u32>,
    /// ImageToken 的 `hit_encrpyt`: 这一页是"加密原图", 下下来的字节是 DRM 载荷,
    /// 必须交给 sidecar 用站点 wasm 还原(见 `fetch_page_images`).
    pub encrypted: bool,
}

/// 从链接 / 分享文案 / 纯数字里解析 `comic_id`.
///
/// 支持 `https://manga.bilibili.com/detail/mc25969`, `mc25969`, `mc/25969`, `25969` 等形式,
/// 文本中前面出现不含数字的 `mc` 时会继续向后查找后续 `mc<digits>`.
pub fn normalize_comic_id(raw: &str) -> String {
    let text = raw.trim();
    if text.is_empty() {
        return String::new();
    }
    if text.chars().all(|ch| ch.is_ascii_digit()) {
        return text.to_string();
    }
    let lower = text.to_ascii_lowercase();
    let mut search_from = 0;
    while let Some(offset) = lower[search_from..].find("mc") {
        let index = search_from + offset;
        let rest = &lower[index + 2..];
        let rest = rest.strip_prefix('/').unwrap_or(rest);
        let digits: String = rest.chars().take_while(|ch| ch.is_ascii_digit()).collect();
        if !digits.is_empty() {
            return digits;
        }
        search_from = index + 2;
    }
    String::new()
}

/// 解析远端 JSON 中的无符号整数, 超出 u32 范围或非法值一律视为缺失, 避免 unchecked as 回绕.
fn json_u32(value: &Value) -> Option<u32> {
    value.as_u64().and_then(|value| u32::try_from(value).ok())
}

/// 章节 id 既可能是整数也可能是数字字符串; 解析失败时返回 None 由调用方报错.
fn parse_episode_id(value: &Value) -> Option<i64> {
    match value {
        Value::Number(number) => number.as_i64(),
        Value::String(text) => text.trim().parse::<i64>().ok(),
        _ => None,
    }
}

/// 布尔字段兼容: 布尔优先; 若接口返回数字则 `!= 0`; 其余回退 `default`.
fn json_bool(value: &Value, default: bool) -> bool {
    if let Some(b) = value.as_bool() {
        b
    } else if let Some(n) = value.as_i64() {
        n != 0
    } else {
        default
    }
}

/// 浮点字段兼容: JSON 数字或数字字符串; 非有限值(NaN/Inf)视为缺失.
fn json_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Number(number) => number.as_f64(),
        Value::String(text) => text.trim().parse::<f64>().ok().filter(|value| value.is_finite()),
        _ => None,
    }
}

/// 整数字段兼容: JSON 数字或数字字符串.
fn json_i64(value: &Value) -> Option<i64> {
    match value {
        Value::Number(number) => number.as_i64(),
        Value::String(text) => text.trim().parse::<i64>().ok(),
        _ => None,
    }
}

fn parse_pubtime(raw: &str) -> Option<DateTime<Utc>> {
    let raw = raw.trim();
    if raw.is_empty() {
        return None;
    }
    // 首选: 站点返回 "2026-09-07 12:01:01"(北京时间, 无时区)
    if let Ok(naive) = NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S") {
        let beijing = FixedOffset::east_opt(8 * 3600).expect("valid beijing offset");
        if let Some(dt) = beijing.from_local_datetime(&naive).single() {
            return Some(dt.with_timezone(&Utc));
        }
    }
    // 兼容 RFC3339(带时区偏移或 Z)
    if let Ok(dt) = DateTime::parse_from_rfc3339(raw) {
        return Some(dt.with_timezone(&Utc));
    }
    // 兼容纯数字 Unix 时间戳: 10 位秒或 13 位毫秒
    if raw.bytes().all(|byte| byte.is_ascii_digit()) {
        match raw.len() {
            10 => {
                if let Ok(seconds) = raw.parse::<i64>() {
                    return DateTime::from_timestamp(seconds, 0);
                }
            }
            13 => {
                if let Ok(millis) = raw.parse::<i64>() {
                    return DateTime::from_timestamp_millis(millis);
                }
            }
            _ => {}
        }
    }
    None
}

/// 解析章节发布时间; 缺失或非法时回退到稳定的 UNIX_EPOCH 哨兵值(绝不用 `Utc::now()`, 避免推高 `latest_row_at`).
fn resolve_pubtime(raw: &str, comic_id: &str, ep_id: i64) -> DateTime<Utc> {
    parse_pubtime(raw).unwrap_or_else(|| {
        warn!(
            "漫画 {} 章节 {} 缺少有效的 pub_time, 回退为 1970-01-01",
            comic_id, ep_id
        );
        DateTime::<Utc>::UNIX_EPOCH
    })
}

fn first_non_empty(values: &[&str]) -> String {
    values
        .iter()
        .map(|value| value.trim())
        .find(|value| !value.is_empty())
        .unwrap_or_default()
        .to_string()
}

/// 接口偶尔给出 `http://` 的封面地址, 升级为 https, 避免 HTTPS 部署下被浏览器按混合内容拦截.
fn normalize_cover_url(url: String) -> String {
    if let Some(rest) = url.strip_prefix("http://") {
        return format!("https://{rest}");
    }
    url
}

/// 纯函数: 解析 `comic-detail` 的 `result` JSON(兼容直接返回作品对象或包一层 `data` 对象).
fn parse_comic_detail_value(result: &Value, comic_id: &str) -> Result<MangaComic> {
    let data = match result.get("data").filter(|value| value.is_object()) {
        Some(inner) => inner,
        None => result,
    };
    if !data.is_object() {
        bail!("漫画 {comic_id} 详情为空或格式异常");
    }
    let title = data["title"].as_str().unwrap_or_default().trim().to_string();
    if title.is_empty() {
        bail!("漫画 {comic_id} 详情缺少标题(可能是 comic_id 不存在或无权限)");
    }
    let author = data["author_name"]
        .as_array()
        .map(|authors| {
            authors
                .iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .collect::<Vec<_>>()
                .join("、")
        })
        .unwrap_or_default();
    let cover = normalize_cover_url(first_non_empty(&[
        data["vertical_cover"].as_str().unwrap_or_default(),
        data["horizontal_cover"].as_str().unwrap_or_default(),
        data["square_cover"].as_str().unwrap_or_default(),
    ]));
    let intro = first_non_empty(&[
        data["evaluate"].as_str().unwrap_or_default(),
        data["classic_lines"].as_str().unwrap_or_default(),
    ]);

    let raw_episodes = data["ep_list"]
        .as_array()
        .filter(|list| !list.is_empty())
        .ok_or_else(|| anyhow!("漫画 {comic_id} 详情未返回任何章节(接口改版或漫画暂时不可用)"))?;
    let mut episodes = Vec::with_capacity(raw_episodes.len());
    for item in raw_episodes {
        // 部分章节解析失败时不能静默跳过: 全量同步用它做差集, 误漏会导致本地章节被误删
        let ep_id = parse_episode_id(&item["id"])
            .ok_or_else(|| anyhow!("漫画 {comic_id} 详情中存在缺少有效 id 的章节(接口格式异常)"))?;
        let pubtime = resolve_pubtime(item["pub_time"].as_str().unwrap_or_default(), comic_id, ep_id);
        episodes.push(MangaEpisode {
            ep_id: ep_id.to_string(),
            ord: json_f64(&item["ord"]).unwrap_or_default(),
            title: item["title"].as_str().unwrap_or_default().to_string(),
            short_title: item["short_title"].as_str().unwrap_or_default().to_string(),
            image_count: json_u32(&item["image_count"]).unwrap_or_default(),
            is_locked: json_bool(&item["is_locked"], false),
            pubtime,
            cover: normalize_cover_url(item["cover"].as_str().unwrap_or_default().to_string()),
            extra: json_i64(&item["extra"]).unwrap_or_default(),
            ep_type: json_i64(&item["type"]).unwrap_or_default(),
        });
    }

    Ok(MangaComic {
        title,
        author,
        intro,
        cover,
        is_finish: json_bool(&data["is_finish"], false),
        episodes,
    })
}

/// 纯函数: 解析 `chapter-pages` 的 `result` JSON.
fn parse_chapter_pages_value(result: &Value, ep_id: &str) -> Result<(Vec<MangaPage>, Option<String>)> {
    let raw_pages = result["pages"]
        .as_array()
        .filter(|pages| !pages.is_empty())
        .ok_or_else(|| anyhow!("漫画章节 {ep_id} 未取到任何页面"))?;
    if raw_pages.len() > MAX_PAGES_PER_CHAPTER as usize {
        bail!(
            "漫画章节 {ep_id} 页面数异常({} 页, 超过上限 {MAX_PAGES_PER_CHAPTER} 页)",
            raw_pages.len()
        );
    }
    let mut pages = Vec::with_capacity(raw_pages.len());
    for (index, item) in raw_pages.iter().enumerate() {
        // 页面必须保持完整且顺序一致: 缺页或错序不能静默跳过, 否则后续页前移导致 CBZ 错页
        if let Some(raw_index) = item.get("index").filter(|value| !value.is_null()) {
            let signer_index = raw_index
                .as_u64()
                .and_then(|value| usize::try_from(value).ok())
                .ok_or_else(|| anyhow!("漫画章节 {ep_id} 第{index}页索引字段非法: {raw_index}"))?;
            if signer_index != index {
                bail!("漫画章节 {ep_id} 页面索引不一致(期望 {index}, 实际 {signer_index})");
            }
        }
        let raw_url = item["url"].as_str().unwrap_or_default().trim().to_string();
        if raw_url.is_empty() {
            bail!("漫画章节 {ep_id} 第{}页缺少下载地址", index + 1);
        }
        let valid_url =
            reqwest::Url::parse(&raw_url).is_ok_and(|url| matches!(url.scheme(), "http" | "https") && url.has_host());
        if !valid_url {
            bail!(
                "漫画章节 {ep_id} 第{}页下载地址不是合法的 http(s) 绝对 URL: {}",
                index + 1,
                short_url(&raw_url)
            );
        }
        pages.push(MangaPage {
            url: raw_url,
            width: json_u32(&item["x"]).filter(|value| *value > 0),
            height: json_u32(&item["y"]).filter(|value| *value > 0),
            encrypted: json_bool(&item["encrypted"], false),
        });
    }
    let key = result["key"]
        .as_str()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    Ok((pages, key))
}

/// 拉取作品详情(含完整章节列表, 不做规则过滤也不剔除锁定章节).
pub async fn fetch_comic_detail(comic_id: &str, context: &MangaContext<'_>) -> Result<MangaComic> {
    let comic_id = comic_id.trim();
    if comic_id.is_empty() {
        bail!("漫画 ID 不能为空");
    }
    let result = run_sidecar("comic-detail", json!({ "comic_id": comic_id }), context).await?;
    parse_comic_detail_value(&result, comic_id)
}

/// 拉取一话的完整页面清单(含带 token 的下载地址).
///
/// 返回 `(页面清单, 加密页解密用的 ECDH 私钥)`: 密钥是 base64 的私钥 JWK,
/// 与本次 ImageToken 请求里的 `m1` 配对; 一话里没有加密页时也可能返回.
///
/// 注意: `url` 与 token 绑定且有较短时效, 必须拿到后立刻下载; 若清单里含加密页但 `key`
/// 为 `None`, 本函数仍正常返回, 由下载器在下载加密页时给出明确报错.
pub async fn fetch_chapter_pages(ep_id: &str, context: &MangaContext<'_>) -> Result<(Vec<MangaPage>, Option<String>)> {
    let ep_id = ep_id.trim();
    if ep_id.is_empty() {
        bail!("漫画章节 ep_id 不能为空");
    }
    let result = run_sidecar("chapter-pages", json!({ "ep_id": ep_id }), context).await?;
    parse_chapter_pages_value(&result, ep_id)
}

/// 一页"加密原图"的下载与解密请求.
#[derive(Debug, Clone)]
pub struct EncryptedPageRequest {
    pub url: String,
    pub key: String,
    pub out: PathBuf,
}

/// 批量抓取一话的"加密原图", 交给常驻 sidecar 用站点 wasm 解密后写到各自的 `out`.
///
/// 返回与 `requests` 等长的逐页结果, 单页失败不会影响其它页; 命中风控的页在对应 `Err`
/// 里携带 `BiliError::RiskControlOccurred`.
pub async fn fetch_page_images(
    requests: &[EncryptedPageRequest],
    concurrency: usize,
    context: &MangaContext<'_>,
) -> Result<Vec<Result<String>>> {
    if requests.is_empty() {
        return Ok(Vec::new());
    }
    let images = requests
        .iter()
        .map(|request| {
            json!({
                "url": request.url,
                "key": request.key,
                "out": request.out.to_string_lossy(),
            })
        })
        .collect::<Vec<_>>();
    let result = run_sidecar(
        "fetch-images",
        json!({ "images": images, "concurrency": concurrency }),
        context,
    )
    .await?;
    let results = result["results"]
        .as_array()
        .ok_or_else(|| anyhow!("漫画签名器返回的图片解密结果缺少 results 数组"))?;
    if results.len() != requests.len() {
        bail!(
            "漫画签名器返回的图片解密结果数量不匹配(期望 {}, 实际 {})",
            requests.len(),
            results.len()
        );
    }
    Ok(results
        .iter()
        .zip(requests.iter())
        .map(|(item, request)| {
            if item["ok"].as_bool() == Some(true) {
                let format = item["format"].as_str().unwrap_or_default();
                return match format {
                    "jpeg" | "webp" | "avif" | "png" => Ok(format.to_string()),
                    _ => Err(anyhow!("漫画图片解密后仍无法识别格式({})", short_url(&request.url))),
                };
            }
            let message = item["error"].as_str().unwrap_or("未知错误");
            if classify_risk_control_error(message).is_some() {
                return Err(risk_control_anyhow(message, "漫画加密页下载触发风控"));
            }
            Err(anyhow!(
                "漫画加密页处理失败({}): {}",
                short_url(&request.url),
                sanitize_error_text(message)
            ))
        })
        .collect())
}

/// 日志与错误消息里只保留 URL 的路径部分, 去掉 query 中的 token/cpx, 并去掉 userinfo.
pub(crate) fn short_url(url: &str) -> String {
    let base = match url.split_once('?') {
        Some((head, _)) => head,
        None => url,
    };
    match base.split_once("://") {
        Some((scheme, rest)) => {
            let rest = rest.rsplit_once('@').map_or(rest, |(_, after)| after);
            format!("{scheme}://{rest}")
        }
        None => base.to_string(),
    }
}

/// 计算章节在数据库里的显示名(`作品名 0001 话标题` / `作品名 标题`)与正篇集序.
pub fn episode_share_copy(comic_title: &str, episode: &MangaEpisode) -> (String, Option<i32>) {
    let display_title = episode.display_title();
    let episode_number = episode.episode_number();
    let name = match episode_number {
        Some(number) => format!("{comic_title} {number:04} {display_title}"),
        None => format!("{comic_title} {display_title}"),
    };
    (name, episode_number)
}

/// 把作品详情转换为章节 `VideoInfo` 流.
///
/// `filter_ep_ids` 为 `None` 时产出全部章节(含锁定章节), 为 `Some(set)` 时只产出 `ep_id` 在
/// `set` 中的章节.本函数不做 `is_locked` 过滤与规则过滤, 时间/增量过滤由调用方通过
/// `filter_ep_ids` 决定.
pub fn comic_into_video_stream(
    comic: MangaComic,
    filter_ep_ids: Option<HashSet<String>>,
) -> Pin<Box<dyn Stream<Item = Result<VideoInfo>> + Send>> {
    let total_count = comic.episodes.len();
    let mut videos = Vec::with_capacity(total_count);
    let mut locked_count = 0usize;
    for episode in &comic.episodes {
        if let Some(filter) = filter_ep_ids.as_ref()
            && !filter.contains(&episode.ep_id)
        {
            continue;
        }
        if episode.is_locked {
            locked_count += 1;
        }
        let display_title = episode.display_title();
        let (share_copy, episode_number) = episode_share_copy(&comic.title, episode);
        // 封面优先级对齐上游: 优先章节封面, 为空再回退作品封面.
        let cover = first_non_empty(&[episode.cover.as_str(), comic.cover.as_str()]);
        videos.push(VideoInfo::Manga {
            __marker: (),
            title: comic.title.clone(),
            bvid: episode.ep_id.clone(),
            cover,
            intro: comic.intro.clone(),
            pubtime: episode.pubtime,
            show_title: Some(display_title),
            episode_number,
            share_copy: Some(share_copy),
            author: Some(comic.author.clone()).filter(|value| !value.is_empty()),
            is_locked: episode.is_locked,
        });
    }
    info!(
        "漫画 [{}] 共 {} 话, 本次产出 {} 话(其中锁定 {} 话)",
        comic.title,
        total_count,
        videos.len(),
        locked_count
    );
    Box::pin(futures::stream::iter(videos.into_iter().map(Ok)))
}

#[cfg(test)]
mod tests {
    use futures::StreamExt;

    use super::*;

    fn episode(ord: f64, title: &str, short_title: &str) -> MangaEpisode {
        MangaEpisode {
            ep_id: "1001".to_string(),
            ord,
            title: title.to_string(),
            short_title: short_title.to_string(),
            image_count: 10,
            is_locked: false,
            pubtime: DateTime::<Utc>::UNIX_EPOCH,
            cover: String::new(),
            extra: 0,
            ep_type: 0,
        }
    }

    fn sample_comic_detail() -> Value {
        json!({
            "title": "测试漫画",
            "author_name": ["作者A", "作者B"],
            "evaluate": "简介文本",
            "vertical_cover": "http://i0.hdslb.com/cover.jpg",
            "is_finish": 1,
            "ep_list": [
                {
                    "id": 934687,
                    "ord": 1.0,
                    "title": "第一话",
                    "short_title": "1",
                    "image_count": 42,
                    "is_locked": false,
                    "pub_time": "2026-09-07 12:01:01",
                    "cover": "http://i0.hdslb.com/ep1.jpg",
                    "extra": 0,
                    "type": 0
                },
                {
                    "id": "934688",
                    "ord": 2.0,
                    "title": "",
                    "short_title": "2",
                    "image_count": 0,
                    "is_locked": 1,
                    "pub_time": "invalid",
                    "extra": 0,
                    "type": 0
                }
            ]
        })
    }

    #[test]
    fn normalize_comic_id_accepts_url_and_plain_id() {
        assert_eq!(normalize_comic_id("25969"), "25969");
        assert_eq!(normalize_comic_id(" mc25969 "), "25969");
        assert_eq!(
            normalize_comic_id("https://manga.bilibili.com/detail/mc25969?from=share"),
            "25969"
        );
        assert_eq!(normalize_comic_id("https://manga.bilibili.com/detail/mc25969"), "25969");
        assert_eq!(normalize_comic_id("碧蓝之海 mc25969"), "25969");
        assert_eq!(normalize_comic_id("MC漫画 mc25969"), "25969");
        assert_eq!(normalize_comic_id("mc/25969"), "25969");
        assert_eq!(normalize_comic_id("https://manga.bilibili.com/mc/25969?x=1"), "25969");
        assert_eq!(normalize_comic_id(""), "");
        assert_eq!(normalize_comic_id("not-a-comic"), "");
        assert_eq!(normalize_comic_id("mc"), "");
    }

    #[test]
    fn parse_comic_detail_parses_fields_and_timezone() {
        let comic = parse_comic_detail_value(&sample_comic_detail(), "25969").unwrap();
        assert_eq!(comic.title, "测试漫画");
        assert_eq!(comic.author, "作者A、作者B");
        assert_eq!(comic.intro, "简介文本");
        assert_eq!(comic.cover, "https://i0.hdslb.com/cover.jpg");
        assert!(comic.is_finish);
        assert_eq!(comic.episodes.len(), 2);

        let first = &comic.episodes[0];
        assert_eq!(first.ep_id, "934687");
        assert_eq!(first.image_count, 42);
        assert!(!first.is_locked);
        assert_eq!(first.cover, "https://i0.hdslb.com/ep1.jpg");
        assert_eq!(
            first.pubtime,
            chrono::NaiveDate::from_ymd_opt(2026, 9, 7)
                .unwrap()
                .and_hms_opt(4, 1, 1)
                .unwrap()
                .and_utc()
        );

        let second = &comic.episodes[1];
        assert_eq!(second.ep_id, "934688");
        assert!(second.is_locked);
        assert_eq!(second.pubtime, DateTime::<Utc>::UNIX_EPOCH);
        assert_eq!(second.display_title(), "2");
        assert_eq!(second.episode_number(), Some(2));
        assert_eq!(comic.all_episode_ids().len(), 2);
    }

    #[test]
    fn parse_comic_detail_accepts_wrapped_data_and_missing_pubtime() {
        let mut value = json!({});
        value["data"] = sample_comic_detail();
        value["data"]["is_finish"] = json!(true);
        value["data"]["ep_list"][0]["pub_time"] = Value::Null;
        let comic = parse_comic_detail_value(&value, "25969").unwrap();
        assert!(comic.is_finish);
        assert_eq!(comic.episodes[0].pubtime, DateTime::<Utc>::UNIX_EPOCH);
    }

    #[test]
    fn parse_comic_detail_rejects_invalid_payloads() {
        assert!(parse_comic_detail_value(&json!(null), "1").is_err());

        let mut empty_title = sample_comic_detail();
        empty_title["title"] = json!("   ");
        assert!(parse_comic_detail_value(&empty_title, "1").is_err());

        let mut empty_eps = sample_comic_detail();
        empty_eps["ep_list"] = json!([]);
        assert!(parse_comic_detail_value(&empty_eps, "1").is_err());

        let mut missing_eps = sample_comic_detail();
        missing_eps.as_object_mut().unwrap().remove("ep_list");
        assert!(parse_comic_detail_value(&missing_eps, "1").is_err());

        let mut missing_id = sample_comic_detail();
        missing_id["ep_list"][1] = json!({ "ord": 2 });
        assert!(parse_comic_detail_value(&missing_id, "1").is_err());

        let mut bad_id = sample_comic_detail();
        bad_id["ep_list"][1]["id"] = json!("not-a-number");
        assert!(parse_comic_detail_value(&bad_id, "1").is_err());

        let mut float_id = sample_comic_detail();
        float_id["ep_list"][1]["id"] = json!(12.5);
        assert!(parse_comic_detail_value(&float_id, "1").is_err());
    }

    #[test]
    fn parse_comic_detail_numeric_bounds_and_lock_compat() {
        let mut value = sample_comic_detail();
        value["is_finish"] = json!(0);
        value["ep_list"][0]["image_count"] = json!(u64::MAX);
        value["ep_list"][0]["is_locked"] = json!(0);
        value["ep_list"][1]["image_count"] = json!(-5);
        let comic = parse_comic_detail_value(&value, "1").unwrap();
        assert!(!comic.is_finish);
        assert_eq!(comic.episodes[0].image_count, 0);
        assert!(!comic.episodes[0].is_locked);
        assert_eq!(comic.episodes[1].image_count, 0);

        value["ep_list"][0]["image_count"] = json!(u64::from(u32::MAX));
        let comic = parse_comic_detail_value(&value, "1").unwrap();
        assert_eq!(comic.episodes[0].image_count, u32::MAX);
    }

    #[test]
    fn parse_chapter_pages_happy_path_and_key() {
        let value = json!({
            "ep_id": 934687,
            "key": "  base64key==  ",
            "pages": [
                { "index": 0, "url": "https://mangaup.hdslb.com/a.jpg?token=1", "x": 1200, "y": 1800, "encrypted": true },
                { "index": 1, "url": " https://mangaup.hdslb.com/b.jpg ", "x": 0, "y": 60000, "encrypted": false }
            ]
        });
        let (pages, key) = parse_chapter_pages_value(&value, "934687").unwrap();
        assert_eq!(key.as_deref(), Some("base64key=="));
        assert_eq!(pages.len(), 2);
        assert_eq!(pages[0].url, "https://mangaup.hdslb.com/a.jpg?token=1");
        assert_eq!(pages[0].width, Some(1200));
        assert_eq!(pages[0].height, Some(1800));
        assert!(pages[0].encrypted);
        assert_eq!(pages[1].width, None);
        assert_eq!(pages[1].height, Some(60000));
        assert!(!pages[1].encrypted);

        let (pages, key) = parse_chapter_pages_value(
            &json!({
                "key": "",
                "pages": [{ "url": "https://example.com/1.jpg" }]
            }),
            "1",
        )
        .unwrap();
        assert_eq!(pages.len(), 1);
        assert!(key.is_none());
    }

    #[test]
    fn parse_chapter_pages_rejects_bad_inputs() {
        assert!(parse_chapter_pages_value(&json!({}), "1").is_err());
        assert!(parse_chapter_pages_value(&json!({ "pages": [] }), "1").is_err());
        assert!(
            parse_chapter_pages_value(&json!({ "pages": [{ "index": 1, "url": "https://a/1.jpg" }] }), "1").is_err()
        );
        assert!(
            parse_chapter_pages_value(&json!({ "pages": [{ "index": "0", "url": "https://a/1.jpg" }] }), "1").is_err()
        );
        assert!(parse_chapter_pages_value(&json!({ "pages": [{ "url": "   " }] }), "1").is_err());
        assert!(parse_chapter_pages_value(&json!({ "pages": [{ "url": 123 }] }), "1").is_err());

        let too_many: Vec<Value> = (0..=MAX_PAGES_PER_CHAPTER)
            .map(|i| json!({ "index": i, "url": "https://example.com/a.jpg" }))
            .collect();
        assert!(parse_chapter_pages_value(&json!({ "pages": too_many }), "1").is_err());

        // key 为 None 但含加密页时不 bail, 由下载器明确报错
        let (pages, key) = parse_chapter_pages_value(
            &json!({ "pages": [{ "index": 0, "url": "https://a/1.jpg", "encrypted": true }] }),
            "1",
        )
        .unwrap();
        assert!(pages[0].encrypted);
        assert!(key.is_none());
    }

    #[test]
    fn episode_special_number_and_share_copy() {
        assert_eq!(episode(38.0, "决战", "").episode_number(), Some(38));
        assert!(!episode(38.0, "决战", "").is_special());
        assert!(episode(37.5, "番外", "").is_special());
        assert_eq!(episode(37.5, "", "").episode_number(), None);
        assert_eq!(episode(37.5, "", "").display_title(), "特典");
        assert!(episode(0.4, "", "").is_special());
        assert_eq!(episode(0.4, "", "贺图").display_title(), "贺图");
        assert_eq!(episode(5.0, "", "").display_title(), "第5话");
        assert_eq!(episode(f64::NAN, "", "").display_title(), "特典");
        assert_eq!(episode(f64::INFINITY, "", "").episode_number(), None);
        assert_eq!(episode(i32::MAX as f64, "", "").episode_number(), Some(i32::MAX));

        let mut extra_ep = episode(10.0, "番外", "");
        extra_ep.extra = 1;
        assert!(extra_ep.is_special());
        assert_eq!(
            episode_share_copy("某漫画", &extra_ep),
            ("某漫画 番外".to_string(), None)
        );

        let mut type_ep = episode(10.0, "公告", "");
        type_ep.ep_type = 2;
        assert!(type_ep.is_special());
        assert_eq!(
            episode_share_copy("某漫画", &type_ep),
            ("某漫画 公告".to_string(), None)
        );

        assert_eq!(
            episode_share_copy("某漫画", &episode(3.0, "标题", "短")),
            ("某漫画 0003 标题".to_string(), Some(3))
        );
        assert_eq!(
            episode_share_copy("某漫画", &episode(3.0, "", "短")),
            ("某漫画 0003 短".to_string(), Some(3))
        );
        assert_eq!(
            episode_share_copy("某漫画", &episode(3.0, "", "")),
            ("某漫画 0003 第3话".to_string(), Some(3))
        );
    }

    #[tokio::test]
    async fn comic_into_video_stream_filters_and_cover_priority() {
        let mut ep1 = episode(1.0, "第一话", "");
        ep1.ep_id = "e1".to_string();
        ep1.cover = "https://i0.hdslb.com/ep1.jpg".to_string();
        let mut ep2 = episode(2.0, "第二话", "");
        ep2.ep_id = "e2".to_string();
        ep2.is_locked = true;
        let mut ep3 = episode(0.5, "", "特典图");
        ep3.ep_id = "sp".to_string();
        let comic = MangaComic {
            title: "作品".to_string(),
            author: String::new(),
            intro: "intro".to_string(),
            cover: "https://i0.hdslb.com/comic.jpg".to_string(),
            is_finish: false,
            episodes: vec![ep1, ep2, ep3],
        };

        let all: Vec<_> = comic_into_video_stream(comic.clone(), None)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(Result::unwrap)
            .collect();
        assert_eq!(all.len(), 3);
        let VideoInfo::Manga {
            title,
            bvid,
            cover,
            author,
            is_locked,
            episode_number,
            share_copy,
            ..
        } = &all[0]
        else {
            panic!("expected VideoInfo::Manga");
        };
        assert_eq!(title, "作品");
        assert_eq!(bvid, "e1");
        assert_eq!(cover, "https://i0.hdslb.com/ep1.jpg");
        assert_eq!(author.as_deref(), None);
        assert!(!is_locked);
        assert_eq!(*episode_number, Some(1));
        assert_eq!(share_copy.as_deref(), Some("作品 0001 第一话"));

        let VideoInfo::Manga { cover, is_locked, .. } = &all[1] else {
            panic!("expected VideoInfo::Manga");
        };
        assert_eq!(cover, "https://i0.hdslb.com/comic.jpg");
        assert!(*is_locked);

        let filter = HashSet::from(["e2".to_string()]);
        let filtered: Vec<_> = comic_into_video_stream(comic, Some(filter))
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(Result::unwrap)
            .collect();
        assert_eq!(filtered.len(), 1);
        assert!(matches!(&filtered[0], VideoInfo::Manga { bvid, is_locked, .. } if bvid == "e2" && *is_locked));
    }

    #[test]
    fn risk_control_error_classification_matches_codes_and_marker() {
        assert!(matches!(
            classify_risk_control_error("[risk-control] image blocked"),
            Some(BiliError::RiskControlOccurred(_))
        ));
        assert!(matches!(
            classify_risk_control_error("ComicDetail failed: HTTP 412"),
            Some(BiliError::RiskControlOccurred(_))
        ));
        assert!(matches!(
            classify_risk_control_error("HTTP   412"),
            Some(BiliError::RiskControlOccurred(_))
        ));
        assert!(matches!(
            classify_risk_control_error("code=-352 risk"),
            Some(BiliError::RiskControlOccurred(_))
        ));
        assert!(matches!(
            classify_risk_control_error("code: -412 risk"),
            Some(BiliError::RiskControlOccurred(_))
        ));
        assert!(matches!(
            classify_risk_control_error("code = -352, message=风险"),
            Some(BiliError::RiskControlOccurred(_))
        ));
        // CDN 403/429 常见于 token 过期或单链接限流, 不能触发全局风控中止
        assert!(classify_risk_control_error("下载失败 HTTP 403: https://mangaup...").is_none());
        assert!(classify_risk_control_error("下载失败 HTTP 429: https://mangaup...").is_none());
        assert!(classify_risk_control_error("HTTP 404 Not Found").is_none());
        assert!(classify_risk_control_error("HTTP 1412 bad").is_none());
        assert!(classify_risk_control_error("HTTP 4120 bad").is_none());
        assert!(classify_risk_control_error("code=99").is_none());
        assert!(classify_risk_control_error("code=-3521").is_none());
    }

    #[test]
    fn risk_control_error_is_downcastable_through_context() {
        let err = risk_control_anyhow("[risk-control] blocked at https://u:p@host/x?token=secret", "测试风控");
        let bili_err = err.downcast_ref::<BiliError>().expect("BiliError in chain");
        assert!(bili_err.is_risk_control_related());
        let rendered = format!("{err:#}");
        assert!(!rendered.contains("u:p@"));
        assert!(!rendered.contains("secret"));
    }

    #[test]
    fn proxy_scheme_filter_and_normalization() {
        assert!(is_http_proxy_url("http://127.0.0.1:7890"));
        assert!(is_http_proxy_url("HTTPS://127.0.0.1:7890"));
        assert!(is_http_proxy_url("127.0.0.1:7890"));
        assert_eq!(normalize_proxy_candidate(" 127.0.0.1:7890 "), "http://127.0.0.1:7890");
        assert_eq!(
            normalize_proxy_candidate("user:pass@proxy.local:8080"),
            "http://user:pass@proxy.local:8080"
        );
        assert_eq!(
            normalize_proxy_candidate("https://proxy.local:8443"),
            "https://proxy.local:8443"
        );
        assert_eq!(normalize_proxy_candidate("socks5://127.0.0.1:1080"), "");
        assert_eq!(normalize_proxy_candidate("socks5h://127.0.0.1:1080"), "");
        assert_eq!(normalize_proxy_candidate("ftp://127.0.0.1:21"), "");
        assert_eq!(normalize_proxy_candidate("http://"), "");
        assert_eq!(normalize_proxy_candidate("   "), "");
    }

    #[test]
    fn short_url_strips_query_and_userinfo() {
        assert_eq!(
            short_url("https://u:p@mangaup.hdslb.com/bfs/a.jpg?cpx=secret&token=abc"),
            "https://mangaup.hdslb.com/bfs/a.jpg"
        );
        assert_eq!(
            short_url("https://mangaup.hdslb.com/a.jpg"),
            "https://mangaup.hdslb.com/a.jpg"
        );
    }

    #[test]
    fn ndjson_request_envelope_keeps_credentials_out_of_errors() {
        let credential = Credential {
            sessdata: "sess-value".to_string(),
            bili_jct: "csrf-value".to_string(),
            buvid3: "buvid-value".to_string(),
            dedeuserid: "12345".to_string(),
            ac_time_value: String::new(),
        };
        let line = build_request_line(
            7,
            "chapter-pages",
            &json!({ "ep_id": "123" }),
            &credential,
            Some("http://127.0.0.1:7890"),
            Some("localhost"),
        )
        .unwrap();
        assert!(!line.contains('\n'));
        let parsed: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(parsed["id"], json!(7));
        assert_eq!(parsed["cmd"], json!("chapter-pages"));
        assert_eq!(parsed["args"]["ep_id"], json!("123"));
        assert_eq!(
            parsed["cookie"],
            json!("SESSDATA=sess-value; bili_jct=csrf-value; buvid3=buvid-value; DedeUserID=12345")
        );
        assert_eq!(parsed["buvid3"], json!("buvid-value"));
        assert_eq!(parsed["proxy"], json!("http://127.0.0.1:7890"));
        assert_eq!(parsed["no_proxy"], json!("localhost"));

        // 空凭据/无代理也必须显式下发四个空字符串, 覆盖常驻 worker 上一次的会话字段
        let empty = build_request_line(
            8,
            "comic-detail",
            &json!({ "comic_id": "1" }),
            &Credential::default(),
            None,
            None,
        )
        .unwrap();
        let parsed: Value = serde_json::from_str(&empty).unwrap();
        assert_eq!(parsed["cookie"], json!(""));
        assert_eq!(parsed["buvid3"], json!(""));
        assert_eq!(parsed["proxy"], json!(""));
        assert_eq!(parsed["no_proxy"], json!(""));

        let blank = build_request_line(
            9,
            "comic-detail",
            &json!({ "comic_id": "1" }),
            &Credential::default(),
            Some(""),
            Some(""),
        )
        .unwrap();
        let parsed: Value = serde_json::from_str(&blank).unwrap();
        assert_eq!(parsed["proxy"], json!(""));
        assert_eq!(parsed["no_proxy"], json!(""));
    }

    #[test]
    fn parse_pubtime_supports_legacy_rfc3339_and_timestamps() {
        let legacy = parse_pubtime("2026-09-07 12:01:01").unwrap();
        assert_eq!(
            legacy,
            chrono::NaiveDate::from_ymd_opt(2026, 9, 7)
                .unwrap()
                .and_hms_opt(4, 1, 1)
                .unwrap()
                .and_utc()
        );
        assert_eq!(parse_pubtime(" 2026-09-07 12:01:01 "), Some(legacy));
        assert_eq!(parse_pubtime("2026-09-07T12:01:01+08:00"), Some(legacy));
        assert_eq!(parse_pubtime("2026-09-07T04:01:01Z"), Some(legacy));

        let seconds = parse_pubtime("1757246461").unwrap();
        assert_eq!(seconds, DateTime::from_timestamp(1757246461, 0).unwrap());
        let millis = parse_pubtime("1757246461000").unwrap();
        assert_eq!(millis, seconds);

        assert!(parse_pubtime("").is_none());
        assert!(parse_pubtime("invalid").is_none());
        assert!(parse_pubtime("123").is_none());
        assert!(parse_pubtime("12345678901234").is_none());
        assert!(parse_pubtime("-1").is_none());
        assert_eq!(resolve_pubtime("invalid", "1", 2), DateTime::<Utc>::UNIX_EPOCH);
    }

    #[test]
    fn parse_chapter_pages_validates_url_scheme_and_host() {
        for url in [
            "https://mangaup.hdslb.com/a.jpg?token=1",
            "http://mangaup.hdslb.com/b.jpg",
        ] {
            let (pages, _) = parse_chapter_pages_value(&json!({ "pages": [{ "url": url }] }), "1").unwrap();
            assert_eq!(pages[0].url, url);
        }
        for url in [
            "//i0.hdslb.com/x.jpg",
            "file:///x",
            "not a url",
            "ftp://example.com/x.jpg",
            "https://",
            "",
        ] {
            assert!(
                parse_chapter_pages_value(&json!({ "pages": [{ "url": url }] }), "1").is_err(),
                "should reject url: {url}"
            );
        }
    }

    #[test]
    fn parse_comic_detail_accepts_numeric_string_fields() {
        let mut value = sample_comic_detail();
        value["ep_list"][0]["ord"] = json!("12");
        value["ep_list"][0]["extra"] = json!("0");
        value["ep_list"][0]["type"] = json!("0");
        let comic = parse_comic_detail_value(&value, "1").unwrap();
        assert_eq!(comic.episodes[0].ord, 12.0);
        assert!(!comic.episodes[0].is_special());
        assert_eq!(comic.episodes[0].episode_number(), Some(12));

        value["ep_list"][0]["ord"] = Value::Null;
        let comic = parse_comic_detail_value(&value, "1").unwrap();
        assert_eq!(comic.episodes[0].ord, 0.0);
        assert!(comic.episodes[0].is_special());

        value["ep_list"][0]["ord"] = json!(12.5);
        let comic = parse_comic_detail_value(&value, "1").unwrap();
        assert!(comic.episodes[0].is_special());

        value["ep_list"][0]["ord"] = json!(12);
        value["ep_list"][0]["extra"] = json!("1");
        let comic = parse_comic_detail_value(&value, "1").unwrap();
        assert!(comic.episodes[0].is_special());
        assert_eq!(comic.episodes[0].extra, 1);

        value["ep_list"][0]["extra"] = json!("0");
        value["ep_list"][0]["type"] = json!("2");
        let comic = parse_comic_detail_value(&value, "1").unwrap();
        assert!(comic.episodes[0].is_special());
        assert_eq!(comic.episodes[0].ep_type, 2);

        value["ep_list"][0]["type"] = json!("0");
        value["ep_list"][0]["ord"] = json!("abc");
        let comic = parse_comic_detail_value(&value, "1").unwrap();
        assert_eq!(comic.episodes[0].ord, 0.0);
        assert!(comic.episodes[0].is_special());

        assert_eq!(json_f64(&json!("NaN")), None);
        assert_eq!(json_f64(&json!("inf")), None);
        assert_eq!(json_f64(&json!(3.5)), Some(3.5));
        assert_eq!(json_f64(&json!(" 4.25 ")), Some(4.25));
        assert_eq!(json_i64(&json!(" -7 ")), Some(-7));
        assert_eq!(json_i64(&Value::Null), None);
    }

    #[derive(Debug)]
    struct FakeWorker {
        id: usize,
        alive: bool,
        killed: bool,
        semaphore: Option<std::sync::Arc<Semaphore>>,
        alive_checked_while_permit_held: bool,
        dropped_while_permit_held: std::sync::Arc<std::sync::atomic::AtomicBool>,
    }

    impl FakeWorker {
        fn new(id: usize) -> Self {
            Self {
                id,
                alive: true,
                killed: false,
                semaphore: None,
                alive_checked_while_permit_held: false,
                dropped_while_permit_held: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            }
        }

        fn observing(id: usize, semaphore: std::sync::Arc<Semaphore>) -> Self {
            let mut worker = Self::new(id);
            worker.semaphore = Some(semaphore);
            worker
        }
    }

    impl PoolItem for FakeWorker {
        fn is_alive(&mut self) -> bool {
            if let Some(semaphore) = self.semaphore.as_ref() {
                self.alive_checked_while_permit_held = semaphore.try_acquire().is_err();
            }
            self.alive
        }

        fn kill(&mut self) {
            self.killed = true;
            self.alive = false;
        }
    }

    impl Drop for FakeWorker {
        fn drop(&mut self) {
            if let Some(semaphore) = self.semaphore.as_ref()
                && semaphore.try_acquire().is_err()
            {
                self.dropped_while_permit_held
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
    }

    #[tokio::test]
    async fn pool_guard_returns_worker_before_releasing_permit() {
        let semaphore = std::sync::Arc::new(Semaphore::new(1));
        let pool = std::sync::Mutex::new(Vec::new());
        let permit = semaphore.acquire().await.unwrap();
        let worker = FakeWorker::observing(1, std::sync::Arc::clone(&semaphore));
        drop(PoolGuard::new(worker, permit, &pool, 1));

        let idle = pool.lock().unwrap();
        assert_eq!(idle.len(), 1);
        assert_eq!(idle[0].id, 1);
        assert!(idle[0].alive_checked_while_permit_held);
        assert!(!idle[0].killed);
        drop(idle);
        assert_eq!(semaphore.available_permits(), 1);
    }

    #[tokio::test]
    async fn pool_guard_discard_dead_and_full_pool_behavior() {
        let semaphore = std::sync::Arc::new(Semaphore::new(1));
        let pool = std::sync::Mutex::new(Vec::new());

        // discard: kill 且不入池, 许可释放
        let permit = semaphore.acquire().await.unwrap();
        let mut guard = PoolGuard::new(FakeWorker::new(1), permit, &pool, 1);
        guard.discard();
        drop(guard);
        assert!(pool.lock().unwrap().is_empty());
        assert_eq!(semaphore.available_permits(), 1);

        // 已死亡 worker 不入池
        let permit = semaphore.acquire().await.unwrap();
        let mut dead = FakeWorker::new(2);
        dead.alive = false;
        drop(PoolGuard::new(dead, permit, &pool, 1));
        assert!(pool.lock().unwrap().is_empty());
        assert_eq!(semaphore.available_permits(), 1);

        // 池满时丢弃多余 worker: worker 在 permit 释放前 drop
        pool.lock().unwrap().push(FakeWorker::new(3));
        let permit = semaphore.acquire().await.unwrap();
        let worker = FakeWorker::observing(4, std::sync::Arc::clone(&semaphore));
        let dropped = std::sync::Arc::clone(&worker.dropped_while_permit_held);
        drop(PoolGuard::new(worker, permit, &pool, 1));
        let idle = pool.lock().unwrap();
        assert_eq!(idle.len(), 1);
        assert_eq!(idle[0].id, 3);
        drop(idle);
        assert!(dropped.load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(semaphore.available_permits(), 1);
    }

    #[tokio::test]
    async fn pool_guard_stress_never_exceeds_capacity() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let semaphore = Semaphore::new(2);
        let pool = std::sync::Mutex::new(Vec::new());
        let next_id = AtomicUsize::new(1);
        let live = AtomicUsize::new(0);
        let max_live = AtomicUsize::new(0);
        let semaphore_ref = &semaphore;
        let pool_ref = &pool;
        let next_id_ref = &next_id;
        let live_ref = &live;
        let max_live_ref = &max_live;
        let tasks = (0..100).map(|task_id| async move {
            let permit = semaphore_ref.acquire().await.unwrap();
            let worker = {
                let mut idle = pool_ref.lock().unwrap_or_else(|error| error.into_inner());
                idle.pop()
            };
            let worker = worker.unwrap_or_else(|| FakeWorker::new(next_id_ref.fetch_add(1, Ordering::SeqCst)));
            let guard = PoolGuard::new(worker, permit, pool_ref, 2);
            let active = live_ref.fetch_add(1, Ordering::SeqCst) + 1;
            max_live_ref.fetch_max(active, Ordering::SeqCst);
            for step in 0..(task_id % 7 + 1) {
                let idle_len = pool_ref.lock().unwrap_or_else(|error| error.into_inner()).len();
                assert!(idle_len + live_ref.load(Ordering::SeqCst) <= 2);
                if step % 2 == 0 {
                    tokio::task::yield_now().await;
                } else {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
            live_ref.fetch_sub(1, Ordering::SeqCst);
            drop(guard);
        });
        futures::future::join_all(tasks).await;

        assert!(next_id.load(Ordering::SeqCst) - 1 <= 2);
        assert!(max_live.load(Ordering::SeqCst) <= 2);
        assert!(pool.lock().unwrap().len() <= 2);
        assert_eq!(semaphore.available_permits(), 2);
    }

    #[tokio::test]
    async fn pool_guard_cancellation_returns_worker_and_releases_permit() {
        let semaphore = Semaphore::new(2);
        let pool = std::sync::Mutex::new(Vec::new());
        let cancelled = tokio::time::timeout(Duration::from_millis(20), async {
            let permit = semaphore.acquire().await.unwrap();
            let worker = {
                let mut idle = pool.lock().unwrap();
                idle.pop()
            };
            let worker = worker.unwrap_or_else(|| FakeWorker::new(1));
            let _guard = PoolGuard::new(worker, permit, &pool, 2);
            std::future::pending::<()>().await;
        })
        .await;
        assert!(cancelled.is_err());
        assert_eq!(pool.lock().unwrap().len(), 1);
        assert_eq!(semaphore.available_permits(), 2);

        // 取消后 worker 已回到池中, 后续任务复用而非新建
        let permit = semaphore.acquire().await.unwrap();
        let worker = pool.lock().unwrap().pop().expect("worker returned on cancel");
        assert_eq!(worker.id, 1);
        drop(PoolGuard::new(worker, permit, &pool, 2));
        assert_eq!(pool.lock().unwrap().len(), 1);
        assert_eq!(semaphore.available_permits(), 2);
    }
}
