use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use leaky_bucket::RateLimiter;
use parking_lot::Once;
use reqwest::{Method, header};
use ua_generator::ua;

use crate::bilibili::Credential;
use crate::bilibili::credential::WbiImg;
use crate::bilibili::manga::{effective_no_proxy_env, effective_proxy_env};
use crate::config::{RateLimit, VersionedCache};

fn ensure_crypto_provider() {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        #[expect(deprecated, reason = "保留 ring 以兼容旧版 Linux 内核，见 #609")]
        rustls::crypto::ring::default_provider()
            .install_default()
            .expect("Failed to install rustls crypto provider");
    });
}

/// 规范化单条 `no_proxy` 规则(与 `scripts/manga-signer.cjs` 的 `normalizeNoProxyPattern` 对齐):
/// 端口部分被丢弃, 仅保留主机/域用于匹配; 裸 IPv6 未加方括号时按 JS 语义会被截断为空.
/// 同时去掉 `*.` / `.` 前缀.
fn normalize_no_proxy_pattern(entry: &str) -> String {
    let mut pattern = entry.trim().to_ascii_lowercase();
    if pattern.is_empty() || pattern == "*" {
        return pattern;
    }
    if let Some(rest) = pattern.strip_prefix('[') {
        if let Some(end) = rest.find(']') {
            pattern = rest[..end].to_string();
        }
    } else if let Some(index) = pattern.find(':') {
        pattern.truncate(index);
    }
    if let Some(rest) = pattern.strip_prefix("*.") {
        pattern = rest.to_string();
    }
    if let Some(rest) = pattern.strip_prefix('.') {
        pattern = rest.to_string();
    }
    pattern
}

/// 判断目标主机是否命中 `no_proxy` 排除列表(与 sidecar `shouldBypassProxy` 语义一致):
/// 支持 `*`, 精确主机名, 域后缀(含子域), `host:port`, `[IPv6]:port`, 逗号/空白分隔.
/// 这是文档化的 host-only 语义: 条目中的端口会被忽略, 仅按主机/域匹配,
/// 例如 `NO_PROXY=host:8080` 会对该主机的所有端口绕过代理.
fn should_bypass_proxy(hostname: &str, no_proxy: Option<&str>) -> bool {
    let host = hostname.trim();
    let host = host.strip_prefix('[').unwrap_or(host);
    let host = host.strip_suffix(']').unwrap_or(host);
    let host = host.to_ascii_lowercase();
    if host.is_empty() {
        return false;
    }
    let raw = no_proxy.unwrap_or_default();
    raw.split(|ch: char| ch.is_whitespace() || ch == ',')
        .map(normalize_no_proxy_pattern)
        .filter(|pattern| !pattern.is_empty())
        .any(|pattern| {
            pattern == "*"
                || host == pattern
                || (host.len() > pattern.len()
                    && host.ends_with(&pattern)
                    && host.as_bytes()[host.len() - pattern.len() - 1] == b'.')
        })
}

/// 构建媒体下载专用客户端: 代理配置与漫画签名器保持一致, 显式处理 `MANGA_PROXY`/`NO_PROXY`
/// 等环境变量, 并禁用 reqwest 自动读取的系统代理(避免 `ALL_PROXY=socks5://` 在未启用 socks
/// feature 时于连接阶段报 unsupported scheme).
fn build_media_client(
    proxy: Option<&str>,
    no_proxy: Option<&str>,
    headers: header::HeaderMap,
) -> Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .default_headers(headers)
        .referer(false)
        .gzip(true)
        .connect_timeout(Duration::from_secs(15))
        .read_timeout(Duration::from_secs(90));
    // fail-closed: 代理配置畸形时直接报错, 避免媒体/封面流量静默回退直连而绕过代理.
    // 错误信息不包含原始代理地址, 防止泄露其中的用户名/密码.
    let proxy_url = match proxy.map(str::trim).filter(|value| !value.is_empty()) {
        None => None,
        Some(raw) => {
            let url = reqwest::Url::parse(raw)
                .map_err(|_| anyhow::anyhow!("媒体客户端代理地址无效或不支持(仅支持 http/https 代理)"))?;
            if !matches!(url.scheme(), "http" | "https") {
                bail!("媒体客户端代理地址协议不支持(仅支持 http/https 代理)");
            }
            if !url.has_host() {
                bail!("媒体客户端代理地址缺少主机名");
            }
            Some(url)
        }
    };
    builder = match proxy_url {
        Some(proxy_url) => {
            // reqwest 的 ClientBuilder::proxy() 已禁用自动读取系统代理, 无需再调用 no_proxy();
            // 且 no_proxy() 会清空已有 proxies, 若放在 proxy() 之后会删除此处配置的 custom proxy.
            let no_proxy = no_proxy.map(str::to_string);
            builder.proxy(reqwest::Proxy::custom(move |url| {
                if should_bypass_proxy(url.host_str().unwrap_or_default(), no_proxy.as_deref()) {
                    None
                } else {
                    Some(proxy_url.clone())
                }
            }))
        }
        // 必须显式调用 no_proxy() 关闭 reqwest 自动读取环境代理的行为.
        None => builder.no_proxy(),
    };
    builder.build().context("构建媒体下载客户端失败")
}

// 一个对 reqwest::Client 的简单封装，用于 Bilibili 请求
#[derive(Clone)]
pub struct Client {
    api: reqwest::Client,
    media: reqwest::Client,
}

impl Client {
    pub fn try_new() -> Result<Self> {
        ensure_crypto_provider();
        // 测试中修改代理环境变量的用例会持有该锁, 这里同样加锁避免并发测试读到半修改的环境.
        #[cfg(test)]
        let _proxy_env_test_lock = crate::bilibili::manga::PROXY_ENV_TEST_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        // 正常访问 api 所必须的 header，作为默认 header 添加到每个请求中
        let mut headers = header::HeaderMap::new();
        headers.insert(
            header::USER_AGENT,
            header::HeaderValue::from_static(ua::spoof_chrome_ua()),
        );
        headers.insert(
            header::REFERER,
            header::HeaderValue::from_static("https://www.bilibili.com/"),
        );
        let api = reqwest::Client::builder()
            .default_headers(headers.clone())
            .referer(false)
            .gzip(true)
            .connect_timeout(Duration::from_secs(10))
            .read_timeout(Duration::from_secs(10))
            .build()
            .context("构建 API 客户端失败")?;
        // 媒体下载（如漫画原图）可能较慢，使用更宽松的读取超时，避免正常下载被误判失败；
        // 代理配置与签名器对齐, 避免 ALL_PROXY=socks5:// 等环境变量导致下载失败.
        let media_proxy = effective_proxy_env();
        let media_no_proxy = effective_no_proxy_env();
        let media = build_media_client(media_proxy.as_deref(), media_no_proxy.as_deref(), headers)
            .context("构建媒体下载客户端失败")?;
        Ok(Self { api, media })
    }

    pub fn new() -> Self {
        Self::try_new().expect("failed to initialize Bilibili HTTP client")
    }

    // a wrapper of reqwest::Client::request to add credential to the request
    pub fn request(&self, method: Method, url: &str, credential: Option<&Credential>) -> reqwest::RequestBuilder {
        let mut req = self.api.request(method, url);
        // 如果有 credential，会将其转换成 cookie 添加到请求的 header 中
        if let Some(credential) = credential {
            req = req.header(
                header::COOKIE,
                format!(
                    "buvid3={}; SESSDATA={}; bili_jct={}; DedeUserID={}",
                    credential.buvid3, credential.sessdata, credential.bili_jct, credential.dedeuserid
                ),
            );
        }
        req
    }

    /// 媒体下载专用客户端（更长的读取超时），不会额外附带鉴权 Cookie
    pub fn media_client(&self) -> &reqwest::Client {
        &self.media
    }
}

// clippy 建议实现 Default trait
impl Default for Client {
    fn default() -> Self {
        Self::new()
    }
}

enum Limiter {
    Latest(VersionedCache<Option<RateLimiter>>),
    Snapshot(Arc<Option<RateLimiter>>),
}

pub struct BiliClient {
    pub client: Client,
    limiter: Limiter,
}

impl BiliClient {
    pub fn try_new() -> Result<Self> {
        let client = Client::try_new().context("初始化 Bilibili HTTP 客户端失败")?;
        let limiter = Limiter::Latest(
            VersionedCache::new(|config| {
                Ok(config
                    .concurrent_limit
                    .rate_limit
                    .as_ref()
                    .map(|RateLimit { limit, duration }| {
                        RateLimiter::builder()
                            .initial(*limit)
                            .refill(*limit)
                            .max(*limit)
                            .interval(Duration::from_millis(*duration))
                            .build()
                    }))
            })
            .context("failed to create rate limiter")?,
        );
        Ok(Self { client, limiter })
    }

    /// 供测试等调用方使用；生产启动路径请使用 `try_new` 以便优雅报错.
    #[allow(dead_code)]
    pub fn new() -> Self {
        Self::try_new().expect("failed to initialize BiliClient")
    }

    /// 获取当前 BiliClient 的快照，快照中的限流器固定不变
    pub fn snapshot(&self) -> Result<Self> {
        let Limiter::Latest(inner) = &self.limiter else {
            // 语法上没问题，但语义上不允许对快照进行快照
            bail!("cannot snapshot a snapshot BiliClient");
        };
        Ok(Self {
            client: self.client.clone(),
            limiter: Limiter::Snapshot(inner.snapshot()),
        })
    }

    /// 获取一个预构建的请求，通过该方法获取请求时会检查并等待速率限制
    pub async fn request(&self, method: Method, url: &str, credential: &Credential) -> reqwest::RequestBuilder {
        self.wait_rate_limit().await;
        self.client.request(method, url, Some(credential))
    }

    /// 只等待一次速率限制令牌，不发起请求（供无法经过 reqwest 的调用方共享同一限流器）
    pub async fn wait_rate_limit(&self) {
        match &self.limiter {
            Limiter::Latest(inner) => {
                if let Some(limiter) = inner.read().as_ref() {
                    limiter.acquire_one().await;
                }
            }
            Limiter::Snapshot(inner) => {
                if let Some(limiter) = inner.as_ref() {
                    limiter.acquire_one().await;
                }
            }
        }
    }

    /// 检查并刷新 Credential，不需要刷新返回 Ok(None)，需要刷新返回 Ok(Some(new_credential))
    pub async fn check_refresh(&self, credential: &Credential) -> Result<Option<Credential>> {
        if !credential.need_refresh(&self.client).await? {
            return Ok(None);
        }
        Ok(Some(credential.refresh(&self.client).await?))
    }

    /// 获取 wbi img，用于生成请求签名
    pub async fn wbi_img(&self, credential: &Credential) -> Result<WbiImg> {
        credential.wbi_img(&self.client).await
    }

    pub fn inner_client(&self) -> &reqwest::Client {
        &self.client.api
    }

    /// 媒体下载专用客户端（更长的读取超时）
    pub fn media_client(&self) -> &reqwest::Client {
        self.client.media_client()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_proxy_matching_aligns_with_sidecar_rules() {
        // 精确主机与 localhost / IPv4
        assert!(should_bypass_proxy("localhost", Some("localhost")));
        assert!(should_bypass_proxy("127.0.0.1", Some("localhost, 127.0.0.1")));
        assert!(!should_bypass_proxy("127.0.0.1", Some("localhost")));
        assert!(should_bypass_proxy("localhost", Some("LOCALHOST")));

        // 域后缀: .domain / *.domain / 裸 domain 都匹配自身与子域
        for pattern in [".hdslb.com", "*.hdslb.com", "hdslb.com"] {
            assert!(should_bypass_proxy("i0.hdslb.com", Some(pattern)), "{pattern}");
            assert!(should_bypass_proxy("hdslb.com", Some(pattern)), "{pattern}");
            assert!(!should_bypass_proxy("not-hdslb.com", Some(pattern)), "{pattern}");
            assert!(!should_bypass_proxy("evilhdslb.com", Some(pattern)), "{pattern}");
        }
        assert!(should_bypass_proxy("manga.bilibili.com", Some("manga.bilibili.com")));
        assert!(!should_bypass_proxy("api.bilibili.com", Some("manga.bilibili.com")));
        assert!(should_bypass_proxy("I0.HDSLB.COM", Some(".hdslb.com")));

        // host:port 与 [IPv6]:port
        assert!(should_bypass_proxy(
            "manga.bilibili.com",
            Some("manga.bilibili.com:443")
        ));
        assert!(should_bypass_proxy("127.0.0.1", Some("127.0.0.1:8080")));
        assert!(should_bypass_proxy("[::1]", Some("[::1]:8080")));
        assert!(should_bypass_proxy("::1", Some("[::1]")));
        // 与 JS 对齐: 未加方括号的裸 IPv6 规则会被按端口截断为空
        assert!(!should_bypass_proxy("::1", Some("::1")));

        // 通配符 / 空串 / 多分隔符
        assert!(should_bypass_proxy("anything.example", Some("*")));
        assert!(!should_bypass_proxy("localhost", Some("")));
        assert!(!should_bypass_proxy("localhost", None));
        assert!(!should_bypass_proxy("", Some("*")));
        assert!(should_bypass_proxy(
            "foo.local",
            Some("bar.test,\n foo.local\tbaz.test")
        ));
    }

    #[test]
    fn media_client_builds_with_proxy_variants() {
        ensure_crypto_provider();
        assert!(build_media_client(None, None, header::HeaderMap::new()).is_ok());
        assert!(build_media_client(Some("   "), None, header::HeaderMap::new()).is_ok());
        assert!(
            build_media_client(
                Some("http://127.0.0.1:7890"),
                Some("localhost,.hdslb.com"),
                header::HeaderMap::new(),
            )
            .is_ok()
        );
        assert!(build_media_client(Some("https://proxy.example:8443"), None, header::HeaderMap::new(),).is_ok());
        // fail-closed: 畸形或不支持的代理必须报错, 不能静默回退直连
        assert!(build_media_client(Some("socks5://127.0.0.1:1080"), None, header::HeaderMap::new()).is_err());
        assert!(build_media_client(Some("not a url"), None, header::HeaderMap::new()).is_err());
        assert!(build_media_client(Some("http://:8080"), None, header::HeaderMap::new()).is_err());
        assert!(build_media_client(Some("http://"), None, header::HeaderMap::new()).is_err());
    }

    #[test]
    fn media_client_proxy_error_does_not_leak_credentials() {
        ensure_crypto_provider();
        let err = build_media_client(Some("http://user:pass@bad host"), None, header::HeaderMap::new())
            .expect_err("malformed proxy should fail");
        let message = format!("{:#}", err);
        assert!(!message.contains("user"), "error leaked username: {message}");
        assert!(!message.contains("pass"), "error leaked password: {message}");
        assert!(!message.contains("bad host"), "error leaked proxy host: {message}");
    }
}
