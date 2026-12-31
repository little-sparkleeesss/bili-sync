use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, bail};
use leaky_bucket::RateLimiter;
use parking_lot::Once;
use reqwest::{Method, header};
use tracing::warn;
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
/// 去掉端口(裸 IPv6 未加方括号时按 JS 语义会被截断为空), 去掉 `*.` / `.` 前缀.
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
) -> reqwest::Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .default_headers(headers)
        .referer(false)
        .gzip(true)
        .connect_timeout(Duration::from_secs(15))
        .read_timeout(Duration::from_secs(90));
    let proxy_url =
        proxy
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .and_then(|raw| match reqwest::Url::parse(raw) {
                Ok(url) if matches!(url.scheme(), "http" | "https") && url.has_host() => Some(url),
                Ok(_) | Err(_) => {
                    warn!("媒体客户端忽略无效或不支持的代理地址, 改用直连");
                    None
                }
            });
    builder = match proxy_url {
        Some(proxy_url) => {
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
    builder.build()
}

// 一个对 reqwest::Client 的简单封装，用于 Bilibili 请求
#[derive(Clone)]
pub struct Client {
    api: reqwest::Client,
    media: reqwest::Client,
}

impl Client {
    pub fn new() -> Self {
        ensure_crypto_provider();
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
            .expect("failed to build reqwest client");
        // 媒体下载（如漫画原图）可能较慢，使用更宽松的读取超时，避免正常下载被误判失败；
        // 代理配置与签名器对齐, 避免 ALL_PROXY=socks5:// 等环境变量导致下载失败.
        let media_proxy = effective_proxy_env();
        let media_no_proxy = effective_no_proxy_env();
        let media = build_media_client(media_proxy.as_deref(), media_no_proxy.as_deref(), headers)
            .expect("failed to build reqwest media client");
        Self { api, media }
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
    pub fn new() -> Self {
        let client = Client::new();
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
            .expect("failed to create rate limiter"),
        );
        Self { client, limiter }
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
        assert!(
            build_media_client(
                Some("http://127.0.0.1:7890"),
                Some("localhost,.hdslb.com"),
                header::HeaderMap::new(),
            )
            .is_ok()
        );
        assert!(build_media_client(Some("socks5://127.0.0.1:1080"), None, header::HeaderMap::new()).is_ok());
        assert!(build_media_client(Some("not a url"), None, header::HeaderMap::new()).is_ok());
    }
}
