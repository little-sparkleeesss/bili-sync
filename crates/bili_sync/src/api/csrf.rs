use axum::http::uri::Authority;
use axum::http::{HeaderMap, HeaderName, Method, Uri, header};

pub(crate) const CSRF_HEADER_NAME: &str = "x-requested-with";
pub(crate) const CSRF_HEADER_VALUE: &str = "XMLHttpRequest";

/// 仅在关闭内置 Token 鉴权时执行的 CSRF / CSWSH 校验
///
/// 与开启鉴权时的 token 校验互补: token 本身是非简单请求头, 跨站表单和免预检 fetch 无法伪造;
/// 关闭 token 后改用固定自定义头 + Fetch Metadata + Origin/Referer 组合拦截跨站浏览器请求
pub(crate) fn check_disabled_auth(method: &Method, headers: &HeaderMap) -> Result<(), &'static str> {
    let same_origin_fetch = check_fetch_site(headers)?;

    if let Some(origin) = single_header(headers, &header::ORIGIN)? {
        check_origin(origin, same_origin_fetch, headers)?;
    } else if let Some(referer) = single_header(headers, &header::REFERER)? {
        check_referer(referer, same_origin_fetch, headers)?;
    }

    if !is_safe_method(method) {
        let custom_header_ok = headers
            .get(CSRF_HEADER_NAME)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v == CSRF_HEADER_VALUE);
        if !custom_header_ok {
            return Err("missing X-Requested-With header");
        }
    }

    Ok(())
}

fn is_safe_method(method: &Method) -> bool {
    method == Method::GET || method == Method::HEAD || method == Method::OPTIONS
}

fn single_header<'a>(headers: &'a HeaderMap, name: &HeaderName) -> Result<Option<&'a str>, &'static str> {
    let mut values = headers.get_all(name).iter();
    let Some(first) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err("duplicate header");
    }
    first.to_str().map(Some).map_err(|_| "invalid header")
}

/// 返回浏览器是否明确判定为 same-origin 请求
fn check_fetch_site(headers: &HeaderMap) -> Result<bool, &'static str> {
    let Some(value) = single_header(headers, &HeaderName::from_static("sec-fetch-site"))? else {
        return Ok(false);
    };
    match value {
        "same-origin" => Ok(true),
        "none" => Ok(false),
        _ => Err("cross-site request is forbidden"),
    }
}

fn check_origin(origin: &str, same_origin_fetch: bool, headers: &HeaderMap) -> Result<(), &'static str> {
    if origin.eq_ignore_ascii_case("null") {
        return Err("Origin null is forbidden");
    }
    let uri: Uri = origin.parse().map_err(|_| "invalid Origin header")?;
    let scheme = http_scheme(&uri).ok_or("Origin scheme must be http or https")?;
    if !is_bare_origin(&uri) {
        return Err("Origin must not contain path or query");
    }
    let authority = uri.authority().ok_or("Origin missing authority")?;
    if same_origin_fetch || authority_matches_request(scheme, authority, headers) {
        Ok(())
    } else {
        Err("Origin does not match request host")
    }
}

fn check_referer(referer: &str, same_origin_fetch: bool, headers: &HeaderMap) -> Result<(), &'static str> {
    let uri: Uri = referer.parse().map_err(|_| "invalid Referer header")?;
    let scheme = http_scheme(&uri).ok_or("Referer scheme must be http or https")?;
    let authority = uri.authority().ok_or("Referer missing authority")?;
    if same_origin_fetch || authority_matches_request(scheme, authority, headers) {
        Ok(())
    } else {
        Err("Referer does not match request host")
    }
}

fn http_scheme(uri: &Uri) -> Option<&str> {
    uri.scheme_str()
        .filter(|s| s.eq_ignore_ascii_case("http") || s.eq_ignore_ascii_case("https"))
}

fn is_bare_origin(uri: &Uri) -> bool {
    match uri.path_and_query() {
        None => true,
        Some(pq) => pq.query().is_none() && (pq.path().is_empty() || pq.path() == "/"),
    }
}

/// 反代改写 Host 时优先由 Sec-Fetch-Site: same-origin 放行; 这里是缺少该头时的回退比对
fn authority_matches_request(origin_scheme: &str, origin: &Authority, headers: &HeaderMap) -> bool {
    if !forwarded_proto_matches(origin_scheme, headers) {
        return false;
    }

    let host_match = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<Authority>().ok())
        .is_some_and(|host| authority_matches(origin_scheme, origin, &host));

    if host_match {
        return true;
    }

    first_header_token(headers, "x-forwarded-host")
        .and_then(|s| s.parse::<Authority>().ok())
        .is_some_and(|forwarded| authority_matches(origin_scheme, origin, &forwarded))
}

/// 反代声明了外部协议时, Origin/Referer 的协议必须与其一致, 避免 http 源借同 Host 命中 HTTPS 站点
fn forwarded_proto_matches(origin_scheme: &str, headers: &HeaderMap) -> bool {
    match first_header_token(headers, "x-forwarded-proto") {
        Some(proto) if proto.eq_ignore_ascii_case("http") || proto.eq_ignore_ascii_case("https") => {
            proto.eq_ignore_ascii_case(origin_scheme)
        }
        Some(_) => false,
        None => true,
    }
}

fn first_header_token<'a>(headers: &'a HeaderMap, name: &'static str) -> Option<&'a str> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn authority_matches(origin_scheme: &str, origin: &Authority, target: &Authority) -> bool {
    if normalize_host(origin) != normalize_host(target) {
        return false;
    }
    let origin_default = default_port(origin_scheme);
    match (origin.port_u16(), target.port_u16()) {
        (Some(op), Some(tp)) => op == tp,
        (Some(op), None) => origin_default == Some(op),
        (None, Some(tp)) => origin_default == Some(tp),
        (None, None) => true,
    }
}

fn normalize_host(authority: &Authority) -> String {
    authority
        .host()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_ascii_lowercase()
}

fn default_port(scheme: &str) -> Option<u16> {
    if scheme.eq_ignore_ascii_case("http") {
        Some(80)
    } else if scheme.eq_ignore_ascii_case("https") {
        Some(443)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderValue;

    use super::*;

    fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (k, v) in pairs {
            let name = HeaderName::from_bytes(k.as_bytes()).unwrap();
            map.append(name, HeaderValue::from_str(v).unwrap());
        }
        map
    }

    #[test]
    fn bare_requests_require_custom_header_for_unsafe_methods() {
        // GET 无需任何头, 非安全方法必须带固定自定义头
        assert!(check_disabled_auth(&Method::GET, &HeaderMap::new()).is_ok());
        assert!(check_disabled_auth(&Method::HEAD, &HeaderMap::new()).is_ok());
        assert!(check_disabled_auth(&Method::POST, &HeaderMap::new()).is_err());
        assert!(check_disabled_auth(&Method::PUT, &HeaderMap::new()).is_err());
        assert!(check_disabled_auth(&Method::DELETE, &HeaderMap::new()).is_err());
        assert!(check_disabled_auth(&Method::PATCH, &HeaderMap::new()).is_err());

        let with_header = headers(&[("x-requested-with", "XMLHttpRequest")]);
        assert!(check_disabled_auth(&Method::POST, &with_header).is_ok());
        assert!(check_disabled_auth(&Method::DELETE, &with_header).is_ok());

        let wrong_value = headers(&[("x-requested-with", "fetch")]);
        assert!(check_disabled_auth(&Method::POST, &wrong_value).is_err());
    }

    #[test]
    fn fetch_metadata_blocks_cross_site_and_same_site() {
        for site in ["cross-site", "same-site", "unexpected"] {
            // 即使带了自定义头也拒绝
            let map = headers(&[("sec-fetch-site", site), ("x-requested-with", "XMLHttpRequest")]);
            assert!(check_disabled_auth(&Method::POST, &map).is_err(), "site={site}");
            assert!(check_disabled_auth(&Method::GET, &map).is_err(), "site={site}");
        }

        let same_origin = headers(&[
            ("sec-fetch-site", "same-origin"),
            ("x-requested-with", "XMLHttpRequest"),
        ]);
        assert!(check_disabled_auth(&Method::POST, &same_origin).is_ok());
        let none = headers(&[("sec-fetch-site", "none"), ("x-requested-with", "XMLHttpRequest")]);
        assert!(check_disabled_auth(&Method::POST, &none).is_ok());
    }

    #[test]
    fn cross_site_forms_are_blocked_even_if_browser_headers_stripped() {
        // 隐私插件剥离 Sec-Fetch-* / Origin / Referer 后, 跨站表单仍过不了自定义头
        assert!(check_disabled_auth(&Method::POST, &HeaderMap::new()).is_err());

        // Origin 存在但与 Host 不符, 自定义头也无法绕过
        let evil_origin = headers(&[
            ("host", "bili.example.com"),
            ("origin", "https://evil.example.com"),
            ("x-requested-with", "XMLHttpRequest"),
        ]);
        assert!(check_disabled_auth(&Method::POST, &evil_origin).is_err());

        for bad_origin in [
            "null",
            "NULL",
            "",
            "file://",
            "ftp://bili.example.com",
            "https://bili.example.com.evil.com",
            "https://bili.example.com/path",
            "https://bili.example.com?q=1",
        ] {
            let map = headers(&[
                ("host", "bili.example.com"),
                ("origin", bad_origin),
                ("x-requested-with", "XMLHttpRequest"),
            ]);
            assert!(check_disabled_auth(&Method::POST, &map).is_err(), "origin={bad_origin}");
        }
    }

    #[test]
    fn same_origin_browser_requests_pass() {
        let normal = headers(&[
            ("host", "bili.example.com"),
            ("origin", "https://bili.example.com"),
            ("sec-fetch-site", "same-origin"),
            ("x-requested-with", "XMLHttpRequest"),
        ]);
        assert!(check_disabled_auth(&Method::POST, &normal).is_ok());

        // 无 Sec-Fetch-Site 的旧浏览器回退到 Origin 与 Host 比对
        let legacy = headers(&[
            ("host", "bili.example.com"),
            ("origin", "http://bili.example.com"),
            ("x-requested-with", "XMLHttpRequest"),
        ]);
        assert!(check_disabled_auth(&Method::POST, &legacy).is_ok());

        // 跨站但 Origin 缺失时, Referer 与 Host 不一致也拒绝
        let referer_evil = headers(&[
            ("host", "bili.example.com"),
            ("referer", "https://evil.example.com/page"),
            ("x-requested-with", "XMLHttpRequest"),
        ]);
        assert!(check_disabled_auth(&Method::POST, &referer_evil).is_err());
        assert!(check_disabled_auth(&Method::GET, &referer_evil).is_err());

        let referer_ok = headers(&[
            ("host", "bili.example.com"),
            ("referer", "https://bili.example.com/settings"),
            ("x-requested-with", "XMLHttpRequest"),
        ]);
        assert!(check_disabled_auth(&Method::POST, &referer_ok).is_ok());
    }

    #[test]
    fn proxy_host_rewrite_and_forwarded_host() {
        // 现代浏览器 Sec-Fetch-Site: same-origin 时, 反代把 Host 改写成上游地址也不误杀
        let tls_terminated = headers(&[
            ("host", "127.0.0.1:12345"),
            ("origin", "https://bili.example.com"),
            ("sec-fetch-site", "same-origin"),
            ("x-requested-with", "XMLHttpRequest"),
        ]);
        assert!(check_disabled_auth(&Method::POST, &tls_terminated).is_ok());

        // 老浏览器无 Sec-Fetch-Site 时, 可通过反代透传的 X-Forwarded-Host 匹配
        let via_forwarded = headers(&[
            ("host", "127.0.0.1:12345"),
            ("x-forwarded-host", "bili.example.com"),
            ("origin", "https://bili.example.com"),
            ("x-requested-with", "XMLHttpRequest"),
        ]);
        assert!(check_disabled_auth(&Method::POST, &via_forwarded).is_ok());

        // 但跨站请求在 Sec-Fetch-Site 阶段已经被拒, 伪造 X-Forwarded-Host 无效
        let spoofed_forwarded = headers(&[
            ("host", "127.0.0.1:12345"),
            ("x-forwarded-host", "evil.example.com"),
            ("origin", "https://evil.example.com"),
            ("sec-fetch-site", "cross-site"),
            ("x-requested-with", "XMLHttpRequest"),
        ]);
        assert!(check_disabled_auth(&Method::POST, &spoofed_forwarded).is_err());
    }

    #[test]
    fn forwarded_proto_is_enforced_when_present() {
        // 反代声明外部协议为 https 时, http Origin 不能借相同 Host 命中
        let downgrade = headers(&[
            ("host", "bili.example.com"),
            ("x-forwarded-proto", "https"),
            ("origin", "http://bili.example.com"),
            ("x-requested-with", "XMLHttpRequest"),
        ]);
        assert!(check_disabled_auth(&Method::POST, &downgrade).is_err());

        let https_ok = headers(&[
            ("host", "bili.example.com"),
            ("x-forwarded-proto", "https"),
            ("origin", "https://bili.example.com"),
            ("x-requested-with", "XMLHttpRequest"),
        ]);
        assert!(check_disabled_auth(&Method::POST, &https_ok).is_ok());

        // 多个代理追加时取第一个协议
        let chain = headers(&[
            ("host", "bili.example.com"),
            ("x-forwarded-proto", "https, http"),
            ("origin", "https://bili.example.com"),
            ("x-requested-with", "XMLHttpRequest"),
        ]);
        assert!(check_disabled_auth(&Method::POST, &chain).is_ok());

        let invalid_proto = headers(&[
            ("host", "bili.example.com"),
            ("x-forwarded-proto", "ftp"),
            ("origin", "https://bili.example.com"),
            ("x-requested-with", "XMLHttpRequest"),
        ]);
        assert!(check_disabled_auth(&Method::POST, &invalid_proto).is_err());

        // Referer 回退路径同样核对协议
        let referer_downgrade = headers(&[
            ("host", "bili.example.com"),
            ("x-forwarded-proto", "https"),
            ("referer", "http://bili.example.com/settings"),
            ("x-requested-with", "XMLHttpRequest"),
        ]);
        assert!(check_disabled_auth(&Method::POST, &referer_downgrade).is_err());
    }

    #[test]
    fn port_normalization_and_ipv6() {
        for (origin, host, expected_ok) in [
            ("http://bili.example.com", "bili.example.com:80", true),
            ("https://bili.example.com:443", "bili.example.com", true),
            ("http://bili.example.com:12345", "bili.example.com:12345", true),
            ("http://bili.example.com:8080", "bili.example.com", false),
            ("http://bili.example.com", "bili.example.com:12345", false),
            ("http://[::1]:12345", "[::1]:12345", true),
            ("http://[::1]:12345", "[::2]:12345", false),
        ] {
            let map = headers(&[
                ("host", host),
                ("origin", origin),
                ("x-requested-with", "XMLHttpRequest"),
            ]);
            assert_eq!(
                check_disabled_auth(&Method::POST, &map).is_ok(),
                expected_ok,
                "origin={origin}, host={host}"
            );
        }
    }

    #[test]
    fn duplicate_browser_origin_or_fetch_headers_rejected() {
        let mut dup_origin = headers(&[
            ("host", "bili.example.com"),
            ("origin", "https://bili.example.com"),
            ("x-requested-with", "XMLHttpRequest"),
        ]);
        dup_origin.append(header::ORIGIN, "https://bili.example.com".parse().unwrap());
        assert!(check_disabled_auth(&Method::POST, &dup_origin).is_err());

        let mut dup_site = headers(&[
            ("sec-fetch-site", "same-origin"),
            ("x-requested-with", "XMLHttpRequest"),
        ]);
        dup_site.append(
            HeaderName::from_static("sec-fetch-site"),
            HeaderValue::from_static("cross-site"),
        );
        assert!(check_disabled_auth(&Method::POST, &dup_site).is_err());
    }

    #[test]
    fn options_preflight_not_blocked_by_custom_header_requirement() {
        assert!(check_disabled_auth(&Method::OPTIONS, &HeaderMap::new()).is_ok());
    }
}
