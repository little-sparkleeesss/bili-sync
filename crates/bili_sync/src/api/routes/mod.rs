use axum::extract::Request;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Router, middleware};
use base64::Engine;
use base64::prelude::BASE64_URL_SAFE_NO_PAD;

use crate::api::csrf;
use crate::api::response::AuthStatusResponse;
use crate::api::wrapper::ApiResponse;
use crate::config::{ARGS, VersionedConfig};

mod config;
pub(crate) mod dashboard;
mod login;
mod me;
mod task;
mod video_sources;
mod videos;
mod ws;

pub use ws::{LogHelper, MAX_HISTORY_LOGS};

pub fn router() -> Router {
    let protected = config::router()
        .merge(me::router())
        .merge(login::router())
        .merge(video_sources::router())
        .merge(videos::router())
        .merge(dashboard::router())
        .merge(ws::router())
        .merge(task::router())
        .layer(middleware::from_fn(auth));

    nest_api(protected, ARGS.disable_auth)
}

fn nest_api(protected: Router, disable_auth: bool) -> Router {
    Router::new().nest(
        "/api",
        // 公开的鉴权状态接口放在 auth 层外, 前端在不知道 token 时需要先探测内置鉴权是否开启
        Router::new()
            .route("/auth/status", get(move || get_auth_status(disable_auth)))
            .merge(protected),
    )
}

async fn get_auth_status(disable_auth: bool) -> impl IntoResponse {
    (
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        ApiResponse::ok(AuthStatusResponse {
            auth_enabled: !disable_auth,
            csrf_token: disable_auth.then(|| csrf::cswsh_token().to_owned()),
        }),
    )
}

/// 中间件: 默认使用 auth token 对请求进行身份验证; 由启动参数或环境变量显式关闭时放行并执行 CSRF 防护
pub async fn auth(headers: HeaderMap, request: Request, next: Next) -> Response {
    if ARGS.disable_auth {
        run_without_token_auth(request, next).await
    } else {
        let token = VersionedConfig::get().read().auth_token.clone();
        run_with_token_auth(headers, request, next, &token).await
    }
}

async fn run_without_token_auth(request: Request, next: Next) -> Response {
    let check_result = if csrf::is_websocket_upgrade(request.headers()) {
        csrf::check_websocket(request.headers(), request.uri().query())
    } else {
        csrf::check_disabled_auth(request.method(), request.headers())
    };
    if let Err(message) = check_result {
        return ApiResponse::<()>::forbidden(message).into_response();
    }

    // 兼容旧前端或外部脚本仍携带的 WebSocket 子协议: 不用于鉴权, 但握手成功时回显首个子协议,
    // 避免浏览器因客户端提供了非空子协议而服务端未回显而拒绝握手
    let ws_protocol = request
        .headers()
        .get(header::SEC_WEBSOCKET_PROTOCOL)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .and_then(|s| HeaderValue::from_str(s).ok());

    let mut resp = next.run(request).await;
    if resp.status() == StatusCode::SWITCHING_PROTOCOLS
        && let Some(protocol) = ws_protocol
    {
        resp.headers_mut().insert(header::SEC_WEBSOCKET_PROTOCOL, protocol);
    }
    resp
}

async fn run_with_token_auth(mut headers: HeaderMap, request: Request, next: Next, token: &str) -> Response {
    // 空 token 无法通过正常请求头或子协议安全传递, 一律拒绝以避免未鉴权访问与前端锁死
    if token.is_empty() {
        return ApiResponse::<()>::unauthorized("auth token is empty").into_response();
    }
    if headers
        .get("Authorization")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|s| s == token)
    {
        return next.run(request).await;
    }
    if let Some(protocol) = headers.remove("Sec-WebSocket-Protocol")
        && protocol
            .to_str()
            .ok()
            .and_then(|s| BASE64_URL_SAFE_NO_PAD.decode(s).ok())
            .is_some_and(|s| s == token.as_bytes())
    {
        let mut resp = next.run(request).await;
        resp.headers_mut().insert("Sec-WebSocket-Protocol", protocol);
        return resp;
    }
    ApiResponse::<()>::unauthorized("auth token does not match").into_response()
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::time::Duration;

    use axum::body::{Body, to_bytes};
    use axum::extract::WebSocketUpgrade;
    use axum::http::{Method, Request as HttpRequest, StatusCode};
    use axum::routing::get;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::task::JoinHandle;
    use tower::ServiceExt;

    use super::*;

    const TEST_TOKEN: &str = "test-token";

    struct TestReply {
        status: StatusCode,
        headers: HeaderMap,
        body: String,
    }

    impl TestReply {
        fn json(&self) -> serde_json::Value {
            serde_json::from_str(&self.body).unwrap()
        }
    }

    async fn ok_handler() -> ApiResponse<serde_json::Value> {
        ApiResponse::ok(serde_json::json!({"ok": true}))
    }

    async fn ws_handler(ws: WebSocketUpgrade) -> Response {
        ws.on_upgrade(|_socket| async {}).into_response()
    }

    fn build_test_router(disable_auth: bool) -> Router {
        let protected = if disable_auth {
            Router::new()
                .route("/test", get(ok_handler).post(ok_handler))
                .route("/ws-test", get(ws_handler))
                .layer(middleware::from_fn(|request: Request, next: Next| {
                    run_without_token_auth(request, next)
                }))
        } else {
            Router::new()
                .route("/test", get(ok_handler).post(ok_handler))
                .route("/ws-test", get(ws_handler))
                .layer(middleware::from_fn(
                    |headers: HeaderMap, request: Request, next: Next| async move {
                        run_with_token_auth(headers, request, next, TEST_TOKEN).await
                    },
                ))
        };
        nest_api(protected, disable_auth)
    }

    async fn request(app: &Router, method: Method, path: &str, headers: &[(&str, &str)]) -> TestReply {
        let mut builder = HttpRequest::builder().method(method).uri(path);
        for (name, value) in headers {
            builder = builder.header(*name, *value);
        }
        let response = app.clone().oneshot(builder.body(Body::empty()).unwrap()).await.unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        TestReply {
            status,
            headers,
            body: String::from_utf8_lossy(&body).into_owned(),
        }
    }

    async fn spawn_server(app: Router) -> (SocketAddr, JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (addr, handle)
    }

    struct UpgradeReply {
        status: u16,
        headers_lower: String,
    }

    async fn upgrade_request(addr: SocketAddr, extra_headers: &str) -> UpgradeReply {
        upgrade_request_path(addr, "/api/ws-test", extra_headers).await
    }

    async fn upgrade_request_path(addr: SocketAddr, path: &str, extra_headers: &str) -> UpgradeReply {
        let raw = format!(
            "GET {path} HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n{extra_headers}\r\n"
        );
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream.write_all(raw.as_bytes()).await.unwrap();
        let mut buf = Vec::new();
        let mut chunk = [0u8; 1024];
        let read = async {
            while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = stream.read(&mut chunk).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..n]);
            }
        };
        tokio::time::timeout(Duration::from_secs(5), read).await.unwrap();
        let raw = String::from_utf8_lossy(&buf);
        let head = raw.split_once("\r\n\r\n").map(|(head, _)| head).unwrap_or(&raw);
        let mut lines = head.lines();
        let status = lines
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        UpgradeReply {
            status,
            headers_lower: lines.collect::<Vec<_>>().join("\n").to_lowercase(),
        }
    }

    #[tokio::test]
    async fn auth_status_endpoint_is_public_and_no_store() {
        for disable_auth in [false, true] {
            let app = build_test_router(disable_auth);
            let reply = request(&app, Method::GET, "/api/auth/status", &[]).await;
            assert_eq!(reply.status, StatusCode::OK);
            assert_eq!(
                reply.headers.get(header::CACHE_CONTROL).and_then(|v| v.to_str().ok()),
                Some("no-store")
            );
            assert_eq!(
                reply
                    .headers
                    .get(header::X_CONTENT_TYPE_OPTIONS)
                    .and_then(|v| v.to_str().ok()),
                Some("nosniff")
            );
            assert!(!reply.body.contains("auth_token"));
            assert!(!reply.body.contains("credential"));
            let json = reply.json();
            assert_eq!(json["status_code"], 200);
            assert_eq!(json["data"]["auth_enabled"], !disable_auth);
            if disable_auth {
                assert_eq!(json["data"]["csrf_token"], csrf::cswsh_token());
            } else {
                assert!(json["data"].get("csrf_token").is_none());
            }
        }
    }

    #[tokio::test]
    async fn empty_configured_token_is_rejected_even_with_empty_header() {
        let app = Router::new().route("/test", get(ok_handler)).layer(middleware::from_fn(
            |headers: HeaderMap, request: Request, next: Next| async move {
                run_with_token_auth(headers, request, next, "").await
            },
        ));
        assert_eq!(
            request(&app, Method::GET, "/test", &[]).await.status,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            request(&app, Method::GET, "/test", &[("Authorization", "")])
                .await
                .status,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            request(&app, Method::GET, "/test", &[("Authorization", TEST_TOKEN)])
                .await
                .status,
            StatusCode::UNAUTHORIZED
        );
    }

    #[tokio::test]
    async fn enabled_mode_preserves_original_token_behavior() {
        let app = build_test_router(false);

        let reply = request(&app, Method::GET, "/api/test", &[]).await;
        assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
        assert_eq!(reply.json()["message"], "auth token does not match");

        let bearer = format!("Bearer {TEST_TOKEN}");
        let reply = request(&app, Method::GET, "/api/test", &[("Authorization", &bearer)]).await;
        assert_eq!(reply.status, StatusCode::UNAUTHORIZED);

        // 开启鉴权时即便带跨站 Origin / Sec-Fetch-Site 且无自定义头, 只要 token 正确就保持原样放行
        let reply = request(
            &app,
            Method::POST,
            "/api/test",
            &[
                ("Authorization", TEST_TOKEN),
                ("Origin", "https://evil.example.com"),
                ("Sec-Fetch-Site", "cross-site"),
            ],
        )
        .await;
        assert_eq!(reply.status, StatusCode::OK);
    }

    #[tokio::test]
    async fn disabled_mode_passes_requests_and_blocks_csrf() {
        let app = build_test_router(true);

        // 不带 token 或带残留的旧 token 均直接放行
        assert_eq!(
            request(&app, Method::GET, "/api/test", &[]).await.status,
            StatusCode::OK
        );
        assert_eq!(
            request(&app, Method::GET, "/api/test", &[("Authorization", "stale-token")])
                .await
                .status,
            StatusCode::OK
        );

        // 非安全方法必须带 X-Requested-With
        let reply = request(&app, Method::POST, "/api/test", &[]).await;
        assert_eq!(reply.status, StatusCode::FORBIDDEN);
        assert_eq!(reply.json()["status_code"], 403);

        let reply = request(
            &app,
            Method::POST,
            "/api/test",
            &[("X-Requested-With", "XMLHttpRequest")],
        )
        .await;
        assert_eq!(reply.status, StatusCode::OK);

        // 跨站请求即便伪造自定义头也拒绝
        let reply = request(
            &app,
            Method::POST,
            "/api/test",
            &[
                ("X-Requested-With", "XMLHttpRequest"),
                ("Sec-Fetch-Site", "cross-site"),
                ("Origin", "https://evil.example.com"),
            ],
        )
        .await;
        assert_eq!(reply.status, StatusCode::FORBIDDEN);

        // 反代改写 Host 时同源浏览器请求不受影响
        let reply = request(
            &app,
            Method::POST,
            "/api/test",
            &[
                ("X-Requested-With", "XMLHttpRequest"),
                ("Sec-Fetch-Site", "same-origin"),
                ("Origin", "https://bili.example.com"),
            ],
        )
        .await;
        assert_eq!(reply.status, StatusCode::OK);
    }

    #[tokio::test]
    async fn websocket_handshake_matches_auth_mode() {
        let encoded_token = BASE64_URL_SAFE_NO_PAD.encode(TEST_TOKEN.as_bytes());
        let expected_echo = format!("sec-websocket-protocol: {encoded_token}").to_lowercase();

        // 开启鉴权: Authorization 放行且不回显子协议; 子协议正确放行并回显; 错误子协议 401
        let (addr, handle) = spawn_server(build_test_router(false)).await;
        let reply = upgrade_request(addr, &format!("Authorization: {TEST_TOKEN}\r\n")).await;
        assert_eq!(reply.status, 101, "{}", reply.headers_lower);
        assert!(!reply.headers_lower.contains("sec-websocket-protocol:"));

        let reply = upgrade_request(addr, &format!("Sec-WebSocket-Protocol: {encoded_token}\r\n")).await;
        assert_eq!(reply.status, 101, "{}", reply.headers_lower);
        assert!(reply.headers_lower.contains(&expected_echo), "{}", reply.headers_lower);

        let reply = upgrade_request(addr, "Sec-WebSocket-Protocol: d3Jvbmc\r\n").await;
        assert_eq!(reply.status, 401);
        handle.abort();

        // 关闭鉴权: 无子协议可握手; 跨站 Origin 拦截防 CSWSH
        let (addr, handle) = spawn_server(build_test_router(true)).await;
        let reply = upgrade_request(addr, "").await;
        assert_eq!(reply.status, 101, "{}", reply.headers_lower);
        assert!(!reply.headers_lower.contains("sec-websocket-protocol:"));

        let reply = upgrade_request(
            addr,
            &format!("Origin: http://{addr}\r\nSec-Fetch-Site: same-origin\r\n"),
        )
        .await;
        assert_eq!(reply.status, 101, "{}", reply.headers_lower);

        // 客户端携带旧子协议时握手成功需回显首个子协议, 拒绝时不得回显
        let reply = upgrade_request(
            addr,
            &format!("Origin: http://{addr}\r\nSec-WebSocket-Protocol: d3Jvbmc, c2Vjb25k\r\n"),
        )
        .await;
        assert_eq!(reply.status, 101, "{}", reply.headers_lower);
        assert!(
            reply.headers_lower.contains("sec-websocket-protocol: d3jvbmc"),
            "{}",
            reply.headers_lower
        );

        let reply = upgrade_request(
            addr,
            "Origin: https://evil.example.com\r\nSec-WebSocket-Protocol: d3Jvbmc\r\n",
        )
        .await;
        assert_eq!(reply.status, 403);
        assert!(!reply.headers_lower.contains("sec-websocket-protocol:"));

        // 模拟 Chrome WS 握手(无 Sec-Fetch-Site): 反代改写 Host 导致 Origin 不匹配时,
        // 携带 /api/auth/status 下发的 csrf 令牌可正常握手, 未带令牌仍按 Origin 拒绝
        let chrome_no_token = upgrade_request(addr, "Origin: https://bili.example.com\r\n").await;
        assert_eq!(chrome_no_token.status, 403, "{}", chrome_no_token.headers_lower);

        let token = csrf::cswsh_token();
        let chrome_with_token = upgrade_request_path(
            addr,
            &format!("/api/ws-test?csrf={token}"),
            "Origin: https://bili.example.com\r\n",
        )
        .await;
        assert_eq!(chrome_with_token.status, 101, "{}", chrome_with_token.headers_lower);

        let cross_site_with_token = upgrade_request_path(
            addr,
            &format!("/api/ws-test?csrf={token}"),
            "Origin: https://evil.example.com\r\nSec-Fetch-Site: cross-site\r\n",
        )
        .await;
        assert_eq!(cross_site_with_token.status, 403);

        let reply = upgrade_request(
            addr,
            "Origin: https://evil.example.com\r\nSec-Fetch-Site: cross-site\r\n",
        )
        .await;
        assert_eq!(reply.status, 403);

        // 老浏览器不带 Sec-Fetch-Site 时, 跨站 Origin 仍被拦截
        let reply = upgrade_request(addr, "Origin: https://evil.example.com\r\n").await;
        assert_eq!(reply.status, 403);

        handle.abort();
    }
}
