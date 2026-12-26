# 命令行参数

程序支持有限的命令行参数，可以通过执行 `bili-sync-rs --help` 查看说明。

```shell
bili-sync/target/debug main* ⇡
❯ ./bili-sync-rs --help
由 Rust & Tokio 驱动的哔哩哔哩同步工具

Usage: bili-sync-rs [OPTIONS]

Options:
  -s, --scan-only              [env: SCAN_ONLY=]
  -l, --log-level <LOG_LEVEL>  [env: RUST_LOG=] [default: None,bili_sync=info]
  -h, --help                   Print help
  -V, --version                Print version
```

可以看到除版本和帮助信息外，程序仅支持两个参数，参数除可以通过命令行设置外，还可通过环境变量设置。

## `--scan-only`

`--scan-only` 参数用于仅扫描列表，而不实际执行下载操作。该参数的主要目的是[方便用户从 v1 迁移](https://github.com/amtoaer/bili-sync/issues/66#issuecomment-2066642481)，新用户不需要关注。

## `--log-level`

`--log-level` 参数用于设置日志级别，一般可以维持默认。该参数与 Rust 程序中 `RUST_LOG` 的语义相同，可以查看[相关文档](https://docs.rs/env_logger/latest/env_logger/#enabling-logging)获取详细信息。

## `--disable-auth`（环境变量 `BILI_SYNC_DISABLE_AUTH`）

默认情况下，程序要求所有管理 API 请求携带与 `auth_token` 一致的 `Authorization` 请求头。将环境变量 `BILI_SYNC_DISABLE_AUTH` 设为 `true`（或传入 `--disable-auth` 启动参数）后，程序会在重启后关闭内置 Token 鉴权；默认值为 `false`，即保持开启。

> [!WARNING]
> 关闭内置鉴权后，任何能够直接访问本服务端口的人都可以调用管理 API，包括读取配置中的 B 站 Cookie 与通知渠道密钥、修改配置、触发下载任务以及清除本地已下载视频。只有在反向代理已经提供鉴权，并且后端端口无法绕过反代直接访问时才应关闭。

使用注意事项：

- **重启生效**：该开关只在启动时读取，修改后需重启并刷新页面。关闭后设置页顶部「前端认证状态」栏会显示内置鉴权已关闭，不再出现 Token 输入框或「退出认证」按钮。
- **不要暴露后端端口**：容器部署时移除宿主机的 `12345:12345` 端口映射，或改为只监听 `127.0.0.1`；二进制部署时绑定回环地址或用防火墙限制来源 IP。网络隔离同时用于防止 DNS Rebinding（重绑定）攻击，CSRF 校验本身无法替代网络隔离。
- **反向代理覆盖范围**：反代鉴权必须同时覆盖页面（`/`）和所有 API（`/api/`，含 `/api/ws` WebSocket 握手）。程序额外公开的 `GET /api/auth/status` 带有 `Cache-Control: no-store`，返回内置鉴权开关状态与进程级随机生成的 CSWSH 防护令牌（仅用于防跨站 WebSocket 劫持，不是登录凭证，重启后轮换）。
- **必须转发 WebSocket 升级头**：反代必须对 `/api/ws` 转发 `Upgrade` 与 `Connection` 头，否则后端会拒绝握手，前端提示 WebSocket 连接错误。例如 Nginx（可直接写在 `server` 块内，无需额外配置 `map`）：
  ```nginx
  location /api/ws {
      proxy_pass http://127.0.0.1:12345;
      proxy_http_version 1.1;
      proxy_set_header Upgrade $http_upgrade;
      proxy_set_header Connection "upgrade";
      proxy_set_header Host $http_host;
      proxy_set_header X-Forwarded-Proto $scheme;
      proxy_set_header X-Forwarded-Host $http_host;
      proxy_read_timeout 3600s;
  }

  location / {
      proxy_pass http://127.0.0.1:12345;
      proxy_set_header Host $http_host;
      proxy_set_header X-Forwarded-Proto $scheme;
      proxy_set_header X-Forwarded-Host $http_host;
  }
  ```
  反代的鉴权配置需同时作用于这两个 `location`（或放在 server 级别公共生效）。
- **CSWSH 与主机名头**：Chromium 系浏览器（Chrome / Edge 等）在 WebSocket 握手上不发送 `Sec-Fetch-*` 头。WebUI 会从 `/api/auth/status` 读取随机令牌并在握手 URL 携带 `csrf` 参数，因此即使反代改写了 `Host` 或省略端口也能正常连接（前提是页面已在升级后刷新、且 `/api/auth/status` 未被缓存）。外部脚本直接连接 WebSocket 且不带该参数时，后端回退到 `Origin` / `Referer` 与 `Host` / `X-Forwarded-Host` 比对（无 `Origin` 的非浏览器客户端可直接握手）；建议保留 `Host $http_host` 和 `X-Forwarded-Host $http_host`。
- **未认证响应**：建议对未认证的 `/api/` 请求返回 `401` 或 `403`，避免 `302` 跳转到 HTML 登录页，否则前端会提示鉴权状态响应格式异常、反向代理认证可能已过期。不要为 `/api/` 配置宽松的 CORS 允许头或代答 `OPTIONS` 预检。若反代使用 Basic Auth，注意部分浏览器只在已缓存凭据时才在 WebSocket 握手上附带 `Authorization` 头，凭据过期或未缓存时 WebSocket 会被反代拒绝。
- **CSRF 防护仍然生效**：关闭内置鉴权后，后端仍会拒绝跨站来源的 HTTP 请求，并要求非 `GET` / `HEAD` / `OPTIONS` 请求携带固定请求头 `X-Requested-With: XMLHttpRequest`。WebUI 会自动携带；外部脚本在关闭鉴权后调用写接口时需手动加上，例如：

  ```bash
  # GET 请求无需额外请求头（若反代有鉴权，仍需通过反代认证）
  curl https://bili.example.com/api/videos

  # POST / PUT / DELETE 请求需要反代凭证（示例为 Basic Auth）和固定 CSRF 请求头
  curl -u 'proxy_user:proxy_pass' -X POST \
    -H 'X-Requested-With: XMLHttpRequest' \
    https://bili.example.com/api/task/download
  ```

切换鉴权模式或升级程序后，若页面仍在使用旧前端资源，刷新页面即可加载最新版本（注意：仅执行 `cargo build` 不会重新构建前端，release 构建前请先执行 `cd web && npm run build` 或 `just build`）。
