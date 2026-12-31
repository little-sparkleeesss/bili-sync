#!/usr/bin/env node
/**
 * Bilibili manga (manga.bilibili.com) signing / decryption sidecar.
 *
 * Commands:
 *   node manga-signer.cjs serve
 *   node manga-signer.cjs comic-detail '{"comic_id":25969}' [--buvid3 value]  (JSON via argv or MANGA_ARGS_STDIN=1)
 *   node manga-signer.cjs chapter-pages '{"ep_id":934687}'
 *   node manga-signer.cjs fetch-images '{"images":[{"url":"...","key":"...","out":"..."}],"concurrency":2}'
 *
 * Every response line on stdout is compact JSON with `api_calls` (Twirp API requests issued).
 * All logs go to stderr and never contain cookie, proxy password or full URL query strings.
 */

"use strict";

const fs = require("fs");
const os = require("os");
const path = require("path");
const http = require("http");
const https = require("https");
const tls = require("tls");
const net = require("net");
const crypto = require("crypto");
const readline = require("readline");
const vm = require("vm");

const DEFAULT_MANGA_ORIGIN = "https://manga.bilibili.com";

/** Origin override for offline tests; defaults to the real manga site. */
function mangaOrigin() {
  const override = String(process.env.MANGA_ORIGIN || "").trim();
  return override || DEFAULT_MANGA_ORIGIN;
}
const CANONICAL_QUERY = "device=pc&platform=web&nov=27&eot=812";
const URL_SUFFIX = "?device=pc&platform=web&ultra_sign={sign}&nov=27&a=810";
const UA =
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";
const DEFAULT_CACHE_DIR = process.env.MANGA_CACHE || path.join(os.homedir(), ".bili-sync", "manga");
let CACHE_DIR = DEFAULT_CACHE_DIR;
/** Site build constant (fallback SN candidate). */
const KNOWN_SN = "1E74C20E5720FBF3BB351965D7A9DFC1";
/** Fixed CryptoJS asset URL (used when detail.js has no candidate). */
const KNOWN_CRYPTO_URL =
  "https://activity.hdslb.com/blackboard/static/20250424/79521623691a9889a71defd0f4d0a43b/XdNhUHQNH1.js";
const META_VERSION = 4;
const REFRESH_FAIL_TTL_MS = 10 * 60 * 1000;
const PROBE_COMIC_ID = 25969;
const PROBE_SN_TIMEOUT_MS = 15000;
const CLEAR_IMAGE_KEYS_TIMEOUT_MS = 10000;

const SESSION = {
  cookie: process.env.MANGA_COOKIE || "",
  buvid3: process.env.MANGA_BUVID3 || "",
  proxy: process.env.MANGA_PROXY || process.env.HTTPS_PROXY || process.env.https_proxy || "",
  noProxy: process.env.MANGA_NO_PROXY || process.env.NO_PROXY || process.env.no_proxy || "",
};

/** Twirp API requests issued; reset to 0 at the start of each command. */
let TWIRP_REQUEST_COUNT = 0;
/** Total HTTP requests issued (redirects/CDN included); internal diagnostics only. */
let REQUEST_COUNT = 0;

function getApiCalls() {
  return TWIRP_REQUEST_COUNT;
}

function resetApiCalls() {
  TWIRP_REQUEST_COUNT = 0;
  REQUEST_COUNT = 0;
}

function applySessionArgs(input) {
  if (!input || typeof input !== "object") return;
  // `args` first, then top-level fields win when present.
  for (const src of [input.args, input]) {
    if (!src || typeof src !== "object") continue;
    if (typeof src.cookie === "string") SESSION.cookie = src.cookie;
    if (typeof src.buvid3 === "string") SESSION.buvid3 = src.buvid3;
    if (typeof src.proxy === "string") {
      if (src.proxy !== SESSION.proxy) resetProxyStateForTest();
      SESSION.proxy = src.proxy;
    }
    if (typeof src.no_proxy === "string") SESSION.noProxy = src.no_proxy;
    else if (typeof src.noProxy === "string") SESSION.noProxy = src.noProxy;
  }
}

function log(...args) {
  if (process.env.MANGA_QUIET) return;
  console.error("[manga]", ...args);
}

function ensureDir(dir) {
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  if (process.platform !== "win32") {
    try {
      fs.chmodSync(dir, 0o700);
    } catch (_) {
      /* ignore chmod failure */
    }
  }
}

function shortUrl(url) {
  const text = String(url || "");
  const cut = text.search(/[?#]/);
  return cut >= 0 ? text.slice(0, cut) : text;
}

/** Upgrade http:// to https:// (Bilibili CDN and API both support https). */
function normalizeUrl(url) {
  const text = String(url || "");
  if (/^http:\/\//i.test(text)) return "https://" + text.slice(7);
  if (text.startsWith("//")) return "https:" + text;
  return text;
}

/** Normalize proxy URL: missing scheme defaults to http://; non-http(s) schemes are rejected. */
function normalizeProxyUrl(raw) {
  const text = String(raw || "").trim();
  if (!text) return "";
  const withScheme = /^[a-zA-Z][a-zA-Z0-9+.-]*:\/\//.test(text) ? text : "http://" + text;
  const parsed = new URL(withScheme); // throws on invalid URL
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new Error("Unsupported proxy scheme " + parsed.protocol + " for " + redactProxyUrl(withScheme));
  }
  if (!parsed.hostname) {
    throw new Error("Proxy URL has no hostname: " + redactProxyUrl(withScheme));
  }
  return withScheme;
}

/** Redact username/password from a proxy URL for logs and error messages. */
function redactProxyUrl(raw) {
  const text = String(raw || "").trim();
  if (!text) return "";
  try {
    const withScheme = /^[a-zA-Z][a-zA-Z0-9+.-]*:\/\//.test(text) ? text : "http://" + text;
    const parsed = new URL(withScheme);
    const port = parsed.port ? ":" + parsed.port : "";
    const pathPart = parsed.pathname && parsed.pathname !== "/" ? parsed.pathname : "";
    return parsed.protocol + "//" + parsed.hostname + port + pathPart;
  } catch (_) {
    return String(text)
      .replace(/:\/\/[^/@\s]*@/g, "://")
      .replace(/^[^/@\s]+@/, "");
  }
}

function isIpLiteral(host) {
  const text = String(host || "").replace(/^\[|\]$/g, "");
  return net.isIP(text) !== 0;
}

/** Strip surrounding IPv6 brackets from a host before using it for connections/TLS. */
function bareHost(host) {
  return String(host || "").replace(/^\[|\]$/g, "");
}

/** Format a host for use in an HTTP authority (IPv6 literals must be bracketed). */
function formatAuthorityHost(host) {
  const text = bareHost(host);
  return text.includes(":") ? "[" + text + "]" : text;
}

// TLS options that callers may pass to https.request()/the proxy agent and that
// must survive the manual CONNECT + tls.connect() tunnel path.
const TLS_OPTION_KEYS = Object.freeze([
  "ca",
  "cert",
  "key",
  "pfx",
  "passphrase",
  "rejectUnauthorized",
  "checkServerIdentity",
  "minVersion",
  "maxVersion",
  "ciphers",
  "sigalgs",
  "secureProtocol",
  "secureOptions",
  "ecdhCurve",
  "dhparam",
  "ALPNProtocols",
  "secureContext",
  "honorCipherOrder",
  "session",
  "sessionIdContext",
  "ticketKeys",
  "pskCallback",
  "enableTrace",
  "allowPartialTrustChain",
  "clientCertEngine",
  "privateKeyEngine",
  "privateKeyIdentifier",
  "highWaterMark",
]);

function copyTlsOptions(source, target, includeServername) {
  if (!source || typeof source !== "object") return target;
  for (const key of TLS_OPTION_KEYS) {
    if (source[key] !== undefined) target[key] = source[key];
  }
  if (includeServername && source.servername !== undefined) target.servername = source.servername;
  return target;
}

function safeName(name, fallback) {
  const base = String(name || "")
    .split(/[\\/]/)
    .pop()
    .replace(/[^A-Za-z0-9._-]/g, "_");
  return base && base !== "." && base !== ".." ? base : fallback;
}

// ---------------------------------------------------------------- HTTP & proxy

let PROXY_AGENT = null;
let PROXY_ERROR = null;
let PROXY_READY = false;
let PROXY_CACHE_KEY = null;

function resetProxyStateForTest() {
  PROXY_AGENT = null;
  PROXY_ERROR = null;
  PROXY_READY = false;
  PROXY_CACHE_KEY = null;
}

function decodeUrlComponent(value) {
  if (!value) return "";
  try {
    return decodeURIComponent(value);
  } catch (_) {
    return value;
  }
}

function normalizeNoProxyPattern(entry) {
  let pattern = String(entry || "").trim().toLowerCase();
  if (!pattern) return "";
  if (pattern === "*") return "*";
  if (pattern.startsWith("[")) {
    const end = pattern.indexOf("]");
    if (end >= 0) pattern = pattern.slice(1, end);
  } else if (pattern.indexOf(":") >= 0) {
    pattern = pattern.slice(0, pattern.indexOf(":"));
  }
  return pattern.replace(/^\*\./, "").replace(/^\./, "");
}

function shouldBypassProxy(hostname, noProxyValue) {
  const host = String(hostname || "")
    .toLowerCase()
    .replace(/^\[|\]$/g, "");
  if (!host) return false;
  const raw = typeof noProxyValue === "string" ? noProxyValue : SESSION.noProxy;
  const entries = String(raw || "").split(/[\s,]+/);
  for (const entry of entries) {
    const pattern = normalizeNoProxyPattern(entry);
    if (!pattern) continue;
    if (pattern === "*" || host === pattern || host.endsWith("." + pattern)) return true;
  }
  return false;
}

function proxyAgent() {
  const cacheKey = String(SESSION.proxy || "");
  if (PROXY_READY && PROXY_CACHE_KEY === cacheKey) {
    if (PROXY_ERROR) throw PROXY_ERROR;
    return PROXY_AGENT;
  }
  resetProxyStateForTest();
  PROXY_READY = true;
  PROXY_CACHE_KEY = cacheKey;
  let raw;
  try {
    raw = normalizeProxyUrl(cacheKey);
  } catch (e) {
    PROXY_ERROR = e instanceof Error ? e : new Error(String(e));
    throw PROXY_ERROR;
  }
  if (!raw) {
    PROXY_AGENT = null;
    return null;
  }
  const proxy = new URL(raw);
  // WHATWG URL keeps username/password percent-encoded; decode for Basic auth.
  const username = decodeUrlComponent(proxy.username);
  const password = decodeUrlComponent(proxy.password);
  const proxyIsHttps = proxy.protocol === "https:";
  const proxyPort = proxy.port ? Number(proxy.port) : proxyIsHttps ? 443 : 80;
  const proxyModule = proxyIsHttps ? https : http;
  const agent = new https.Agent({ keepAlive: false });
  agent.createConnection = (opts, cb) => {
    // Agent.createConnection must call cb at most once (once guard + listener cleanup after secureConnect).
    let done = false;
    let creq = null;
    let tlsSocket = null;
    let rawSocket = null;
    const finish = (err, socket) => {
      if (done) return;
      done = true;
      clearTimeout(handshakeTimer);
      if (tlsSocket) {
        tlsSocket.removeListener("error", onTlsError);
        tlsSocket.removeListener("secureConnect", onSecureConnect);
      }
      if (err && creq) creq.destroy();
      cb(err, socket);
    };
    const cleanupSockets = () => {
      if (tlsSocket) tlsSocket.destroy();
      if (rawSocket) rawSocket.destroy();
    };
    const onConnectError = (e) => {
      cleanupSockets();
      finish(e);
    };
    const onTlsError = (e) => {
      cleanupSockets();
      finish(e);
    };
    const handshakeTimer = setTimeout(() => {
      cleanupSockets();
      if (creq) creq.destroy();
      finish(new Error("Proxy CONNECT/TLS handshake timed out (30s)"));
    }, 30000);
    const onSecureConnect = () => {
      finish(null, tlsSocket);
    };
    const headers = {};
    if (username || password) {
      headers["Proxy-Authorization"] = "Basic " + Buffer.from(username + ":" + password).toString("base64");
    }
    const proxyHost = bareHost(proxy.hostname);
    const targetHost = bareHost(opts.host || opts.hostname || opts.servername || "");
    const connectOptions = {
      host: proxyHost,
      port: proxyPort,
      method: "CONNECT",
      path: formatAuthorityHost(targetHost) + ":" + (opts.port || 443),
      headers: headers,
    };
    if (proxyIsHttps && !isIpLiteral(proxyHost)) connectOptions.servername = proxyHost;
    try {
      creq = proxyModule.request(connectOptions);
    } catch (e) {
      cleanupSockets();
      finish(e);
      return;
    }
    creq.on("error", onConnectError);
    creq.on("connect", (res, socket) => {
      if (done) {
        socket.destroy();
        return;
      }
      rawSocket = socket;
      if (res.statusCode !== 200) {
        socket.destroy();
        finish(new Error("Proxy CONNECT failed with HTTP " + res.statusCode));
        return;
      }
      try {
        const tlsOpts = { socket: socket };
        copyTlsOptions(opts, tlsOpts, false);
        if (targetHost) tlsOpts.host = targetHost;
        if (targetHost && !isIpLiteral(targetHost)) {
          const requestedServername =
            typeof opts.servername === "string" && opts.servername ? opts.servername : "";
          tlsOpts.servername = requestedServername || targetHost;
        }
        tlsSocket = tls.connect(tlsOpts);
        tlsSocket.once("secureConnect", onSecureConnect);
        tlsSocket.once("error", onTlsError);
      } catch (e) {
        cleanupSockets();
        finish(e);
      }
    });
    creq.end();
  };
  log("Using proxy " + redactProxyUrl(raw));
  PROXY_AGENT = agent;
  return PROXY_AGENT;
}

const REQUEST_TIMEOUT_MS = 60000;
const REQUEST_TOTAL_TIMEOUT_MS = (() => {
  const raw = Number(process.env.MANGA_REQUEST_TOTAL_TIMEOUT_MS);
  return Number.isFinite(raw) && raw > 0 ? raw : 60000;
})();
const MAX_REDIRECTS = 5;
const MAX_RESPONSE_BYTES = 128 * 1024 * 1024;

function requestOnce(target, options, body) {
  return new Promise((resolve, reject) => {
    const opts = {
      method: (options && options.method) || "GET",
      headers: Object.assign(
        { "User-Agent": UA, Referer: mangaOrigin() + "/" },
        (options && options.headers) || {}
      ),
    };
    copyTlsOptions(options, opts, true);
    const overrideTotal = Number(options && options.totalTimeoutMs);
    const totalTimeoutMs =
      Number.isFinite(overrideTotal) && overrideTotal > 0 ? overrideTotal : REQUEST_TOTAL_TIMEOUT_MS;
    const overrideMaxBytes = Number(options && options.maxBytes);
    const maxBytes =
      Number.isFinite(overrideMaxBytes) && overrideMaxBytes > 0 ? overrideMaxBytes : MAX_RESPONSE_BYTES;
    let hostname = "";
    try {
      hostname = new URL(target).hostname;
    } catch (e) {
      reject(e);
      return;
    }
    if (!shouldBypassProxy(hostname, options && options.noProxy)) {
      try {
        const agent = proxyAgent();
        if (agent) opts.agent = agent;
      } catch (e) {
        reject(e);
        return;
      }
    }
    let settled = false;
    let totalTimer = null;
    const end = (fn, value) => {
      if (settled) return;
      settled = true;
      if (totalTimer) {
        clearTimeout(totalTimer);
        totalTimer = null;
      }
      fn(value);
    };
    let req;
    try {
      req = https.request(target, opts, (res) => {
        const chunks = [];
        let received = 0;
        let ended = false;
        res.on("data", (c) => {
          if (settled) return;
          received += c.length;
          if (received > maxBytes) {
            const tooLarge = new Error("Response exceeded maximum size limit (" + maxBytes + " bytes)");
            chunks.length = 0;
            end(reject, tooLarge);
            try {
              req.destroy();
            } catch (_) {
              /* ignore */
            }
            return;
          }
          chunks.push(c);
        });
        res.on("end", () => {
          ended = true;
          end(resolve, { status: res.statusCode, headers: res.headers, buf: Buffer.concat(chunks) });
        });
        res.on("error", (e) => end(reject, e));
        res.on("aborted", () => end(reject, new Error("Response aborted")));
        res.on("close", () => {
          if (!ended) end(reject, new Error("Response closed prematurely"));
        });
      });
    } catch (e) {
      end(reject, e);
      return;
    }
    totalTimer = setTimeout(() => {
      if (!settled) {
        req.destroy(new Error("Request timed out (" + Math.round(totalTimeoutMs / 1000) + "s total)"));
      }
    }, totalTimeoutMs);
    req.setTimeout(REQUEST_TIMEOUT_MS, () => {
      req.destroy(new Error("Request timed out (" + Math.round(REQUEST_TIMEOUT_MS / 1000) + "s)"));
    });
    req.on("error", (e) => end(reject, e));
    try {
      if (body) req.write(body);
      req.end();
    } catch (e) {
      end(reject, e);
      try {
        req.destroy();
      } catch (_) {
        /* ignore */
      }
    }
  });
}

async function request(url, options, body, redirectCount, deadline) {
  options = options || {};
  redirectCount = redirectCount || 0;
  REQUEST_COUNT++;
  const target = normalizeUrl(url);
  if (deadline === undefined) {
    const overrideTotal = Number(options.totalTimeoutMs);
    const totalTimeoutMs =
      Number.isFinite(overrideTotal) && overrideTotal > 0 ? overrideTotal : REQUEST_TOTAL_TIMEOUT_MS;
    deadline = Date.now() + totalTimeoutMs;
  }
  const remaining = deadline - Date.now();
  if (remaining <= 0) {
    throw new Error("Request timed out (total timeout budget exhausted)");
  }
  const res = await requestOnce(target, Object.assign({}, options, { totalTimeoutMs: remaining }), body);
  if ([301, 302, 303, 307, 308].includes(res.status) && res.headers && res.headers.location) {
    if (redirectCount >= MAX_REDIRECTS) {
      throw new Error("Too many redirects: " + shortUrl(target));
    }
    let nextTarget;
    try {
      nextTarget = normalizeUrl(new URL(res.headers.location, target).toString());
    } catch (_) {
      throw new Error("Invalid redirect URL from: " + shortUrl(target));
    }
    let nextOptions = options;
    let nextBody = body;
    const method = String(options.method || "GET").toUpperCase();
    if (res.status === 303 || ((res.status === 301 || res.status === 302) && method === "POST")) {
      const headers = Object.assign({}, options.headers || {});
      for (const key of Object.keys(headers)) {
        if (key.toLowerCase() === "content-length") delete headers[key];
      }
      nextOptions = Object.assign({}, options, { method: "GET", headers });
      nextBody = undefined;
    }
    let currentOrigin = "";
    let nextOrigin = "";
    try {
      currentOrigin = new URL(target).origin;
      nextOrigin = new URL(nextTarget).origin;
    } catch (_) {
      /* ignore origin parse failure */
    }
    if (currentOrigin && nextOrigin && currentOrigin !== nextOrigin) {
      const headers = Object.assign({}, nextOptions.headers || {});
      for (const key of Object.keys(headers)) {
        const lower = key.toLowerCase();
        if (lower === "cookie" || lower === "authorization") delete headers[key];
      }
      nextOptions = Object.assign({}, nextOptions, { headers });
    }
    return request(nextTarget, nextOptions, nextBody, redirectCount + 1, deadline);
  }
  return res;
}

function isRiskControlCode(code) {
  return code === -352 || code === -412;
}

function httpStatusError(prefix, status, url) {
  const msg = prefix + " HTTP " + status + ": " + shortUrl(url);
  if (status === 412) return new Error("[risk-control] " + msg);
  return new Error(msg);
}

function isRiskControlError(error) {
  const message = error && error.message !== undefined ? String(error.message) : String(error || "");
  return message.indexOf("[risk-control]") >= 0;
}

function riskControlError(error) {
  const raw = error && error.message !== undefined ? String(error.message) : String(error || "");
  const safe = sanitizeErrorMessage(raw);
  return new Error(safe.indexOf("[risk-control]") === 0 ? safe : "[risk-control] " + safe);
}

async function fetchText(url) {
  const res = await request(url);
  if (res.status !== 200) throw httpStatusError("Fetch failed", res.status, url);
  return res.buf.toString("utf8");
}

async function fetchBinary(url) {
  const res = await request(url);
  if (res.status !== 200) throw httpStatusError("Download failed", res.status, url);
  return res.buf;
}

function cookieHeader() {
  return SESSION.cookie || "";
}

function parseCookies(cookie) {
  const out = {};
  for (const part of String(cookie || "").split(";")) {
    const item = part.trim();
    if (!item) continue;
    const eq = item.indexOf("=");
    if (eq <= 0) continue;
    const key = item.slice(0, eq);
    let value = item.slice(eq + 1);
    try {
      value = decodeURIComponent(value);
    } catch (_) {
      /* keep raw value */
    }
    out[key] = value;
  }
  return out;
}

function buvid3() {
  const mc = parseCookies(cookieHeader());
  return mc.buvid3 || SESSION.buvid3 || "";
}

// ---------------------------------------------------------------- Asset extraction

/** 从 detail 页面 HTML 里找 bili.*.js / detail.*.js 的完整 URL */
function parseScriptAssets(html) {
  const urls = [];
  const re = /(?:https?:)?\/\/[^"'\s<>\\]+?\/static\/js\/(?:bili|detail)\.[A-Za-z0-9_-]+\.js/g;
  const seen = new Set();
  for (const m of html.match(re) || []) {
    const url = m.startsWith("//") ? "https:" + m : m;
    if (!seen.has(url)) {
      seen.add(url);
      urls.push(url);
    }
  }
  const baseName = (url) => url.slice(url.lastIndexOf("/") + 1);
  return {
    biliUrl: urls.find((u) => baseName(u).startsWith("bili.")) || "",
    detailUrl: urls.find((u) => baseName(u).startsWith("detail.")) || "",
  };
}

/**
 * 从 webpack bundle 里切出一个模块的箭头函数体(bili.*.js 里所有模块都在一个对象字面量里).
 *
 * 不能只按引号切分:模块里会出现带引号的正则字面量(如 /['"]/),会被误当成字符串开头;
 * 这里用一个小型词法扫描器同时识别单/双/模板字符串,注释与正则字面量.
 */
function extractModuleBody(source, moduleName) {
  const head = new RegExp(moduleName + "\\s*:\\s*\\([^)]*\\)\\s*=>\\s*\\{");
  const m = head.exec(source);
  if (!m) return null;
  const start = m.index + m[0].length;
  let i = start;
  let depth = 1;
  let mode = "code";
  while (i < source.length) {
    const ch = source[i];
    const nx = source[i + 1];
    if (mode === "code") {
      if (ch === "/" && nx === "/") {
        mode = "line";
        i += 2;
        continue;
      }
      if (ch === "/" && nx === "*") {
        mode = "block";
        i += 2;
        continue;
      }
      if (ch === '"' || ch === "'" || ch === "`") {
        mode = ch;
        i++;
        continue;
      }
      if (ch === "/" && regexAllowed(source, i)) {
        mode = "regex";
        i++;
        continue;
      }
      if (ch === "{") depth++;
      else if (ch === "}") {
        depth--;
        if (depth === 0) return source.slice(start, i);
      }
      i++;
    } else if (mode === "line") {
      if (ch === "\n") mode = "code";
      i++;
    } else if (mode === "block") {
      if (ch === "*" && nx === "/") {
        mode = "code";
        i += 2;
      } else {
        i++;
      }
    } else if (mode === "regex") {
      if (ch === "\\") {
        i += 2;
        continue;
      }
      if (ch === "[") {
        i++;
        while (i < source.length && source[i] !== "]") {
          if (source[i] === "\\") i++;
          i++;
        }
        i++;
        continue;
      }
      if (ch === "/") mode = "code";
      i++;
    } else {
      // 字符串 / 模板字符串
      if (ch === "\\") {
        i += 2;
        continue;
      }
      if (ch === mode) mode = "code";
      i++;
    }
  }
  return null;
}

/** 依据前一个有效 token 判断 `/` 是正则开头还是除号 */
function regexAllowed(source, index) {
  let j = index - 1;
  while (j >= 0 && /\s/.test(source[j])) j--;
  if (j < 0) return true;
  const ch = source[j];
  if ("([{,;:=!&|?+-*%^~<>".includes(ch)) return true;
  if (/[A-Za-z0-9_$]/.test(ch)) {
    let k = j;
    while (k >= 0 && /[A-Za-z0-9_$]/.test(source[k])) k--;
    const word = source.slice(k + 1, j + 1);
    return [
      "return",
      "typeof",
      "instanceof",
      "in",
      "of",
      "new",
      "delete",
      "void",
      "throw",
      "case",
      "do",
      "else",
      "yield",
      "await",
    ].includes(word);
  }
  return false;
}

function normalizeBase(raw) {
  let base = String(raw || "").trim();
  if (base.startsWith("//")) base = "https:" + base;
  if (!base.endsWith("/")) base += "/";
  return base;
}

/** 从 bili.*.js / detail.*.js 提取新版签名所需的全部资源坐标 */
function extractAssets(biliJs, detailJs) {
  let wasmName = "";
  const chunk = biliJs.match(/nPab\s*:\s*\([^)]*\)\s*=>\s*\{[^}]*\}/);
  if (chunk) {
    const m = chunk[0].match(/"([^"]+\.wasm)"/);
    if (m) wasmName = m[1];
  }
  if (!wasmName) {
    const m = biliJs.match(/\.exports\s*=\s*n\.p\s*\+\s*"([^"]+\.wasm)"/);
    if (m) wasmName = m[1];
  }
  if (!wasmName) throw new Error("未从 bili.js 提取到 wasm 文件名(站点可能已改版)");

  let base = "";
  const baseMatch = biliJs.match(/["'](\/\/[^"']*manga-pc\/)static\/js\//);
  if (baseMatch) base = baseMatch[1];
  if (!base) {
    const m = detailJs.match(/\/\/[A-Za-z0-9.-]+\/bfs\/manga-static\/manga-pc\//);
    if (m) base = m[0];
  }
  if (!base) throw new Error("未从站点脚本提取到静态资源 publicPath(站点可能已改版)");
  base = normalizeBase(base);

  const fpMatches = [...new Set(detailJs.match(/fingerprint\.[0-9a-f]{6,}\.js/g) || [])];
  const clMatches = [...new Set(detailJs.match(/client\.[0-9a-f]{6,}\.js/g) || [])];
  const fingerprintName = fpMatches[0] || "";
  const clientName = clMatches[0] || "";
  if (!fingerprintName || !clientName) {
    throw new Error("未从 detail.js 提取到 M2 SDK 脚本文件名(fingerprint/client,站点可能已改版)");
  }

  let cryptoUrl = "";
  const jsUrls = detailJs.match(/https?:\/\/[^"'\\\s]+?\.js/g) || [];
  cryptoUrl = normalizeUrl(
    jsUrls.find((u) => /activity\.hdslb\.com|blackboard\/static/.test(u)) ||
      (jsUrls.includes(KNOWN_CRYPTO_URL) ? KNOWN_CRYPTO_URL : "") ||
      KNOWN_CRYPTO_URL
  );

  const spNKBody = extractModuleBody(biliJs, "spNK");
  if (!spNKBody || spNKBody.length < 1000) {
    throw new Error("未从 bili.js 提取到 spNK 模块(站点可能已改版)");
  }

  // 候选顺序:显式指定的 MANGA_SN > 已知常量 > detail.js 中扫到的 32 位十六进制串.
  // 没有 Cookie 时无法逐条验证请求,必须优先使用已知/指定常量,避免误把页面里其它哈希当成 SN.
  const snSet = new Set();
  const envSn = (process.env.MANGA_SN || "").trim();
  if (envSn) snSet.add(envSn);
  snSet.add(KNOWN_SN);
  for (const m of detailJs.match(/\b[0-9A-F]{32}\b/g) || []) snSet.add(m);
  const snCandidates = [...snSet];

  let cryptoFile = "";
  if (cryptoUrl) {
    try {
      cryptoFile = safeName(new URL(cryptoUrl).pathname, "crypto.js");
    } catch (e) {
      cryptoFile = "crypto.js";
    }
  }

  return {
    base,
    wasmName,
    fingerprintName,
    clientName,
    cryptoUrl,
    cryptoFile,
    spNKBody,
    snCandidates,
  };
}

// ---------------------------------------------------------------- Browser stubs / SDK runtime

function contextBootstrap() {
  const g = globalThis;
  const __Promise = Promise;
  const __Object = Object;
  const __Array = Array;
  const __String = String;
  const __Error = Error;
  const __Math = Math;
  const __Date = Date;
  const __Number = Number;
  const __hasOwn = __Object.prototype.hasOwnProperty;
  const __isInteger = __Number.isInteger;
  const __noop = function () {};

  // ---- UTF-8 编解码 ----
  function utf8Encode(str) {
    const out = [];
    for (let i = 0; i < str.length; i++) {
      let code = str.charCodeAt(i);
      if (code >= 0xd800 && code <= 0xdbff && i + 1 < str.length) {
        const next = str.charCodeAt(i + 1);
        if (next >= 0xdc00 && next <= 0xdfff) {
          code = 0x10000 + ((code - 0xd800) << 10) + (next - 0xdc00);
          i++;
        }
      }
      if (code >= 0xd800 && code <= 0xdfff) code = 0xfffd;
      if (code < 0x80) out.push(code);
      else if (code < 0x800) out.push(0xc0 | (code >> 6), 0x80 | (code & 63));
      else if (code < 0x10000) out.push(0xe0 | (code >> 12), 0x80 | ((code >> 6) & 63), 0x80 | (code & 63));
      else out.push(0xf0 | (code >> 18), 0x80 | ((code >> 12) & 63), 0x80 | ((code >> 6) & 63), 0x80 | (code & 63));
    }
    return new Uint8Array(out);
  }
  function utf8Decode(bytes) {
    let out = "";
    let i = 0;
    while (i < bytes.length) {
      const b = bytes[i++];
      let code;
      if (b < 0x80) code = b;
      else if ((b & 0xe0) === 0xc0) code = ((b & 31) << 6) | (bytes[i++] & 63);
      else if ((b & 0xf0) === 0xe0) code = ((b & 15) << 12) | ((bytes[i++] & 63) << 6) | (bytes[i++] & 63);
      else if ((b & 0xf8) === 0xf0) {
        code = ((b & 7) << 18) | ((bytes[i++] & 63) << 12) | ((bytes[i++] & 63) << 6) | (bytes[i++] & 63);
      } else {
        code = 0xfffd;
      }
      if (code > 0xffff) {
        code -= 0x10000;
        out += String.fromCharCode(0xd800 + (code >> 10), 0xdc00 + (code & 1023));
      } else {
        out += String.fromCharCode(code);
      }
    }
    return out;
  }
  function utf8BytesView(input) {
    if (!input) return null;
    if (input instanceof ArrayBuffer) return new Uint8Array(input);
    if (ArrayBuffer.isView && ArrayBuffer.isView(input)) {
      return new Uint8Array(input.buffer, input.byteOffset || 0, input.byteLength);
    }
    if (typeof input.byteLength === "number" && typeof input.buffer === "undefined") {
      return new Uint8Array(input);
    }
    if (typeof input.length === "number") return input;
    return null;
  }
  function TextEncoder() {}
  TextEncoder.prototype.encode = function (str) {
    return utf8Encode(__String(str));
  };
  TextEncoder.prototype.encodeInto = function (str, dest) {
    const text = __String(str);
    const destLen = dest && typeof dest.length === "number" ? dest.length : 0;
    let read = 0;
    let written = 0;
    while (read < text.length) {
      const first = text.charCodeAt(read);
      let code = first;
      let units = 1;
      if (first >= 0xd800 && first <= 0xdbff) {
        if (read + 1 < text.length) {
          const next = text.charCodeAt(read + 1);
          if (next >= 0xdc00 && next <= 0xdfff) {
            units = 2;
            code = 0x10000 + ((first - 0xd800) << 10) + (next - 0xdc00);
          } else {
            code = 0xfffd;
          }
        } else {
          code = 0xfffd;
        }
      } else if (first >= 0xdc00 && first <= 0xdfff) {
        code = 0xfffd;
      }
      let need;
      let b0 = 0;
      let b1 = 0;
      let b2 = 0;
      let b3 = 0;
      if (code < 0x80) {
        need = 1;
        b0 = code;
      } else if (code < 0x800) {
        need = 2;
        b0 = 0xc0 | (code >> 6);
        b1 = 0x80 | (code & 63);
      } else if (code < 0x10000) {
        need = 3;
        b0 = 0xe0 | (code >> 12);
        b1 = 0x80 | ((code >> 6) & 63);
        b2 = 0x80 | (code & 63);
      } else {
        need = 4;
        b0 = 0xf0 | (code >> 18);
        b1 = 0x80 | ((code >> 12) & 63);
        b2 = 0x80 | ((code >> 6) & 63);
        b3 = 0x80 | (code & 63);
      }
      if (written + need > destLen) break;
      dest[written++] = b0;
      if (need > 1) dest[written++] = b1;
      if (need > 2) dest[written++] = b2;
      if (need > 3) dest[written++] = b3;
      read += units;
    }
    return { read: read, written: written };
  };
  function TextDecoder() {}
  TextDecoder.prototype.decode = function (bytes) {
    if (!bytes) return "";
    const view = utf8BytesView(bytes);
    if (!view) return "";
    return utf8Decode(view);
  };
  g.TextEncoder = TextEncoder;
  g.TextDecoder = TextDecoder;

  // ---- Base64 ----
  const B64_CHARS = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  const B64_LOOKUP = new Int16Array(256);
  for (let i = 0; i < 256; i++) B64_LOOKUP[i] = -1;
  for (let i = 0; i < B64_CHARS.length; i++) B64_LOOKUP[B64_CHARS.charCodeAt(i)] = i;
  function b64Decode(text) {
    const clean = __String(text).replace(/[^A-Za-z0-9+/=]/g, "");
    let len = clean.length;
    while (len > 0 && clean[len - 1] === "=") len--;
    const outLen = __Math.floor((len * 6) / 8);
    const out = new Uint8Array(outLen);
    let acc = 0;
    let bits = 0;
    let pos = 0;
    for (let i = 0; i < len; i++) {
      const v = B64_LOOKUP[clean.charCodeAt(i)];
      if (v < 0) continue;
      acc = ((acc << 6) | v) & 0xffffff;
      bits += 6;
      if (bits >= 8) {
        bits -= 8;
        if (pos < outLen) out[pos++] = (acc >> bits) & 0xff;
      }
    }
    return out;
  }
  function b64Encode(bytes) {
    let out = "";
    for (let i = 0; i < bytes.length; i += 3) {
      const b0 = bytes[i] & 0xff;
      const b1 = i + 1 < bytes.length ? bytes[i + 1] & 0xff : 0;
      const b2 = i + 2 < bytes.length ? bytes[i + 2] & 0xff : 0;
      out += B64_CHARS[b0 >> 2];
      out += B64_CHARS[((b0 & 3) << 4) | (b1 >> 4)];
      out += i + 1 < bytes.length ? B64_CHARS[((b1 & 15) << 2) | (b2 >> 6)] : "=";
      out += i + 2 < bytes.length ? B64_CHARS[b2 & 63] : "=";
    }
    return out;
  }
  g.atob = function (text) {
    const bytes = b64Decode(text);
    let out = "";
    for (let i = 0; i < bytes.length; i++) out += String.fromCharCode(bytes[i]);
    return out;
  };
  g.btoa = function (text) {
    const str = __String(text);
    const bytes = new Uint8Array(str.length);
    for (let i = 0; i < str.length; i++) bytes[i] = str.charCodeAt(i) & 0xff;
    return b64Encode(bytes);
  };
  g.__decodeBase64 = b64Decode;

  // ---- 控制台(不向宿主 stdout 输出,避免破坏 sidecar 的单行 JSON 契约)----
  g.console = {
    log: __noop,
    info: __noop,
    warn: __noop,
    error: __noop,
    debug: __noop,
    trace: __noop,
    dir: __noop,
    table: __noop,
    time: __noop,
    timeEnd: __noop,
    group: __noop,
    groupEnd: __noop,
  };

  // ---- 定时器(由宿主在等待上下文 Promise 时泵送)----
  const timers = [];
  let timerSeq = 1;
  function addTimer(fn, delay, args, interval) {
    const id = timerSeq++;
    const wait = __Math.max(interval ? 1 : 0, __Number(delay) || 0);
    timers.push({ id: id, fn: fn, args: args, due: __Date.now() + wait, interval: interval ? wait : 0 });
    return id;
  }
  function removeTimer(id) {
    for (let i = timers.length - 1; i >= 0; i--) {
      if (timers[i].id === id) timers.splice(i, 1);
    }
  }
  const setTimeoutImpl = function (fn, delay) {
    return addTimer(fn, delay, __Array.prototype.slice.call(arguments, 2), false);
  };
  g.setTimeout = setTimeoutImpl;
  g.setInterval = function (fn, delay) {
    return addTimer(fn, delay, __Array.prototype.slice.call(arguments, 2), true);
  };
  g.clearTimeout = removeTimer;
  g.clearInterval = removeTimer;
  g.requestAnimationFrame = function (cb) {
    return setTimeoutImpl(function () {
      cb(__Date.now());
    }, 16);
  };
  g.cancelAnimationFrame = removeTimer;
  g.queueMicrotask = function (cb) {
    __Promise.resolve().then(cb);
  };
  g.__pumpTimers = function () {
    const now = __Date.now();
    const due = [];
    for (let i = 0; i < timers.length; i++) {
      if (timers[i].due <= now) due.push(timers[i]);
    }
    for (let i = 0; i < due.length; i++) {
      const timer = due[i];
      let active = false;
      for (let j = 0; j < timers.length; j++) {
        if (timers[j] === timer) {
          active = true;
          break;
        }
      }
      if (!active) continue;
      if (timer.interval) timer.due = now + timer.interval;
      else removeTimer(timer.id);
      try {
        if (typeof timer.fn === "function") timer.fn.apply(undefined, timer.args);
      } catch (e) {
        /* ignore timer callback errors */
      }
    }
    let next = -1;
    for (let i = 0; i < timers.length; i++) {
      const diff = timers[i].due - __Date.now();
      if (next < 0 || diff < next) next = diff;
    }
    return next;
  };
  g.__hasPendingTimers = function () {
    return timers.length > 0;
  };
  g.__nextTimerDelay = function () {
    let next = -1;
    const now = __Date.now();
    for (let i = 0; i < timers.length; i++) {
      const diff = timers[i].due - now;
      if (next < 0 || diff < next) next = diff;
    }
    return next < 0 ? 0 : next;
  };

  // ---- 其它 Web API 桩(全部在上下文 realm 内实现)----
  const perfStart = __Date.now();
  g.performance = {
    now: function () {
      return __Date.now() - perfStart;
    },
  };
  class DOMException extends __Error {
    constructor(message, name) {
      super(message);
      this.name = name || "Error";
    }
  }
  g.DOMException = DOMException;

  function decodeQueryComponent(value) {
    const text = __String(value).replace(/\+/g, " ");
    try {
      return decodeURIComponent(text);
    } catch (e) {
      return text;
    }
  }
  function encodeQueryComponent(value) {
    return encodeURIComponent(__String(value))
      .replace(/%20/g, "+")
      .replace(/[!'()*]/g, function (ch) {
        return "%" + ch.charCodeAt(0).toString(16).toUpperCase();
      });
  }
  class URLSearchParams {
    constructor(init) {
      this._entries = [];
      if (init === undefined || init === null) return;
      if (typeof init === "string") {
        const query = init.replace(/^\?/, "");
        if (!query) return;
        const parts = query.split("&");
        for (let i = 0; i < parts.length; i++) {
          if (!parts[i]) continue;
          const eq = parts[i].indexOf("=");
          const key = eq >= 0 ? parts[i].slice(0, eq) : parts[i];
          const value = eq >= 0 ? parts[i].slice(eq + 1) : "";
          this._entries.push([decodeQueryComponent(key), decodeQueryComponent(value)]);
        }
        return;
      }
      if (__Array.isArray(init)) {
        for (let i = 0; i < init.length; i++) {
          this._entries.push([__String(init[i][0]), __String(init[i][1])]);
        }
        return;
      }
      if (typeof init === "object" && __Array.isArray(init._entries)) {
        for (let i = 0; i < init._entries.length; i++) {
          this._entries.push([init._entries[i][0], init._entries[i][1]]);
        }
        return;
      }
      if (typeof init === "object") {
        const keys = __Object.keys(init);
        for (let i = 0; i < keys.length; i++) this._entries.push([keys[i], __String(init[keys[i]])]);
      }
    }
    append(key, value) {
      this._entries.push([__String(key), __String(value)]);
    }
    set(key, value) {
      const k = __String(key);
      const v = __String(value);
      let replaced = false;
      const next = [];
      for (let i = 0; i < this._entries.length; i++) {
        if (this._entries[i][0] === k) {
          if (!replaced) {
            next.push([k, v]);
            replaced = true;
          }
        } else {
          next.push(this._entries[i]);
        }
      }
      if (!replaced) next.push([k, v]);
      this._entries = next;
    }
    get(key) {
      const k = __String(key);
      for (let i = 0; i < this._entries.length; i++) {
        if (this._entries[i][0] === k) return this._entries[i][1];
      }
      return null;
    }
    getAll(key) {
      const k = __String(key);
      const out = [];
      for (let i = 0; i < this._entries.length; i++) {
        if (this._entries[i][0] === k) out.push(this._entries[i][1]);
      }
      return out;
    }
    has(key) {
      return this.get(key) !== null;
    }
    delete(key) {
      const k = __String(key);
      this._entries = this._entries.filter(function (pair) {
        return pair[0] !== k;
      });
    }
    forEach(callback) {
      for (let i = 0; i < this._entries.length; i++) {
        callback(this._entries[i][1], this._entries[i][0], this);
      }
    }
    entries() {
      return this._entries[Symbol.iterator]();
    }
    keys() {
      return this._entries
        .map(function (pair) {
          return pair[0];
        })
        [Symbol.iterator]();
    }
    values() {
      return this._entries
        .map(function (pair) {
          return pair[1];
        })
        [Symbol.iterator]();
    }
    toString() {
      const parts = [];
      for (let i = 0; i < this._entries.length; i++) {
        parts.push(encodeQueryComponent(this._entries[i][0]) + "=" + encodeQueryComponent(this._entries[i][1]));
      }
      return parts.join("&");
    }
    [Symbol.iterator]() {
      return this.entries();
    }
  }
  g.URLSearchParams = URLSearchParams;
  function decodeUrlPart(value) {
    try {
      return decodeURIComponent(value);
    } catch (e) {
      return value;
    }
  }
  class URL {
    constructor(input, base) {
      let text = __String(input);
      if (base !== undefined && base !== null && !/^[A-Za-z][A-Za-z0-9+.-]*:/.test(text)) {
        const baseText = __String(base);
        const baseMatch = /^([A-Za-z][A-Za-z0-9+.-]*:)\/\/([^/?#]*)([^?#]*)/.exec(baseText);
        if (baseMatch) {
          if (text.startsWith("//")) text = baseMatch[1] + text;
          else if (text.startsWith("/")) text = baseMatch[1] + "//" + baseMatch[2] + text;
          else {
            const dir = (baseMatch[3] || "/").replace(/[^/]*$/, "");
            text = baseMatch[1] + "//" + baseMatch[2] + dir + text;
          }
        }
      }
      const match = /^([A-Za-z][A-Za-z0-9+.-]*:)\/\/(?:([^@/?#]*)@)?([^/?#]*)([^?#]*)(\?[^#]*)?(#.*)?$/.exec(text);
      if (!match) {
        const colon = text.indexOf(":");
        this.protocol = colon >= 0 ? text.slice(0, colon + 1).toLowerCase() : "";
        this.href = text;
        this.origin = "null";
        this.username = "";
        this.password = "";
        this.host = "";
        this.hostname = "";
        this.port = "";
        this.pathname = colon >= 0 ? text.slice(colon + 1) : text;
        this.search = "";
        this.hash = "";
        this.searchParams = new URLSearchParams("");
        return;
      }
      this.protocol = match[1].toLowerCase();
      const authority = match[2] || "";
      const hostport = match[3] || "";
      if (authority) {
        const hasColon = authority.indexOf(":");
        this.username = decodeUrlPart(hasColon >= 0 ? authority.slice(0, hasColon) : authority);
        this.password = decodeUrlPart(hasColon >= 0 ? authority.slice(hasColon + 1) : "");
      } else {
        this.username = "";
        this.password = "";
      }
      this.host = hostport;
      const v6 = /^\[([^\]]+)\](?::(\d+))?$/.exec(hostport);
      if (v6) {
        this.hostname = "[" + v6[1] + "]";
        this.port = v6[2] || "";
      } else {
        const colon = hostport.lastIndexOf(":");
        if (colon >= 0 && /^\d*$/.test(hostport.slice(colon + 1))) {
          this.hostname = hostport.slice(0, colon);
          this.port = hostport.slice(colon + 1);
        } else {
          this.hostname = hostport;
          this.port = "";
        }
      }
      this.pathname = match[4] || "/";
      this.search = match[5] || "";
      this.hash = match[6] || "";
      this.searchParams = new URLSearchParams(this.search);
      this.origin = this.protocol === "http:" || this.protocol === "https:" ? this.protocol + "//" + this.host : "null";
      this.href = this.protocol + "//" + hostport + this.pathname + this.search + this.hash;
    }
    toString() {
      return this.href;
    }
    toJSON() {
      return this.href;
    }
  }
  URL.createObjectURL = function () {
    return "";
  };
  URL.revokeObjectURL = __noop;
  g.URL = URL;

  // ---- 浏览器环境桩 ----
  const ua = __String(g.__ua || "");
  delete g.__ua;
  g.navigator = {
    userAgent: ua,
    appName: "Netscape",
    appVersion: "5.0 (Windows NT 10.0; Win64; x64)",
    appCodeName: "Mozilla",
    product: "Gecko",
    productSub: "20030107",
    vendor: "Google Inc.",
    vendorSub: "",
    platform: "Win32",
    language: "zh-CN",
    languages: ["zh-CN", "zh", "en"],
    hardwareConcurrency: 8,
    deviceMemory: 8,
    maxTouchPoints: 0,
    doNotTrack: null,
    cookieEnabled: true,
    onLine: true,
    webdriver: false,
    plugins: {
      length: 3,
      0: { name: "Chrome PDF Viewer" },
      1: { name: "Chromium PDF Viewer" },
      2: { name: "Microsoft Edge PDF Viewer" },
    },
    mimeTypes: { length: 2 },
  };
  g.screen = {
    width: 1920,
    height: 1080,
    availWidth: 1920,
    availHeight: 1040,
    colorDepth: 24,
    pixelDepth: 24,
    orientation: { type: "landscape-primary", angle: 0 },
  };
  g.innerWidth = 1512;
  g.innerHeight = 945;
  g.outerWidth = 1920;
  g.outerHeight = 1040;
  g.devicePixelRatio = 1;
  g.location = {
    href: "https://manga.bilibili.com/",
    origin: "https://manga.bilibili.com",
    protocol: "https:",
    host: "manga.bilibili.com",
    hostname: "manga.bilibili.com",
    pathname: "/",
    search: "",
    hash: "",
  };
  g.history = { length: 1, state: null };
  function createStorageStub() {
    return {
      length: 0,
      getItem: function () {
        return null;
      },
      setItem: __noop,
      removeItem: __noop,
      clear: __noop,
      key: function () {
        return null;
      },
    };
  }
  g.localStorage = createStorageStub();
  g.sessionStorage = createStorageStub();
  g.matchMedia = function () {
    return {
      matches: false,
      media: "",
      addListener: __noop,
      removeListener: __noop,
      addEventListener: __noop,
      removeEventListener: __noop,
    };
  };
  g.addEventListener = __noop;
  g.removeEventListener = __noop;
  g.XMLHttpRequest = function XMLHttpRequest() {};
  g.XMLHttpRequest.prototype.open = __noop;
  g.XMLHttpRequest.prototype.send = __noop;
  g.XMLHttpRequest.prototype.setRequestHeader = __noop;
  g.XMLHttpRequest.prototype.addEventListener = __noop;
  g.HTMLCanvasElement = function HTMLCanvasElement() {};
  g.HTMLCanvasElement.prototype.getContext = function () {
    return null;
  };
  g.HTMLCanvasElement.prototype.toDataURL = function () {
    return "";
  };
  g.HTMLCanvasElement.prototype.toBlob = __noop;
  g.HTMLCanvasElement.prototype.captureStream = __noop;
  g.HTMLCanvasElement.prototype.transferControlToOffscreen = __noop;
  g.CanvasRenderingContext2D = function CanvasRenderingContext2D() {};
  const canvasMethods = ["drawImage", "getImageData", "putImageData", "createImageData", "fillText", "fillRect"];
  for (let i = 0; i < canvasMethods.length; i++) {
    g.CanvasRenderingContext2D.prototype[canvasMethods[i]] = __noop;
  }
  g.HTMLImageElement = function HTMLImageElement() {};
  __Object.defineProperty(g.HTMLImageElement.prototype, "src", {
    configurable: true,
    get: function () {
      return "";
    },
    set: __noop,
  });
  g.Blob = function Blob() {};
  g.WebGLRenderingContext = function WebGLRenderingContext() {};
  const webglMethods = ["readPixels", "getParameter", "getExtension"];
  for (let i = 0; i < webglMethods.length; i++) {
    g.WebGLRenderingContext.prototype[webglMethods[i]] = __noop;
  }
  g.Image = function Image() {};
  g.OffscreenCanvas = undefined;

  function make2d(el) {
    return {
      canvas: el,
      fillStyle: "",
      strokeStyle: "",
      globalAlpha: 1,
      lineWidth: 1,
      font: "10px sans-serif",
      textBaseline: "alphabetic",
      fillRect: __noop,
      strokeRect: __noop,
      clearRect: __noop,
      beginPath: __noop,
      closePath: __noop,
      moveTo: __noop,
      lineTo: __noop,
      arc: __noop,
      fill: __noop,
      stroke: __noop,
      fillText: __noop,
      strokeText: __noop,
      measureText: function (text) {
        return { width: __String(text).length * 5 };
      },
      save: __noop,
      restore: __noop,
      translate: __noop,
      rotate: __noop,
      scale: __noop,
      setTransform: __noop,
      transform: __noop,
      getImageData: function (x, y, w, h) {
        return { data: new Uint8ClampedArray(w * h * 4), width: w, height: h };
      },
      putImageData: __noop,
      drawImage: __noop,
      createLinearGradient: function () {
        return { addColorStop: __noop };
      },
    };
  }
  g.document = {
    cookie: "",
    referrer: "",
    title: "哔哩哔哩漫画",
    domain: "manga.bilibili.com",
    readyState: "complete",
    visibilityState: "visible",
    hidden: false,
    documentElement: {
      style: {},
      clientWidth: 1512,
      clientHeight: 945,
      scrollWidth: 1512,
      scrollHeight: 945,
      lang: "zh-CN",
    },
    body: { clientWidth: 1512, clientHeight: 945, style: {}, appendChild: __noop, removeChild: __noop },
    head: { appendChild: __noop, removeChild: __noop, children: [] },
    createElement: function (tag) {
      const el = {
        tagName: __String(tag).toUpperCase(),
        style: {},
        width: 0,
        height: 0,
        clientWidth: 0,
        clientHeight: 0,
        attributes: [],
        setAttribute: __noop,
        getAttribute: function () {
          return null;
        },
        removeAttribute: __noop,
        appendChild: __noop,
        removeChild: __noop,
        addEventListener: __noop,
        removeEventListener: __noop,
        getBoundingClientRect: function () {
          return { x: 0, y: 0, width: 0, height: 0, top: 0, left: 0, right: 0, bottom: 0 };
        },
        getContext: function (kind) {
          if (kind === "2d") return make2d(el);
          return null;
        },
        toDataURL: function () {
          return "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==";
        },
        innerHTML: "",
        textContent: "",
      };
      return el;
    },
    getElementById: function () {
      return null;
    },
    querySelector: function () {
      return null;
    },
    querySelectorAll: function () {
      return [];
    },
    createTextNode: function (text) {
      return { textContent: text };
    },
    hasFocus: function () {
      return true;
    },
  };
  g.document.location = g.location;
  g.window = g;
  g.self = g;
  g.top = g;
  g.parent = g;

  // ---- wasm 核心包装(与站点 F4EO 模块接口一致)----
  const wasmBytes = b64Decode(g.__wasmBase64 || "");
  delete g.__wasmBase64;
  function makeCore() {
    let inst = null;
    let fixedPtr = 0;
    let fixedSize = 0;
    function ensure() {
      if (!inst) {
        const mod = new WebAssembly.Module(wasmBytes);
        const instance = new WebAssembly.Instance(mod, {});
        inst = instance.exports;
      }
      return inst;
    }
    function withInput(minSize, writer, op, arg1, arg2, reader) {
      const ex = ensure();
      const big = minSize > 1048576;
      if (!big && fixedSize < minSize) {
        if (fixedSize) ex.dealloc(fixedPtr, fixedSize);
        fixedSize = __Math.max(256, 2 ** __Math.ceil(__Math.log2(__Math.max(1, minSize))));
        fixedPtr = ex.alloc(fixedSize);
      }
      const ptr = big ? ex.alloc(minSize) : fixedPtr;
      try {
        const written = writer(new Uint8Array(ex.memory.buffer, ptr, minSize));
        const code = ex.execute(op, ptr, written, arg1, arg2);
        const out = new Uint8Array(ex.memory.buffer, ex.result_ptr(), ex.result_len());
        if (code) throw new __Error(new TextDecoder().decode(out));
        return reader(out);
      } finally {
        if (big) ex.dealloc(ptr, minSize);
      }
    }
    const te = new TextEncoder();
    const td = new TextDecoder();
    return {
      loadCore: function () {
        return __Promise.resolve();
      },
      assertCoreReady: function () {
        ensure();
      },
      runBytes: function (op, data, a, b) {
        const arg1 = a === undefined ? 0 : a;
        const arg2 = b === undefined ? 0 : b;
        return withInput(
          __Math.max(1, data.length),
          function (mem) {
            mem.set(data);
            return data.length;
          },
          op,
          arg1,
          arg2,
          function (out) {
            return out.slice();
          }
        );
      },
      encodeString: function (op, str) {
        return withInput(
          __Math.max(1, 3 * str.length),
          function (mem) {
            return te.encodeInto(str, mem).written;
          },
          op,
          0,
          0,
          function (out) {
            return td.decode(out);
          }
        );
      },
      withInput: withInput,
    };
  }

  // ---- spNK 模块的 webpack require 桩 ----
  g.__spNKReq = function (id) {
    if (id === "F4EO") {
      return {
        c: function () {
          return makeCore();
        },
      };
    }
    if (id === "nPab") return g.__spNKName;
    throw new __Error("spNK 引用了未知模块:" + id);
  };
  g.__spNKReq.r = __noop;
  g.__spNKReq.d = function (target, getters) {
    const keys = __Object.keys(getters);
    for (let i = 0; i < keys.length; i++) {
      __Object.defineProperty(target, keys[i], { get: getters[keys[i]], enumerable: true });
    }
  };
  g.__spNKReq.b = "";
  g.__spNKReq.p = "";
  // installSDK 的第二个参数同样在上下文内构造,避免传入宿主对象/函数
  g.__installOptions = {
    format: "sdk",
    loadLegacy: function () {
      return __Promise.reject(new __Error("当前签名器不加载旧版竞态脚本"));
    },
  };

  // ---- 供宿主等待上下文 Promise 的桥接(只使用上下文内部对象)----
  const tracked = {};
  let trackedSeq = 1;
  g.__trackPromise = function (promise) {
    const id = trackedSeq++;
    const entry = { state: 0, value: undefined, error: undefined };
    tracked[id] = entry;
    __Promise.resolve(promise).then(
      function (value) {
        entry.state = 1;
        entry.value = value;
      },
      function (error) {
        entry.state = 2;
        entry.error = error;
      }
    );
    return id;
  };
  g.__pollPromise = function (id) {
    const entry = tracked[id];
    if (!entry) return { state: 2, error: new __Error("未知异步任务") };
    return entry;
  };
  // Host-only release hook; returned to the host bridge and never attached to globalThis.
  return {
    releasePromise: function (id) {
      if (!__isInteger(id) || !__hasOwn.call(tracked, id)) return false;
      const entry = tracked[id];
      if (entry) {
        entry.value = undefined;
        entry.error = undefined;
      }
      delete tracked[id];
      return true;
    },
  };
}

// ---------------------------------------------------------------- Sandbox & WebCrypto bridge

// CryptoKey handles stay in the host process; sandbox only holds opaque numeric IDs.
const SANDBOX_CRYPTO_KEYS = new Map();
let SANDBOX_CRYPTO_KEY_SEQ = 1;

function getSandboxCryptoKeyCountForTest() {
  return SANDBOX_CRYPTO_KEYS.size;
}

function createSandboxCryptoBridge() {
  const toB64 = (b) => Buffer.from(b).toString("base64");
  const fromB64 = (s) => new Uint8Array(Buffer.from(String(s), "base64"));
  const callOk = (onOk, value) => {
    try {
      if (typeof onOk === "function") onOk(value);
    } catch (_) {
      /* ignore sandbox callback failures */
    }
  };
  const callFail = (onFail) => {
    try {
      if (typeof onFail === "function") onFail();
    } catch (_) {
      /* ignore sandbox callback failures */
    }
  };
  // Callback-style bridge: never returns a host Promise/object/function to the sandbox.
  // Only primitive string/number values are ever delivered via onOk; onFail receives no args.
  const hostAsync = (run, mapOk, onOk, onFail) => {
    try {
      Promise.resolve(run()).then(
        (value) => {
          let out;
          try {
            out = mapOk ? mapOk(value) : value;
          } catch (_) {
            callFail(onFail);
            return;
          }
          if (typeof out !== "string" && typeof out !== "number") {
            callFail(onFail);
            return;
          }
          callOk(onOk, out);
        },
        () => callFail(onFail)
      );
    } catch (_) {
      callFail(onFail);
    }
    return undefined;
  };
  const algFromJson = (algJson) => {
    const alg = JSON.parse(String(algJson));
    if (alg && typeof alg === "object") {
      if (alg.publicId !== undefined) {
        alg.public = SANDBOX_CRYPTO_KEYS.get(alg.publicId);
        delete alg.publicId;
      }
      if (alg.ivB64 !== undefined) {
        alg.iv = fromB64(alg.ivB64);
        delete alg.ivB64;
      }
      if (alg.counterB64 !== undefined) {
        alg.counter = fromB64(alg.counterB64);
        delete alg.counterB64;
      }
    }
    return alg;
  };
  return {
    getRandomValuesB64(len) {
      try {
        const n = Number(len);
        if (!Number.isFinite(n) || n < 0) return "";
        return toB64(crypto.randomBytes(Math.floor(n)));
      } catch (_) {
        return "";
      }
    },
    subtleDigest(algName, dataB64, onOk, onFail) {
      return hostAsync(
        () => crypto.webcrypto.subtle.digest(String(algName), fromB64(dataB64)),
        toB64,
        onOk,
        onFail
      );
    },
    subtleImportKey(format, keyDataStr, algJson, extractable, usagesJson, onOk, onFail) {
      return hostAsync(
        () => {
          const fmt = String(format);
          const data = fmt === "jwk" ? JSON.parse(String(keyDataStr)) : fromB64(keyDataStr);
          const alg = JSON.parse(String(algJson));
          const usages = JSON.parse(String(usagesJson));
          return crypto.webcrypto.subtle.importKey(fmt, data, alg, !!extractable, usages).then((key) => {
            const id = SANDBOX_CRYPTO_KEY_SEQ++;
            SANDBOX_CRYPTO_KEYS.set(id, key);
            return id;
          });
        },
        (id) => id,
        onOk,
        onFail
      );
    },
    subtleDeriveBits(algJson, baseKeyId, length, onOk, onFail) {
      return hostAsync(
        () => {
          const alg = algFromJson(algJson);
          return crypto.webcrypto.subtle.deriveBits(
            alg,
            SANDBOX_CRYPTO_KEYS.get(baseKeyId),
            Number(length)
          );
        },
        toB64,
        onOk,
        onFail
      );
    },
    subtleDecrypt(algJson, keyId, dataB64, onOk, onFail) {
      return hostAsync(
        () => {
          const alg = algFromJson(algJson);
          return crypto.webcrypto.subtle.decrypt(alg, SANDBOX_CRYPTO_KEYS.get(keyId), fromB64(dataB64));
        },
        toB64,
        onOk,
        onFail
      );
    },
    subtleEncrypt(algJson, keyId, dataB64, onOk, onFail) {
      return hostAsync(
        () => {
          const alg = algFromJson(algJson);
          return crypto.webcrypto.subtle.encrypt(alg, SANDBOX_CRYPTO_KEYS.get(keyId), fromB64(dataB64));
        },
        toB64,
        onOk,
        onFail
      );
    },
    subtleExportKey(format, keyId, onOk, onFail) {
      return hostAsync(
        () => {
          const fmt = String(format);
          return crypto.webcrypto.subtle.exportKey(fmt, SANDBOX_CRYPTO_KEYS.get(keyId)).then((out) =>
            fmt === "jwk" ? JSON.stringify(out) : toB64(out)
          );
        },
        (out) => out,
        onOk,
        onFail
      );
    },
  };
}

function installSandboxCrypto(ctx) {
  // Host bridge object is only passed as an IIFE argument and deleted from globalThis immediately.
  ctx.__hostBridgeTmp = createSandboxCryptoBridge();
  try {
    vm.runInContext(
      `(function(HB) {
  const SafePromise = Promise;
  const SafeError = Error;
  const SafeThen = SafePromise.prototype.then;
  delete globalThis.__hostBridgeTmp;
  function fromB64(s) {
    const bin = atob(String(s));
    const u = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) u[i] = bin.charCodeAt(i);
    return u;
  }
  function toB64(u8) {
    let s = '';
    for (let i = 0; i < u8.length; i++) s += String.fromCharCode(u8[i]);
    return btoa(s);
  }
  function toB64FromData(data) {
    if (data instanceof ArrayBuffer) return toB64(new Uint8Array(data));
    return toB64(new Uint8Array(data.buffer, data.byteOffset, data.byteLength));
  }
  function wrapKey(id) {
    const o = Object.create(null);
    Object.defineProperty(o, '__k', { value: id });
    return o;
  }
  function algToStr(alg, extra) {
    const o = { name: typeof alg === 'string' ? alg : String(alg.name) };
    if (extra) {
      if (extra.length !== undefined) o.length = Number(extra.length);
      if (extra.iv !== undefined) o.ivB64 = toB64FromData(extra.iv);
      if (extra.counter !== undefined) o.counterB64 = toB64FromData(extra.counter);
    }
    if (alg && typeof alg === 'object') {
      if (alg.namedCurve) o.namedCurve = String(alg.namedCurve);
      if (alg.hash) o.hash = typeof alg.hash === 'string' ? alg.hash : String(alg.hash.name);
      if (alg.public) o.publicId = alg.public.__k;
    }
    return JSON.stringify(o);
  }
  // Host bridge methods are callback-style and return undefined synchronously.
  // This wrapper creates only sandbox-realm Promises/Errors and accepts only primitive results.
  function safeAsync(start) {
    return new SafePromise(function(resolve, reject) {
      let settled = false;
      function onOk(value) {
        if (settled) return;
        settled = true;
        if (typeof value === 'string' || typeof value === 'number') {
          resolve(value);
        } else {
          reject(new SafeError('WebCrypto bridge call failed'));
        }
      }
      function onFail() {
        if (settled) return;
        settled = true;
        reject(new SafeError('WebCrypto bridge call failed'));
      }
      try {
        start(onOk, onFail);
      } catch (_) {
        onFail();
      }
    });
  }
  function safeThen(promise, onFulfilled) {
    return SafeThen.call(promise, onFulfilled);
  }
  const subtle = Object.create(null);
  subtle.digest = function(alg, data) {
    const algName = typeof alg === 'string' ? alg : String(alg.name);
    const dataB64 = toB64FromData(data);
    return safeThen(safeAsync(function(onOk, onFail) {
      HB.subtleDigest(algName, dataB64, onOk, onFail);
    }), function(b64) {
      return fromB64(b64).buffer;
    });
  };
  subtle.importKey = function(format, keyData, alg, extractable, usages) {
    const kd = format === 'jwk' ? JSON.stringify(keyData) : toB64FromData(keyData);
    const u = [];
    for (let i = 0; i < (usages || []).length; i++) u.push(String(usages[i]));
    const algStr = algToStr(alg);
    return safeThen(safeAsync(function(onOk, onFail) {
      HB.subtleImportKey(String(format), kd, algStr, !!extractable, JSON.stringify(u), onOk, onFail);
    }), wrapKey);
  };
  subtle.deriveBits = function(alg, baseKey, length) {
    const algStr = algToStr(alg);
    const keyId = baseKey.__k;
    const bits = Number(length);
    return safeThen(safeAsync(function(onOk, onFail) {
      HB.subtleDeriveBits(algStr, keyId, bits, onOk, onFail);
    }), function(b64) {
      return fromB64(b64).buffer;
    });
  };
  subtle.decrypt = function(alg, key, data) {
    const algStr = algToStr(alg, alg);
    const keyId = key.__k;
    const dataB64 = toB64FromData(data);
    return safeThen(safeAsync(function(onOk, onFail) {
      HB.subtleDecrypt(algStr, keyId, dataB64, onOk, onFail);
    }), function(b64) {
      return fromB64(b64).buffer;
    });
  };
  subtle.encrypt = function(alg, key, data) {
    const algStr = algToStr(alg, alg);
    const keyId = key.__k;
    const dataB64 = toB64FromData(data);
    return safeThen(safeAsync(function(onOk, onFail) {
      HB.subtleEncrypt(algStr, keyId, dataB64, onOk, onFail);
    }), function(b64) {
      return fromB64(b64).buffer;
    });
  };
  subtle.exportKey = function(format, key) {
    const fmt = String(format);
    const keyId = key.__k;
    return safeThen(safeAsync(function(onOk, onFail) {
      HB.subtleExportKey(fmt, keyId, onOk, onFail);
    }), function(out) {
      if (fmt === 'jwk') return JSON.parse(out);
      return fromB64(out).buffer;
    });
  };
  const cryptoObj = Object.create(null);
  cryptoObj.subtle = subtle;
  function hostRandomBytes(len) {
    let b64;
    try {
      b64 = HB.getRandomValuesB64(len);
    } catch (_) {
      throw new SafeError('WebCrypto random failed');
    }
    if (typeof b64 !== 'string') throw new SafeError('WebCrypto random failed');
    const bytes = fromB64(b64);
    if (bytes.length !== len) throw new SafeError('WebCrypto random failed');
    return bytes;
  }
  cryptoObj.getRandomValues = function(arr) {
    const u8 = new Uint8Array(arr.buffer, arr.byteOffset, arr.byteLength);
    u8.set(hostRandomBytes(u8.length));
    return arr;
  };
  cryptoObj.randomUUID = function() {
    const b = hostRandomBytes(16);
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    const hex = [];
    for (let i = 0; i < 16; i++) hex.push((b[i] + 0x100).toString(16).slice(1));
    return hex.slice(0,4).join('') + '-' + hex.slice(4,6).join('') + '-' + hex.slice(6,8).join('') + '-' + hex.slice(8,10).join('') + '-' + hex.slice(10).join('');
  };
  Object.defineProperty(globalThis, 'crypto', { value: cryptoObj, writable: true, configurable: true });
})(globalThis.__hostBridgeTmp);
  `,
      ctx
    );
  } finally {
    try {
      delete ctx.__hostBridgeTmp;
    } catch (_) {
      /* ignore */
    }
  }
}

/** Create an isolated vm context; exchange only primitive values with the sandbox. */
function createContext(wasmBytes) {
  const ctx = vm.createContext(Object.create(null));
  ctx.__wasmBase64 = wasmBytes ? Buffer.from(wasmBytes).toString("base64") : "";
  ctx.__ua = UA;
  const bootstrapBridge = vm.runInContext("(" + contextBootstrap.toString() + ")()", ctx, {
    filename: "manga-sandbox-bootstrap.js",
  });
  installSandboxCrypto(ctx);
  delete ctx.__hostBridgeTmp;
  return {
    ctx,
    trackPromise: ctx.__trackPromise,
    pollPromise: ctx.__pollPromise,
    releasePromise: bootstrapBridge && bootstrapBridge.releasePromise,
    pumpTimers: ctx.__pumpTimers,
    hasPendingTimers: ctx.__hasPendingTimers,
    nextTimerDelay: ctx.__nextTimerDelay,
  };
}

function hostSleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

const AWAIT_CONTEXT_TIMEOUT_MS = 60000;

/**
 * 等待上下文内创建的 Promise,同时泵送上下文定时器;不向上下文传入宿主回调.
 *
 * 带本地截止时间(默认 60s,远小于 Rust 侧 300s 超时):若站点脚本卡在 no-op XHR/Image
 * 或永不 settle 的 Promise 上,会及时抛错释放 sidecar 并发槽,而不是忙等 300s 直到被强杀.
 * 等待间隔对齐最近的上下文定时器到期时间,避免 1-5ms 空转占 CPU.
 */
async function awaitContext(bridge, promise, timeoutMs) {
  const budgetMs = Number.isFinite(timeoutMs) && timeoutMs > 0 ? timeoutMs : AWAIT_CONTEXT_TIMEOUT_MS;
  const id = Reflect.apply(bridge.trackPromise, undefined, [promise]);
  try {
    const deadline = Date.now() + budgetMs;
    let idlePolls = 0;
    for (;;) {
      const entry = Reflect.apply(bridge.pollPromise, undefined, [id]);
      const state = entry && entry.state;
      if (state === 1) return entry.value;
      if (state === 2) throw entry.error;
      const now = Date.now();
      if (now >= deadline) {
        throw new Error("等待站点脚本异步任务超时(" + Math.round(budgetMs / 1000) + "s)");
      }
      let nextDelay = 5;
      if (Reflect.apply(bridge.hasPendingTimers, undefined, [])) {
        Reflect.apply(bridge.pumpTimers, undefined, []);
        if (typeof bridge.nextTimerDelay === "function") {
          const diff = Reflect.apply(bridge.nextTimerDelay, undefined, []);
          if (diff >= 0 && Number.isFinite(diff)) nextDelay = Math.max(0, diff);
        } else {
          nextDelay = 5;
        }
        idlePolls = 0;
      } else {
        idlePolls++;
        nextDelay = idlePolls > 5 ? 10 : 1;
      }
      const remaining = deadline - Date.now();
      if (remaining <= 0) continue;
      await hostSleep(Math.min(nextDelay, remaining));
    }
  } finally {
    if (typeof bridge.releasePromise === "function") {
      try {
        Reflect.apply(bridge.releasePromise, undefined, [id]);
      } catch (_) {
        /* ignore release failure */
      }
    }
  }
}

function loadSpNK(ctx, meta) {
  ctx.__spNKName = meta.wasmName;
  ctx.__spNKBase = meta.base;
  vm.runInContext("__spNKReq.b = __spNKBase; __spNKReq.p = __spNKBase;", ctx);
  const body = fs.readFileSync(cacheFile(meta.spNKFile), "utf8");
  // spNK 模块体通过给第一个参数 t 挂载属性来导出接口,本身没有 return 语句,必须显式返回 t
  return vm.runInContext("(function(t,n){\n" + body + "\n;return t;\n})({}, __spNKReq)", ctx, {
    filename: meta.spNKFile,
  });
}

function setContextJson(ctx, name, value) {
  ctx.__jsonInput = JSON.stringify(value);
  vm.runInContext(
    "globalThis[" + JSON.stringify(name) + "] = JSON.parse(globalThis.__jsonInput); delete globalThis.__jsonInput;",
    ctx
  );
}

/** Convert a host JSON value into an equivalent sandbox-realm value without exposing host objects. */
function hostJsonValueToSandbox(ctx, value) {
  if (value === null || typeof value === "string" || typeof value === "number" || typeof value === "boolean") {
    return value;
  }
  if (typeof value !== "object") return undefined;
  ctx.__hostJsonInput = JSON.stringify(value);
  try {
    return vm.runInContext(
      "(function(){var v=JSON.parse(globalThis.__hostJsonInput);delete globalThis.__hostJsonInput;return v;})()",
      ctx
    );
  } finally {
    try {
      delete ctx.__hostJsonInput;
    } catch (_) {
      /* ignore */
    }
  }
}

/** 把宿主字节经 base64 原始值传入上下文,返回上下文内的 Uint8Array */
function contextBytesFromBase64(ctx, buf) {
  ctx.__b64Input = Buffer.from(buf).toString("base64");
  const bytes = vm.runInContext("__decodeBase64(__b64Input)", ctx);
  vm.runInContext("delete globalThis.__b64Input", ctx);
  return bytes;
}

/** Copy bytes returned by sandbox (Uint8Array or ArrayBuffer) into a host Buffer. */
function contextBytesToBuffer(value) {
  if (!value) return Buffer.alloc(0);
  if (typeof value.length !== "number" && typeof value.byteLength === "number") {
    // Cross-realm ArrayBuffer: DataView works via internal slots regardless of realm.
    const view = new DataView(value);
    const len = view.byteLength;
    const out = Buffer.alloc(len);
    for (let i = 0; i < len; i++) out[i] = view.getUint8(i);
    return out;
  }
  const len = Number(value.length) || 0;
  const out = Buffer.alloc(len);
  for (let i = 0; i < len; i++) out[i] = Number(value[i]) & 0xff;
  return out;
}

// ---------------------------------------------------------------- Cache & bootstrap

function cacheFile(name) {
  const text = String(name || "");
  return path.isAbsolute(text) ? text : path.join(CACHE_DIR, text);
}

function metaPath() {
  return cacheFile("meta.json");
}

function refreshFailedPath() {
  return cacheFile(".refresh-failed");
}

function loadMeta() {
  try {
    const raw = JSON.parse(fs.readFileSync(metaPath(), "utf8"));
    return raw && typeof raw === "object" ? raw : null;
  } catch (_) {
    return null;
  }
}

/** Atomic write: unique temp file in same directory, mode 0600, then rename. */
function writeFileAtomic(file, data) {
  const dir = path.dirname(file);
  ensureDir(dir);
  const temp = path.join(
    dir,
    "." + path.basename(file) + "." + process.pid + "." + crypto.randomBytes(6).toString("hex") + ".tmp"
  );
  let fd = null;
  try {
    fd = fs.openSync(temp, "w", 0o600);
    fs.writeFileSync(fd, data);
    fs.closeSync(fd);
    fd = null;
    if (process.platform !== "win32") {
      try {
        fs.chmodSync(temp, 0o600);
      } catch (_) {
        /* ignore */
      }
    }
    fs.renameSync(temp, file);
  } catch (e) {
    if (fd !== null) {
      try {
        fs.closeSync(fd);
      } catch (_) {
        /* ignore */
      }
    }
    try {
      fs.unlinkSync(temp);
    } catch (_) {
      /* ignore */
    }
    throw e;
  }
}

function saveMeta(meta) {
  // meta.json is always written last so readers never observe partially written asset files.
  writeFileAtomic(metaPath(), JSON.stringify(meta, null, 2));
}

function metaReady(meta, baseDir) {
  if (!meta || typeof meta !== "object") return false;
  if (meta.version !== META_VERSION || meta.ready !== true) return false;
  if (typeof meta.sn !== "string" || !meta.sn) return false;
  if (typeof meta.cryptoFile !== "string" || !meta.cryptoFile) return false;
  const dir = baseDir || CACHE_DIR;
  const required = ["wasmFile", "spNKFile", "fingerprintFile", "clientFile", "cryptoFile"];
  for (const key of required) {
    const name = meta[key];
    if (typeof name !== "string" || !name) return false;
    try {
      const stat = fs.statSync(path.join(dir, name));
      if (!stat.isFile() || stat.size <= 0) return false;
    } catch (_) {
      return false;
    }
  }
  return true;
}

function refreshBlocked() {
  try {
    const raw = fs.readFileSync(refreshFailedPath(), "utf8").trim();
    let ts = NaN;
    try {
      const parsed = JSON.parse(raw);
      ts = typeof parsed === "number" ? parsed : Number(parsed && parsed.ts);
    } catch (_) {
      ts = Number(raw);
    }
    return Number.isFinite(ts) && ts > 0 && Date.now() - ts < REFRESH_FAIL_TTL_MS;
  } catch (_) {
    return false;
  }
}

function markRefreshFailed() {
  try {
    writeFileAtomic(refreshFailedPath(), JSON.stringify({ ts: Date.now(), failedAt: new Date().toISOString() }));
  } catch (_) {
    /* ignore */
  }
}

function clearRefreshFailed() {
  try {
    fs.unlinkSync(refreshFailedPath());
  } catch (_) {
    /* ignore */
  }
}

async function downloadTo(url, file) {
  const buf = await fetchBinary(url);
  writeFileAtomic(file, buf);
  return buf.length;
}

// ---------------------------------------------------------------- Bootstrap

let inFlightBootstrap = null;
let RUNTIME_CACHE = null;
let IMAGE_DECRYPTOR_PROMISE = null;

async function probeSnWithCookie(snCandidates, baseMeta) {
  const candidates = [];
  const push = (s) => {
    if (s && !candidates.includes(s)) candidates.push(s);
  };
  push(KNOWN_SN);
  for (const s of snCandidates || []) push(s);
  let lastError = "";
  for (const candidate of candidates) {
    let res;
    try {
      const testRt = await runtime(Object.assign({}, baseMeta, { sn: candidate }));
      res = await sendTwirp("ComicDetail", { comic_id: PROBE_COMIC_ID }, PROBE_COMIC_ID, candidate, testRt, {
        totalTimeoutMs: PROBE_SN_TIMEOUT_MS,
      });
    } catch (e) {
      if (isRiskControlError(e)) {
        RUNTIME_CACHE = null;
        throw riskControlError(e);
      }
      lastError = e && e.message ? e.message : String(e);
      continue;
    }
    if (!res.error && res.data) {
      RUNTIME_CACHE = null;
      return candidate;
    }
    if (res && res.error && isRiskControlError(res.error)) {
      RUNTIME_CACHE = null;
      throw riskControlError(res.error);
    }
    lastError = (res && res.error) || "empty response";
  }
  RUNTIME_CACHE = null;
  throw new Error("Unable to verify x-bili-data-sn: " + lastError);
}

async function bootstrapUnlocked(force, baseMeta) {
  const html = await fetchText(mangaOrigin() + "/detail/mc25969");
  const scripts = parseScriptAssets(html);
  if (!scripts.biliUrl || !scripts.detailUrl) {
    throw new Error("Detail page did not contain bili.js / detail.js (site layout changed?)");
  }
  log("Found scripts: " + scripts.biliUrl.split("/").pop() + " / " + scripts.detailUrl.split("/").pop());
  const [biliJs, detailJs] = await Promise.all([fetchText(scripts.biliUrl), fetchText(scripts.detailUrl)]);
  const assets = extractAssets(biliJs, detailJs);
  if (!assets.cryptoUrl || !assets.cryptoFile) {
    throw new Error("Could not extract CryptoJS URL from detail.js");
  }

  const spNKHash = crypto.createHash("sha256").update(assets.spNKBody).digest("hex").slice(0, 12);
  const newMeta = {
    version: META_VERSION,
    ready: false,
    base: assets.base,
    biliJs: safeName(scripts.biliUrl, "bili.js"),
    detailJs: safeName(scripts.detailUrl, "detail.js"),
    wasmName: assets.wasmName,
    wasmFile: safeName(assets.wasmName, "manga.wasm"),
    spNKFile: `spNK.${spNKHash}.body.js`,
    fingerprintName: assets.fingerprintName,
    fingerprintFile: safeName(assets.fingerprintName, "fingerprint.js"),
    clientName: assets.clientName,
    clientFile: safeName(assets.clientName, "client.js"),
    cryptoUrl: assets.cryptoUrl,
    cryptoFile: safeName(assets.cryptoFile, "crypto.js"),
    snCandidates: assets.snCandidates,
    sn: "",
    updatedAt: new Date().toISOString(),
  };

  ensureDir(CACHE_DIR);
  writeFileAtomic(cacheFile(newMeta.spNKFile), assets.spNKBody);
  await Promise.all([
    downloadTo(normalizeUrl(assets.base + assets.wasmName), cacheFile(newMeta.wasmFile)),
    downloadTo(
      normalizeUrl(assets.base + "static/protection/" + assets.fingerprintName),
      cacheFile(newMeta.fingerprintFile)
    ),
    downloadTo(
      normalizeUrl(assets.base + "static/protection/" + assets.clientName),
      cacheFile(newMeta.clientFile)
    ),
    downloadTo(normalizeUrl(assets.cryptoUrl), cacheFile(newMeta.cryptoFile)),
  ]);

  const envSn = (process.env.MANGA_SN || "").trim();
  if (envSn) {
    newMeta.sn = envSn;
  } else if (cookieHeader()) {
    // Verify candidates against a real ComicDetail request using the freshly downloaded scripts.
    newMeta.sn = await probeSnWithCookie(newMeta.snCandidates, newMeta);
  } else {
    // Prefer KNOWN_SN when unauthenticated (no way to verify candidates).
    newMeta.sn = newMeta.snCandidates.includes(KNOWN_SN) ? KNOWN_SN : newMeta.snCandidates[0];
  }

  // Validate the freshly downloaded assets/exports before marking the cache ready.
  RUNTIME_CACHE = null;
  IMAGE_DECRYPTOR_PROMISE = null;
  await runtime(newMeta);
  newMeta.ready = true;
  newMeta.updatedAt = new Date().toISOString();
  // The validated runtime used a pre-ready stamp; drop it before publishing meta.json.
  RUNTIME_CACHE = null;
  IMAGE_DECRYPTOR_PROMISE = null;
  // All asset files are in place; publish meta.json atomically last.
  writeFileAtomic(metaPath(), JSON.stringify(newMeta, null, 2));
  clearRefreshFailed();
  log("Cached site assets (sn=" + newMeta.sn + ")");
  return newMeta;
}

async function runBootstrap(force) {
  if (!force && metaReady(loadMeta())) {
    return loadMeta();
  }
  return bootstrapUnlocked(force, null);
}

function bootstrap(force) {
  if (!force && metaReady(loadMeta())) {
    return Promise.resolve(loadMeta());
  }
  if (!inFlightBootstrap) {
    inFlightBootstrap = runBootstrap(Boolean(force)).finally(() => {
      inFlightBootstrap = null;
    });
  }
  return inFlightBootstrap;
}

// ---------------------------------------------------------------- Runtime

/** Keep sandbox-visible session values in sync with the current SESSION.cookie. */
function syncRuntimeSession(rt) {
  if (!rt || !rt.ctx) return;
  const cookie = cookieHeader();
  rt.ctx.document.cookie = cookie;
  setContextJson(rt.ctx, "MC", parseCookies(cookie));
}

/** Populate session globals before site scripts evaluate and the SDK installs. */
function initRuntimeSession(ctx) {
  if (!ctx) return;
  syncRuntimeSession({ ctx });
  ctx.z7_l9bt98 = JSON.stringify({ csClear: true, csTable: true, detail: {} });
}

async function runtime(meta) {
  const stamp = meta.version + "|" + meta.sn + "|" + meta.updatedAt;
  if (RUNTIME_CACHE && RUNTIME_CACHE.stamp === stamp) {
    syncRuntimeSession(RUNTIME_CACHE);
    return RUNTIME_CACHE;
  }
  const wasmBytes = fs.readFileSync(cacheFile(meta.wasmFile));
  const bridge = createContext(wasmBytes);
  const ctx = bridge.ctx;
  const runScriptFile = (name) => {
    const source = fs.readFileSync(cacheFile(name), "utf8");
    vm.runInContext(source, ctx, { filename: name });
  };
  if (!meta.cryptoFile) {
    throw new Error("Cache meta is missing cryptoFile");
  }
  initRuntimeSession(ctx);
  runScriptFile(meta.cryptoFile);
  runScriptFile(meta.fingerprintFile);
  runScriptFile(meta.clientFile);
  const spNK = loadSpNK(ctx, meta);
  if (!spNK || typeof spNK.I !== "function" || typeof spNK.D !== "function") {
    throw new Error("spNK module is missing required I/D exports");
  }
  if (spNK.a0 !== undefined && typeof spNK.a0 !== "function") {
    throw new Error("spNK module exported invalid a0 (expected function)");
  }
  if (!ctx.CdnCryptoSDK || typeof ctx.CdnCryptoSDK.installSDK !== "function") {
    throw new Error("M2 SDK failed to load: window.CdnCryptoSDK.installSDK missing");
  }
  const client = ctx.CdnCryptoSDK.installSDK(spNK, ctx.__installOptions);
  if (!client || typeof client.m2 !== "function") {
    throw new Error("M2 SDK init failed: installSDK did not return m2");
  }
  const rt = { stamp, meta, ctx, bridge, spNK, client };
  syncRuntimeSession(rt);
  RUNTIME_CACHE = rt;
  IMAGE_DECRYPTOR_PROMISE = null;
  return rt;
}

async function ensureRuntime() {
  if (!metaReady(loadMeta()) && refreshBlocked()) {
    throw new Error("Site asset refresh is in cooldown (刷新冷却中) after a recent failure");
  }
  let meta;
  try {
    meta = await bootstrap(false);
  } catch (e) {
    if (isRiskControlError(e)) throw riskControlError(e);
    markRefreshFailed();
    throw e;
  }
  try {
    const rt = await runtime(meta);
    syncRuntimeSession(rt);
    return { meta, rt };
  } catch (e) {
    log("Runtime load from cache failed, rebuilding cache: " + (e && e.message ? e.message : String(e)));
    RUNTIME_CACHE = null;
    IMAGE_DECRYPTOR_PROMISE = null;
    if (refreshBlocked()) {
      throw e;
    }
    try {
      const fresh = await bootstrap(true);
      const rt = await runtime(fresh);
      syncRuntimeSession(rt);
      return { meta: fresh, rt };
    } catch (refreshError) {
      if (isRiskControlError(refreshError)) throw riskControlError(refreshError);
      markRefreshFailed();
      throw refreshError;
    }
  }
}

// ---------------------------------------------------------------- Twirp

/** Generate an m2 token: seed wrapper format matches detail.js _0x477eb0. */
async function makeM2(rt, seed) {
  const ctx = rt.ctx;
  const key = String(seed) + "_" + Date.now().toString().slice(-4) + Math.floor(1000 * Math.random());
  if (!ctx.d3_m4s2gd) vm.runInContext("globalThis.d3_m4s2gd = {}", ctx);
  ctx.d3_m4s2gd[key] = String(seed);
  const m2 = await awaitContext(rt.bridge, rt.client.m2(key));
  if (!m2 || typeof m2 !== "string") {
    throw new Error("Failed to generate m2: " + (m2 === "" ? "empty" : String(m2).slice(0, 120)));
  }
  return m2;
}

/**
 * POST a Twirp request and decrypt the response; does not trigger bootstrap.
 * `rejected: true` is returned ONLY for:
 *   - bytesData decryption failure,
 *   - HTTP 200 with no bytesData and business code 0 or 99 (when allowPlaintext is not used),
 *   - non-200 HTTP status with JSON code 99.
 * HTTP 412/403/429/404/500 and code -352/-412 never set `rejected: true`.
 */
async function sendTwirp(method, payload, seedId, sn, rt, options) {
  const opts = options || {};
  const bodyObj = Object.assign({}, payload);
  if (opts.m2 !== false && seedId !== undefined && seedId !== null) {
    try {
      bodyObj.m2 = await makeM2(rt, seedId);
    } catch (e) {
      const detail = sanitizeErrorMessage(e && e.message ? e.message : String(e));
      return {
        error: /^Failed to generate m2\b/.test(detail) ? detail : "Failed to generate m2: " + detail,
        rejected: true,
      };
    }
  }
  const body = JSON.stringify(bodyObj);
  let sign;
  try {
    sign = await awaitContext(rt.bridge, rt.spNK.I(CANONICAL_QUERY, body));
  } catch (e) {
    return {
      error: "Twirp request signing failed: " + sanitizeErrorMessage(e && e.message ? e.message : String(e)),
      rejected: true,
    };
  }
  const urlPath = "/twirp/comic.v1.Comic/" + method + URL_SUFFIX.replace("{sign}", encodeURIComponent(sign));
  const origin = mangaOrigin();
  let res;
  try {
    TWIRP_REQUEST_COUNT++;
    const requestOptions = {
      method: "POST",
      headers: {
        "Content-Type": "application/json;charset=UTF-8",
        Referer: origin + "/",
        Origin: origin,
        "Content-Length": Buffer.byteLength(body),
        "x-bili-data-sn": sn,
        Cookie: cookieHeader(),
      },
    };
    if (opts.totalTimeoutMs !== undefined) requestOptions.totalTimeoutMs = opts.totalTimeoutMs;
    res = await request(origin + urlPath, requestOptions, body);
  } catch (e) {
    return { error: "Network request failed: " + sanitizeErrorMessage(e && e.message ? e.message : String(e)), rejected: false };
  }
  let json = null;
  try {
    json = JSON.parse(res.buf.toString("utf8"));
  } catch (_) {
    json = null;
  }
  const code = json && typeof json.code === "number" ? json.code : undefined;
  const isRiskControl = res.status === 412 || isRiskControlCode(code);
  if (isRiskControl) {
    return {
      error:
        "[risk-control] " +
        (res.status !== 200 ? "HTTP " + res.status + " " : "") +
        "code=" +
        (code !== undefined ? code : "unknown") +
        (json && (json.message || json.msg) ? ": " + (json.message || json.msg) : ""),
      code,
      msg: json && (json.message || json.msg),
      rejected: false,
    };
  }
  if (res.status !== 200) {
    return {
      error: "HTTP " + res.status + (json && (json.msg || json.message) ? ": " + (json.msg || json.message) : ""),
      code,
      msg: json && (json.msg || json.message),
      rejected: code === 99,
    };
  }
  if (!json) {
    return { error: "Response is not JSON (HTTP " + res.status + ")", rejected: false };
  }
  if (json.bytesData) {
    try {
      const bytesData = rt.ctx ? hostJsonValueToSandbox(rt.ctx, json.bytesData) : json.bytesData;
      const data = await awaitContext(rt.bridge, rt.spNK.D(urlPath, bytesData, buvid3(), "web", body));
      return { data: data };
    } catch (e) {
      return {
        error: "Response decryption failed: " + (e && e.message ? e.message : String(e)),
        code,
        msg: json.msg,
        rejected: true,
      };
    }
  }
  if (opts.allowPlaintext && json.code === 0 && json.data !== undefined && json.data !== null) {
    return { data: json.data, plaintext: true };
  }
  return {
    error: "Server returned no bytesData (code=" + json.code + ", msg=" + (json.msg || "") + ")",
    code: json.code,
    msg: json.msg,
    rejected: json.code === 0 || json.code === 99,
  };
}

/**
 * Issue one business request; if rejected (site assets/SN stale), force-refresh cache and retry once.
 * During the 10-minute `refresh-failed` cooldown, no forced refresh is attempted.
 */
async function callTwirp(method, payload, seedId, options) {
  const { meta, rt: initialRt } = await ensureRuntime();
  let rt = initialRt;
  let res = await sendTwirp(method, payload, seedId, meta.sn, rt, options);
  if (res.error && res.rejected && cookieHeader() && !refreshBlocked()) {
    log("Request rejected (code=" + res.code + "), refreshing site assets and retrying once");
    try {
      const fresh = await bootstrap(true);
      rt = await runtime(fresh);
      const again = await sendTwirp(method, payload, seedId, fresh.sn, rt, options);
      if (!again.error) {
        clearRefreshFailed();
        return again.data;
      }
      res = again;
      if (again.rejected) markRefreshFailed();
    } catch (e) {
      if (isRiskControlError(e)) {
        log("Forced asset refresh hit risk control: " + sanitizeErrorMessage(e && e.message ? e.message : String(e)));
        throw riskControlError(e);
      }
      markRefreshFailed();
      log("Forced asset refresh failed: " + sanitizeErrorMessage(e && e.message ? e.message : String(e)));
    }
  }
  if (res.error) {
    const safe = sanitizeErrorMessage(res.error);
    const msg = safe.indexOf("[risk-control]") === 0 ? safe : method + " failed: " + safe;
    throw new Error(msg);
  }
  return res.data;
}

// ---------------------------------------------------------------- Business commands

async function comicDetail(params) {
  const id = Number(params && (params.comic_id || params.media_id));
  if (!id || !Number.isFinite(id) || id <= 0) throw new Error("Missing comic_id");
  return { data: await callTwirp("ComicDetail", { comic_id: id }, id, {}) };
}

async function imageIndex(params) {
  const id = Number(params && params.ep_id);
  if (!id || !Number.isFinite(id) || id <= 0) throw new Error("Missing ep_id");
  return { data: await callTwirp("GetImageIndex", { ep_id: id }, id, {}) };
}

/**
 * Generate client ECDH P-256 key pair.
 * `m1`: base64 of 65-byte raw public point (sent to ImageToken);
 * `key`: base64 of private JWK JSON (used to decrypt encrypted pages).
 */
async function generateEcdhKeyPair() {
  const subtle = crypto.webcrypto.subtle;
  const pair = await subtle.generateKey({ name: "ECDH", namedCurve: "P-256" }, true, ["deriveKey", "deriveBits"]);
  const raw = await subtle.exportKey("raw", pair.publicKey);
  const jwk = await subtle.exportKey("jwk", pair.privateKey);
  return {
    m1: Buffer.from(raw).toString("base64"),
    key: Buffer.from(JSON.stringify(jwk)).toString("base64"),
  };
}

/** Append `code=DanmakuInfo` for mangaup CDN when absent (required, never duplicated). */
function withCdnCode(url) {
  const normalized = normalizeUrl(url);
  if (!normalized || /[?&]code=/.test(normalized)) return normalized;
  return normalized + (normalized.includes("?") ? "&" : "?") + "code=DanmakuInfo";
}

/** Pure merge/validation of GetImageIndex images and ImageToken entries. */
function buildChapterPages(epId, images, tokens, pairKey) {
  if (!Array.isArray(images) || images.length === 0) {
    throw new Error("Chapter has no pages");
  }
  if (!Array.isArray(tokens)) {
    throw new Error("ImageToken returned invalid format");
  }
  if (tokens.length !== images.length) {
    throw new Error(
      "ImageToken entry count mismatch (expected " + images.length + ", got " + tokens.length + ")"
    );
  }
  const pages = [];
  for (let i = 0; i < images.length; i++) {
    const img = images[i] || {};
    const t = tokens[i] || {};
    const imgPath = typeof img.path === "string" ? img.path : "";
    const tokenPath = typeof t.path === "string" ? t.path : "";
    if (imgPath && tokenPath && imgPath !== tokenPath) {
      throw new Error("ImageToken path mismatch at page " + (i + 1));
    }
    const rawUrl = t.complete_url || t.url || "";
    if (!rawUrl || typeof rawUrl !== "string") {
      throw new Error("Missing download URL for page " + (i + 1));
    }
    pages.push({
      index: i,
      path: img.path,
      url: withCdnCode(normalizeUrl(rawUrl)),
      x: img.x || 0,
      y: img.y || 0,
      encrypted: !!t.hit_encrpyt,
    });
  }
  return { ep_id: epId, count: pages.length, key: pairKey, pages: pages };
}

async function chapterPages(params) {
  const epId = Number(params && params.ep_id);
  if (!epId || !Number.isFinite(epId) || epId <= 0) throw new Error("Missing ep_id");
  const index = await imageIndex({ ep_id: epId });
  const images = index.data && index.data.images;
  if (!Array.isArray(images) || !images.length) throw new Error("Chapter has no pages");
  const paths = [];
  for (let i = 0; i < images.length; i++) {
    const item = images[i];
    const p = item && item.path;
    paths.push(p === undefined || p === null ? "" : typeof p === "string" ? p : String(p));
  }
  const pair = await generateEcdhKeyPair();
  const list = await callTwirp("ImageToken", { urls: JSON.stringify(paths), m1: pair.m1 }, undefined, {});
  const tokens = Array.isArray(list) ? list : list && Array.isArray(list.list) ? list.list : null;
  if (!tokens) throw new Error("ImageToken returned invalid format");
  return buildChapterPages(epId, images, tokens, pair.key);
}

async function ensureImageDecryptor(rt) {
  if (!IMAGE_DECRYPTOR_PROMISE) {
    const pending = (async () => {
      if (typeof rt.spNK.a0 === "function") {
        await awaitContext(rt.bridge, rt.spNK.a0());
      }
      const fn = rt.ctx.a1_h17mj9;
      if (typeof fn !== "function") {
        throw new Error("Site SDK did not provide image decryptor (a1_h17mj9)");
      }
      return fn;
    })();
    IMAGE_DECRYPTOR_PROMISE = pending;
    pending.catch(() => {
      if (IMAGE_DECRYPTOR_PROMISE === pending) IMAGE_DECRYPTOR_PROMISE = null;
    });
  }
  return IMAGE_DECRYPTOR_PROMISE;
}

/** Site wasm uses fixed buffers that are not reentrant; serialize decrypt calls. */
function serializedDecrypt(rt, task) {
  const run = (rt.decryptQueue || Promise.resolve()).then(task, task);
  rt.decryptQueue = run.then(
    () => {},
    () => {}
  );
  return run;
}

/**
 * Reset the sandbox spNK image-key LRU first, then clear the host CryptoKey map.
 * Clearing the host map while the sandbox still holds old key wrappers breaks later decrypts.
 */
function awaitHostWithTimeout(promiseLike, timeoutMs, label) {
  return new Promise((resolve, reject) => {
    let settled = false;
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      reject(new Error("等待 " + label + " 超时 (timed out after " + timeoutMs + "ms)"));
    }, timeoutMs);
    Promise.resolve(promiseLike).then(
      (value) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        resolve(value);
      },
      (error) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        reject(error);
      }
    );
  });
}

async function clearSandboxCryptoKeys(rt, options) {
  if (!rt) return;
  const rawTimeout = Number(
    options && typeof options === "object" ? options.timeoutMs : options
  );
  const envTimeout = Number(
    process.env.MANGA_CLEAR_KEYS_TIMEOUT_MS || process.env.MANGA_CLEAR_IMAGE_KEYS_TIMEOUT_MS
  );
  const timeoutMs =
    Number.isFinite(rawTimeout) && rawTimeout > 0
      ? rawTimeout
      : Number.isFinite(envTimeout) && envTimeout > 0
        ? envTimeout
        : CLEAR_IMAGE_KEYS_TIMEOUT_MS;
  const invalidateRuntime = () => {
    if (RUNTIME_CACHE && RUNTIME_CACHE === rt) {
      RUNTIME_CACHE = null;
      IMAGE_DECRYPTOR_PROMISE = null;
    }
    SANDBOX_CRYPTO_KEYS.clear();
  };
  await serializedDecrypt(rt, async () => {
    let cleared = false;
    try {
      if (rt.spNK && typeof rt.spNK.clearImageKeys === "function") {
        const pending = rt.spNK.clearImageKeys();
        // Real sandbox promises are cross-realm (not instanceof host Promise); synthetic
        // test runtimes may return a host Promise, which must not be passed into the sandbox.
        if (rt.bridge && !(pending instanceof Promise)) {
          try {
            await awaitContext(rt.bridge, pending, timeoutMs);
          } catch (e) {
            const message = e && e.message ? String(e.message) : "";
            if (/超时/.test(message)) {
              throw new Error("等待 clearImageKeys 超时 (timed out after " + timeoutMs + "ms)");
            }
            throw e;
          }
        } else {
          await awaitHostWithTimeout(pending, timeoutMs, "clearImageKeys");
        }
        cleared = true;
      }
    } catch (e) {
      invalidateRuntime();
      throw e;
    }
    if (cleared) {
      SANDBOX_CRYPTO_KEYS.clear();
    } else {
      invalidateRuntime();
    }
  });
}

/** Validate a site SDK image-decrypt result ({code, bcode, data}) and return plaintext Buffer. */
function parseDecryptResultBytes(out) {
  if (!out || typeof out !== "object") throw new Error("Image decrypt failed: no result from site SDK");
  if (out.code !== 0) {
    throw new Error(
      "Image decrypt failed: code=" + out.code + " bcode=" + (out.bcode || 0) + (out.msg ? " " + out.msg : "")
    );
  }
  if (!out.data || !(out.data.length > 0 || out.data.byteLength > 0)) {
    throw new Error("Image decrypt failed: empty data");
  }
  const bytes = contextBytesToBuffer(out.data);
  if (!bytes.length) throw new Error("Image decrypt failed: empty data");
  return bytes;
}

/** Only first byte 0x08 and not a known image format is treated as an encrypted DRM payload. */
function isEncryptedPayload(buf) {
  return !!buf && buf.length > 0 && buf[0] === 0x08 && sniffFormat(buf) === "unknown";
}

async function fetchImageWithRuntime(getRuntime, item) {
  if (!item || typeof item !== "object") throw new Error("Invalid image item");
  if (!item.url || typeof item.url !== "string") throw new Error("Missing url");
  if (!item.out || typeof item.out !== "string") throw new Error("Missing out path");
  const url = normalizeUrl(item.url);
  // requestOnce sends Referer: https://manga.bilibili.com/ and browser UA by default.
  const buf = await fetchBinary(url);
  // Many `hit_encrpyt=true` URLs return plaintext JPEG directly; only decrypt DRM payloads.
  const encrypted = isEncryptedPayload(buf);
  let bytes = buf;
  if (encrypted) {
    if (!item.key) throw new Error("Missing key for encrypted image");
    const rt = await getRuntime();
    const decryptImage = await ensureImageDecryptor(rt);
    // input Uint8Array is created inside ctx; decrypt runs under serializedDecrypt with numeric arg 3.
    const input = contextBytesFromBase64(rt.ctx, buf);
    const out = await serializedDecrypt(rt, () =>
      awaitContext(rt.bridge, decryptImage(item.key, input, url, 3))
    );
    bytes = parseDecryptResultBytes(out);
  }
  const format = sniffFormat(bytes);
  if (format === "unknown") {
    throw new Error("Downloaded bytes are not a supported image (" + bytes.length + " bytes)");
  }
  writeFileAtomic(item.out, bytes);
  return { ok: true, format: format, encrypted: encrypted, bytes: bytes.length };
}

async function fetchImages(params) {
  const items = params && Array.isArray(params.images) ? params.images : [];
  if (!items.length) return { results: [] };
  const rawConc = params.concurrency === undefined ? 2 : Math.floor(Number(params.concurrency));
  const concurrency = Math.min(4, Math.max(1, Number.isFinite(rawConc) ? rawConc : 2));
  // Lazy runtime: plaintext images (JPEG/PNG/WebP/AVIF) never need wasm bootstrap.
  let runtimePromise = null;
  const getRuntime = () => {
    if (!runtimePromise) {
      runtimePromise = ensureRuntime().then((r) => r.rt);
      runtimePromise.catch(() => {
        runtimePromise = null;
      });
    }
    return runtimePromise;
  };
  const results = new Array(items.length);
  let nextIndex = 0;
  async function worker() {
    for (;;) {
      const index = nextIndex++;
      if (index >= items.length) return;
      try {
        results[index] = await fetchImageWithRuntime(getRuntime, items[index]);
      } catch (e) {
        const message = e && e.message ? e.message : String(e);
        results[index] = { ok: false, error: sanitizeErrorMessage(message) };
      }
    }
  }
  await Promise.all(Array.from({ length: Math.min(concurrency, items.length) }, () => worker()));
  if (runtimePromise) {
    try {
      const rt = await runtimePromise;
      await clearSandboxCryptoKeys(rt);
    } catch (e) {
      log("Crypto key cleanup failed: " + sanitizeErrorMessage(e && e.message ? e.message : String(e)));
    }
  }
  return { results: results };
}

function sniffFormat(buf) {
  if (!buf || typeof buf !== "object") return "unknown";
  let b = buf;
  if (!Buffer.isBuffer(b)) {
    try {
      b = contextBytesToBuffer(b);
    } catch (_) {
      return "unknown";
    }
  }
  if (b.length >= 3 && b[0] === 0xff && b[1] === 0xd8 && b[2] === 0xff) return "jpeg";
  if (b.length >= 8 && b.subarray(0, 8).toString("hex") === "89504e470d0a1a0a") return "png";
  if (b.length >= 12 && b.toString("ascii", 0, 4) === "RIFF" && b.toString("ascii", 8, 12) === "WEBP") return "webp";
  if (b.length >= 12 && b.toString("ascii", 4, 8) === "ftyp" && b.toString("ascii", 8, 12) === "avif") return "avif";
  return "unknown";
}

// ---------------------------------------------------------------- CLI & serve

const COMMANDS = Object.create(null);
Object.defineProperty(COMMANDS, "comic-detail", { value: comicDetail, enumerable: true });
Object.defineProperty(COMMANDS, "chapter-pages", { value: chapterPages, enumerable: true });
Object.defineProperty(COMMANDS, "fetch-images", { value: fetchImages, enumerable: true });

const USAGE =
  "Usage: node manga-signer.cjs <serve|comic-detail|chapter-pages|fetch-images> ['<json args>']";

function isValidCommand(command) {
  return typeof command === "string" && Object.prototype.hasOwnProperty.call(COMMANDS, command);
}

/** Remove credentials/userinfo and URL query strings from error text before logging or returning. */
function sanitizeErrorMessage(message) {
  return String(message || "Unknown error")
    .replace(/\b(https?):\/\/[^/@\s?#]+:[^/@\s?#]*@/gi, "$1://")
    .replace(/\b(https?:\/\/[^\s?#]+)[?#][^\s]*/gi, "$1")
    .slice(0, 1000);
}

function writeJsonLine(obj) {
  return new Promise((resolve) => {
    process.stdout.write(JSON.stringify(obj) + "\n", resolve);
  });
}

async function main() {
  const argv = process.argv.slice(2);
  const command = argv[0];

  if (command === "serve") {
    await serve();
    return;
  }

  if (!isValidCommand(command)) {
    console.error(USAGE);
    process.exitCode = 2;
    return;
  }

  resetApiCalls();
  let rawArgs = argv[1] || "";
  if (!rawArgs && process.env.MANGA_ARGS_STDIN === "1") {
    try {
      rawArgs = fs.readFileSync(0, "utf8").trim();
    } catch (_) {
      rawArgs = "";
    }
  }
  let args = {};
  if (rawArgs) {
    try {
      const parsed = JSON.parse(rawArgs);
      if (parsed && typeof parsed === "object") args = parsed;
    } catch (e) {
      await writeJsonLine({
        ok: false,
        error: "Invalid JSON args",
        api_calls: getApiCalls(),
      });
      process.exitCode = 1;
      return;
    }
  }
  applySessionArgs(args);
  try {
    const result = await COMMANDS[command](args);
    await writeJsonLine({ ok: true, result: result, api_calls: getApiCalls() });
    process.exit(0);
  } catch (e) {
    const message = sanitizeErrorMessage(e && e.message ? e.message : String(e));
    await writeJsonLine({ ok: false, error: message, api_calls: getApiCalls() });
    console.error("ERROR: " + message);
    process.exit(1);
  }
}

function serve() {
  return new Promise((resolve) => {
    let buffer = "";
    let chain = Promise.resolve();
    let closing = false;

    const shutdown = () => {
      if (closing) return;
      closing = true;
      process.stdout.write("", () => {
        process.exit(0);
      });
      // Fallback in case stdout callback never fires.
      setTimeout(() => process.exit(0), 1000).unref();
    };

    const handleRequest = async (line) => {
      const trimmed = line.trim();
      if (!trimmed) return;
      let req = null;
      try {
        req = JSON.parse(trimmed);
      } catch (_) {
        await writeJsonLine({ id: null, ok: false, error: "Invalid JSON request", api_calls: 0 });
        return;
      }
      if (!req || typeof req !== "object" || Array.isArray(req)) {
        await writeJsonLine({ id: null, ok: false, error: "Invalid request", api_calls: 0 });
        return;
      }
      const id = req.id !== undefined ? req.id : null;
      if (req.cmd === "shutdown") {
        await writeJsonLine({ id: id, ok: true, result: { shutdown: true }, api_calls: 0 });
        shutdown();
        return;
      }
      resetApiCalls();
      applySessionArgs(req);
      if (!isValidCommand(req.cmd)) {
        await writeJsonLine({
          id: id,
          ok: false,
          error: "Unknown command",
          api_calls: getApiCalls(),
        });
        return;
      }
      const args = req.args && typeof req.args === "object" ? req.args : {};
      try {
        const result = await COMMANDS[req.cmd](args);
        await writeJsonLine({ id: id, ok: true, result: result, api_calls: getApiCalls() });
      } catch (e) {
        const message = sanitizeErrorMessage(e && e.message ? e.message : String(e));
        await writeJsonLine({ id: id, ok: false, error: message, api_calls: getApiCalls() });
        if (process.env.MANGA_QUIET !== "1") console.error("ERROR: " + message);
      }
    };

    const enqueueLine = (line) => {
      chain = chain.then(() => handleRequest(line)).catch((e) => {
        console.error("ERROR: " + sanitizeErrorMessage(e && e.message ? e.message : String(e)));
      });
    };

    process.stdin.setEncoding("utf8");
    process.stdin.on("data", (chunk) => {
      if (closing) return;
      buffer += chunk;
      let idx = buffer.indexOf("\n");
      while (idx >= 0) {
        const line = buffer.slice(0, idx);
        buffer = buffer.slice(idx + 1);
        enqueueLine(line);
        idx = buffer.indexOf("\n");
      }
    });
    process.stdin.on("end", () => {
      if (buffer.trim()) enqueueLine(buffer);
      buffer = "";
      chain.then(shutdown, shutdown);
    });
    process.stdin.on("error", () => {
      chain.then(shutdown, shutdown);
    });
    process.stdin.resume();
  });
}

if (require.main === module) {
  main().catch((e) => {
    const message = sanitizeErrorMessage(e && e.message ? e.message : String(e));
    process.stdout.write(JSON.stringify({ ok: false, error: message, api_calls: getApiCalls() }) + "\n", () => {
      console.error("ERROR: " + message);
      process.exit(1);
    });
  });
}

module.exports = {
  createContext,
  installSandboxCrypto,
  awaitContext,
  loadSpNK,
  contextBytesFromBase64,
  contextBytesToBuffer,
  normalizeUrl,
  normalizeProxyUrl,
  redactProxyUrl,
  withCdnCode,
  metaReady,
  writeFileAtomic,
  sniffFormat,
  httpStatusError,
  applySessionArgs,
  buildChapterPages,
  parseDecryptResultBytes,
  isEncryptedPayload,
  isRiskControlCode,
  isValidCommand,
  sanitizeErrorMessage,
  shouldBypassProxy,
  bootstrap,
  probeSnWithCookie,
  runtime,
  ensureRuntime,
  syncRuntimeSession,
  clearSandboxCryptoKeys,
  CLEAR_IMAGE_KEYS_TIMEOUT_MS,
  getSandboxCryptoKeyCountForTest,
  sendTwirp,
  getApiCalls,
  resetApiCalls,
  requestOnce,
  SESSION,
  COMMANDS,
  META_VERSION,
  resetProxyStateForTest,
  proxyAgentForTest: proxyAgent,
  proxyAgent,
};
