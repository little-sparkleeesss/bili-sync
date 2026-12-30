"use strict";

// Offline tests for scripts/manga-signer.cjs.
// Run: node --test scripts/tests/manga-signer.test.cjs
// No real network requests are made by any test.

const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("fs");
const os = require("os");
const path = require("path");
const crypto = require("crypto");
const vm = require("vm");
const { spawn, spawnSync } = require("child_process");

const signerPath = path.resolve(__dirname, "..", "manga-signer.cjs");

const baseTmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "manga-signer-test-"));
const mainCacheDir = path.join(baseTmpDir, "cache");
fs.mkdirSync(mainCacheDir, { recursive: true, mode: 0o700 });

process.env.MANGA_CACHE = mainCacheDir;
process.env.MANGA_QUIET = "1";

const signer = require(signerPath);

function cleanEnv(extra) {
  const env = {
    PATH: process.env.PATH || "",
    TMPDIR: os.tmpdir(),
    MANGA_CACHE: mainCacheDir,
    MANGA_QUIET: "1",
  };
  return Object.assign(env, extra || {});
}

function runCli(args, options) {
  return spawnSync(process.execPath, [signerPath, ...args], {
    encoding: "utf8",
    timeout: 15000,
    env: cleanEnv(options && options.env),
    input: (options && options.input) || "",
  });
}

function makeLineReader(stream) {
  const lines = [];
  const waiters = [];
  let buf = "";
  stream.setEncoding("utf8");
  stream.on("data", (chunk) => {
    buf += chunk;
    let idx = buf.indexOf("\n");
    while (idx >= 0) {
      const line = buf.slice(0, idx);
      buf = buf.slice(idx + 1);
      const waiter = waiters.shift();
      if (waiter) waiter(line);
      else lines.push(line);
      idx = buf.indexOf("\n");
    }
  });
  return {
    next(timeoutMs = 8000) {
      if (lines.length) return Promise.resolve(lines.shift());
      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error("Timed out waiting for stdout line")), timeoutMs);
        waiters.push((line) => {
          clearTimeout(timer);
          resolve(line);
        });
      });
    },
  };
}

function hexToBytes(hex) {
  return Uint8Array.from(Buffer.from(hex, "hex"));
}

// ---------------------------------------------------------------- 1. Sandbox & WebCrypto bridge

test("sandbox blocks host escape via Function/Promise/async/generator constructors", async () => {
  const bridge = signer.createContext();
  const ctx = bridge.ctx;
  const cases = [
    '(() => {}).constructor("return typeof process")()',
    '(function(){}).constructor("return typeof process")()',
    'crypto.subtle.digest.constructor("return typeof process")()',
    'crypto.getRandomValues.constructor("return typeof process")()',
    'Promise.resolve().constructor.constructor("return typeof process")()',
    '(async () => {}).constructor("return typeof process")()',
    '(async function* () {}).constructor("return typeof process")()',
    '(function* () {}).constructor("return typeof process")()',
    'console.log.constructor("return typeof process")()',
    '({}).constructor.constructor("return typeof process")()',
    'this.constructor.constructor("return typeof process")()',
    'crypto.subtle.digest.constructor("return typeof globalThis.process")()',
    '__installOptions.constructor.constructor("return typeof process")()',
    '__installOptions.loadLegacy.constructor("return typeof process")()',
    'globalThis.constructor.constructor("return typeof process")()',
  ];
  for (const expr of cases) {
    // Resolve async returns inside the sandbox and unwrap generator results to their yielded value.
    const wrapped =
      "Promise.resolve(" + expr + ").then(function(v) {" +
      "  if (v && typeof v.next === 'function') return Promise.resolve(v.next()).then(function(r) { return r && r.value; });" +
      "  return v;" +
      "})";
    const result = await signer.awaitContext(bridge, vm.runInContext(wrapped, ctx), 5000);
    assert.equal(result, "undefined", `typeof process should be undefined in: ${expr}`);
  }
  assert.equal(vm.runInContext("typeof process", ctx), "undefined");
  assert.equal(vm.runInContext("typeof require", ctx), "undefined");
  assert.equal(vm.runInContext("typeof module", ctx), "undefined");
  assert.equal(vm.runInContext("typeof globalThis.__hostBridgeTmp", ctx), "undefined");
  assert.equal(vm.runInContext("typeof crypto.subtle.deriveBits", ctx), "function");
  assert.equal(vm.runInContext("typeof crypto.subtle.importKey", ctx), "function");
  assert.equal(vm.runInContext("typeof crypto.subtle.decrypt", ctx), "function");
});

test("WebCrypto bridge: getRandomValues and SHA-256 digest return correct bytes", async () => {
  const bridge = signer.createContext();
  const ctx = bridge.ctx;
  const randNonZero = vm.runInContext(
    "Array.from(crypto.getRandomValues(new Uint8Array(16))).some(x => x !== 0)",
    ctx
  );
  assert.equal(randNonZero, true);

  // Chain .then inside the context so no host method is exposed to the sandbox.
  const hexPromise = vm.runInContext(
    "crypto.subtle.digest('SHA-256', new Uint8Array([1,2,3])).then(function(buf) {" +
      "  return Array.from(new Uint8Array(buf)).map(function(b) { return b.toString(16).padStart(2, '0'); }).join('');" +
      "})",
    ctx
  );
  const hex = await signer.awaitContext(bridge, hexPromise, 10000);
  const expected = crypto.createHash("sha256").update(Buffer.from([1, 2, 3])).digest("hex");
  assert.equal(hex, expected);

  // Also verify direct digest result is a cross-realm ArrayBuffer that contextBytesToBuffer handles.
  const rawBufPromise = vm.runInContext("crypto.subtle.digest('SHA-256', new Uint8Array([1,2,3]))", ctx);
  const rawBuf = await signer.awaitContext(bridge, rawBufPromise, 10000);
  assert.equal(signer.contextBytesToBuffer(rawBuf).toString("hex"), expected);
});

test("WebCrypto bridge: ECDH P-256 deriveBits + AES-GCM decrypt matches host ciphertext", async () => {
  const subtle = crypto.webcrypto.subtle;
  const clientPair = await subtle.generateKey({ name: "ECDH", namedCurve: "P-256" }, true, ["deriveKey", "deriveBits"]);
  const serverPair = await subtle.generateKey({ name: "ECDH", namedCurve: "P-256" }, true, ["deriveKey", "deriveBits"]);

  const serverPubJwk = await subtle.exportKey("jwk", serverPair.publicKey);
  const clientPrivJwk = await subtle.exportKey("jwk", clientPair.privateKey);

  // Host side: derive shared secret and encrypt a fake JPEG stream (starts with ffd8ffe0).
  const clientPubRaw = new Uint8Array(await subtle.exportKey("raw", clientPair.publicKey));
  assert.equal(clientPubRaw.length, 65);

  const serverPrivRaw = await subtle.exportKey("jwk", serverPair.privateKey);
  const serverPrivKeyObj = await subtle.importKey(
    "jwk",
    serverPrivRaw,
    { name: "ECDH", namedCurve: "P-256" },
    false,
    ["deriveKey", "deriveBits"]
  );
  const clientPubObj = await subtle.importKey(
    "raw",
    clientPubRaw,
    { name: "ECDH", namedCurve: "P-256" },
    false,
    []
  );
  const sharedAesKey = await subtle.deriveKey(
    { name: "ECDH", public: clientPubObj },
    serverPrivKeyObj,
    { name: "AES-GCM", length: 256 },
    false,
    ["encrypt"]
  );
  const iv = crypto.getRandomValues(new Uint8Array(12));
  const plaintext = Buffer.concat([
    Buffer.from("ffd8ffe000104a46494600010100000100010000", "hex"),
    Buffer.from("manga decrypted image payload 1234567890"),
  ]);
  const ciphertext = new Uint8Array(await subtle.encrypt({ name: "AES-GCM", iv }, sharedAesKey, plaintext));

  // Pass only a JSON string across the boundary and run the whole a1-style flow inside the sandbox.
  const bridge = signer.createContext();
  const ctx = bridge.ctx;
  ctx.__vectorJson = JSON.stringify({
    pubJwk: serverPubJwk,
    privJwk: clientPrivJwk,
    ivHex: Buffer.from(iv).toString("hex"),
    ctHex: Buffer.from(ciphertext).toString("hex"),
  });
  const resultPromise = vm.runInContext(
    `(function() {
      const v = JSON.parse(globalThis.__vectorJson);
      delete globalThis.__vectorJson;
      const hexToU8 = (hex) => Uint8Array.from(hex.match(/.{2}/g).map((h) => parseInt(h, 16)));
      const toHex = (buf) => Array.from(new Uint8Array(buf)).map((b) => b.toString(16).padStart(2, '0')).join('');
      return crypto.subtle.importKey('jwk', v.privJwk, { name: 'ECDH', namedCurve: 'P-256' }, false, ['deriveKey', 'deriveBits'])
        .then((privKey) => crypto.subtle.importKey('jwk', v.pubJwk, { name: 'ECDH', namedCurve: 'P-256' }, false, [])
          .then((pubKey) => crypto.subtle.deriveBits({ name: 'ECDH', public: pubKey }, privKey, 256)
            .then((bits) => crypto.subtle.importKey('raw', bits, { name: 'AES-GCM' }, false, ['decrypt', 'encrypt'])
              .then((aesKey) => crypto.subtle.decrypt({ name: 'AES-GCM', iv: hexToU8(v.ivHex) }, aesKey, hexToU8(v.ctHex))
                .then((plainBuf) => crypto.subtle.encrypt({ name: 'AES-GCM', iv: hexToU8(v.ivHex) }, aesKey, plainBuf)
                  .then((reEnc) => ({ plainHex: toHex(plainBuf), roundTripHex: toHex(reEnc) })))))));
    })()`,
    ctx
  );
  const out = await signer.awaitContext(bridge, resultPromise, 15000);
  assert.equal(out.plainHex, plaintext.toString("hex"));
  assert.equal(out.roundTripHex, Buffer.from(ciphertext).toString("hex"));
});

// ---------------------------------------------------------------- 2. sniffFormat & bytes helpers

test("sniffFormat recognizes JPEG/PNG/WebP/AVIF and rejects RIFF-WAV and DRM bytes", () => {
  const jpeg = Buffer.concat([Buffer.from("ffd8ffe000104a46", "hex"), Buffer.alloc(16)]);
  const png = Buffer.from("89504e470d0a1a0a0000000d49484452", "hex");
  const webp = Buffer.concat([Buffer.from("RIFF"), Buffer.from([0x24, 0, 0, 0]), Buffer.from("WEBPVP8 ")]);
  const wav = Buffer.concat([Buffer.from("RIFF"), Buffer.from([0x24, 0, 0, 0]), Buffer.from("WAVEfmt ")]);
  const avif = Buffer.concat([Buffer.from([0, 0, 0, 0x20]), Buffer.from("ftypavif"), Buffer.alloc(8)]);
  const drm = Buffer.concat([Buffer.from([0x08, 0x99, 0x12, 0x34]), Buffer.alloc(32)]);

  assert.equal(signer.sniffFormat(jpeg), "jpeg");
  assert.equal(signer.sniffFormat(png), "png");
  assert.equal(signer.sniffFormat(webp), "webp");
  assert.equal(signer.sniffFormat(avif), "avif");
  assert.equal(signer.sniffFormat(wav), "unknown");
  assert.equal(signer.sniffFormat(drm), "unknown");
  assert.equal(signer.sniffFormat(Buffer.from("89504e47", "hex")), "unknown");
  assert.equal(signer.sniffFormat(Buffer.alloc(0)), "unknown");
});

test("contextBytesFromBase64 and contextBytesToBuffer round-trip cross-realm bytes", () => {
  const bridge = signer.createContext();
  const input = Buffer.from("ffd8ffe0-deadbeef", "hex");
  const ctxBytes = signer.contextBytesFromBase64(bridge.ctx, input);
  assert.equal(signer.contextBytesToBuffer(ctxBytes).equals(input), true);
  assert.equal(vm.runInContext("new Uint8Array(" + JSON.stringify(Array.from(ctxBytes)) + ").length", bridge.ctx), input.length);

  const ab = vm.runInContext("Uint8Array.from([0, 128, 255]).buffer", bridge.ctx);
  assert.deepEqual(Array.from(signer.contextBytesToBuffer(ab)), [0, 128, 255]);
});

// ---------------------------------------------------------------- 3. Proxy URL & proxy agent

test("normalizeProxyUrl and proxyAgent validate schemes and never fall back silently", () => {
  const origProxy = signer.SESSION.proxy;
  const origNoProxy = signer.SESSION.noProxy;
  try {
    assert.equal(signer.normalizeProxyUrl("127.0.0.1:7890"), "http://127.0.0.1:7890");
    assert.equal(signer.normalizeProxyUrl("http://127.0.0.1:7890"), "http://127.0.0.1:7890");
    assert.equal(signer.normalizeProxyUrl("https://proxy.local:8443"), "https://proxy.local:8443");
    assert.equal(signer.normalizeProxyUrl(""), "");

    for (const bad of ["socks5://127.0.0.1:1080", "socks5h://127.0.0.1:1080", "ftp://127.0.0.1:21", "http://[::1", "http://"]) {
      assert.throws(() => signer.normalizeProxyUrl(bad), undefined, `should reject: ${bad}`);
      signer.SESSION.proxy = bad;
      signer.resetProxyStateForTest();
      assert.throws(() => signer.proxyAgentForTest(), undefined, `proxyAgent should throw for: ${bad}`);
      assert.throws(() => signer.proxyAgentForTest(), undefined, `proxyAgent must not cache null and direct-connect`);
    }

    signer.SESSION.proxy = "http://user%3Aname:p%40ss@127.0.0.1:7890";
    signer.resetProxyStateForTest();
    const agent = signer.proxyAgentForTest();
    assert.ok(agent, "valid http proxy should produce an agent");
    assert.equal(signer.redactProxyUrl("http://user:pass@127.0.0.1:7890"), "http://127.0.0.1:7890");
    assert.equal(signer.redactProxyUrl("user:pass@127.0.0.1:7890"), "http://127.0.0.1:7890");
    assert.equal(signer.redactProxyUrl("socks5://user:pass@127.0.0.1:1080").includes("pass"), false);

    signer.SESSION.proxy = "";
    signer.resetProxyStateForTest();
    assert.equal(signer.proxyAgentForTest(), null);

    signer.SESSION.noProxy = ".hdslb.com, *.bilibili.com example.com:443 *internal*";
    assert.equal(signer.shouldBypassProxy("i0.hdslb.com"), true);
    assert.equal(signer.shouldBypassProxy("manga.bilibili.com"), true);
    assert.equal(signer.shouldBypassProxy("api.example.com", ".example.com"), true);
    assert.equal(signer.shouldBypassProxy("example.com", "*"), true);
    assert.equal(signer.shouldBypassProxy("other.org", ".hdslb.com"), false);
  } finally {
    signer.SESSION.proxy = origProxy;
    signer.SESSION.noProxy = origNoProxy;
    signer.resetProxyStateForTest();
  }
});

// ---------------------------------------------------------------- 4. loadSpNK

test("loadSpNK executes module body and returns populated first parameter t", () => {
  const dir = fs.mkdtempSync(path.join(baseTmpDir, "spnk-"));
  const file = path.join(dir, "spNK.fake.body.js");
  fs.writeFileSync(file, 't.foo = function() { return 42; }; t.bar = "ok";\n');
  const bridge = signer.createContext();
  const meta = { spNKFile: file, wasmName: "manga.fake.wasm", base: "https://i0.hdslb.com/bfs/manga-static/manga-pc/" };
  const mod = signer.loadSpNK(bridge.ctx, meta);
  assert.ok(mod, "loadSpNK must not return undefined");
  assert.equal(typeof mod.foo, "function");
  assert.equal(mod.foo(), 42);
  assert.equal(mod.bar, "ok");
  assert.equal(vm.runInContext("__spNKReq.p", bridge.ctx), meta.base);
});

// ---------------------------------------------------------------- 5. chapterPages / buildChapterPages validation

test("buildChapterPages validates token count, path and URL and appends code once", () => {
  const images = [
    { path: "a.jpg", x: 800, y: 1200 },
    { path: "b.jpg", x: 640, y: 960 },
    { path: "c.jpg", x: 0, y: 0 },
  ];
  const tokens = [
    { path: "a.jpg", complete_url: "http://mangaup.hdslb.com/cpx?token=abc&foo=1", hit_encrpyt: true },
    { path: "b.jpg", url: "https://i0.hdslb.com/b.jpg?code=DanmakuInfo", hit_encrpyt: false },
    { path: "", url: "http://i0.hdslb.com/c.jpg", hit_encrpyt: 0 },
  ];
  const result = signer.buildChapterPages(934687, images, tokens, "PRIVATE_KEY");
  assert.equal(result.ep_id, 934687);
  assert.equal(result.count, 3);
  assert.equal(result.key, "PRIVATE_KEY");
  assert.equal(result.pages.length, 3);
  assert.deepEqual(result.pages[0], {
    index: 0,
    path: "a.jpg",
    url: "https://mangaup.hdslb.com/cpx?token=abc&foo=1&code=DanmakuInfo",
    x: 800,
    y: 1200,
    encrypted: true,
  });
  assert.equal(result.pages[1].url, "https://i0.hdslb.com/b.jpg?code=DanmakuInfo");
  assert.equal(result.pages[1].encrypted, false);
  assert.equal(result.pages[2].url, "https://i0.hdslb.com/c.jpg?code=DanmakuInfo");

  // Token count less than images by 1.
  assert.throws(() => signer.buildChapterPages(1, images, tokens.slice(0, 2), "K"), /count mismatch/);
  // Token count greater than images by 1.
  assert.throws(() => signer.buildChapterPages(1, images, [...tokens, tokens[0]], "K"), /count mismatch/);
  // Both paths non-empty and different.
  assert.throws(
    () =>
      signer.buildChapterPages(
        1,
        images,
        [{ path: "other.jpg", url: "https://i0.hdslb.com/1.jpg" }, tokens[1], tokens[2]],
        "K"
      ),
    /path mismatch/
  );
  // Empty URL on page 2.
  assert.throws(
    () =>
      signer.buildChapterPages(
        1,
        images,
        [tokens[0], { path: "b.jpg", complete_url: "", url: "" }, tokens[2]],
        "K"
      ),
    /Missing download URL/
  );
  // Empty images array.
  assert.throws(() => signer.buildChapterPages(1, [], [], "K"), /no pages/);
  // Non-array tokens.
  assert.throws(() => signer.buildChapterPages(1, images, null, "K"), /invalid format/);
});

// ---------------------------------------------------------------- 6. Cache & pure helpers

test("metaReady requires version, ready, sn, cryptoFile and non-empty asset files", () => {
  const dir = fs.mkdtempSync(path.join(baseTmpDir, "meta-"));
  const files = ["m.wasm", "sp.js", "fp.js", "cl.js", "cr.js"];
  for (const f of files) fs.writeFileSync(path.join(dir, f), "x");
  const meta = {
    version: signer.META_VERSION,
    ready: true,
    sn: "1E74C20E5720FBF3BB351965D7A9DFC1",
    cryptoFile: "cr.js",
    wasmFile: "m.wasm",
    spNKFile: "sp.js",
    fingerprintFile: "fp.js",
    clientFile: "cl.js",
  };
  assert.equal(signer.metaReady(meta, dir), true);
  assert.equal(signer.metaReady(Object.assign({}, meta, { ready: false }), dir), false);
  assert.equal(signer.metaReady(Object.assign({}, meta, { version: 1 }), dir), false);
  assert.equal(signer.metaReady(Object.assign({}, meta, { sn: "" }), dir), false);
  assert.equal(signer.metaReady(Object.assign({}, meta, { cryptoFile: "" }), dir), false);
  assert.equal(signer.metaReady(Object.assign({}, meta, { wasmFile: "missing.wasm" }), dir), false);

  fs.writeFileSync(path.join(dir, "empty.wasm"), "");
  assert.equal(signer.metaReady(Object.assign({}, meta, { wasmFile: "empty.wasm" }), dir), false);
});

test("writeFileAtomic writes 0600 files and leaves no temp files behind", () => {
  const dir = path.join(baseTmpDir, "atomic", "nested");
  const target = path.join(dir, "out.jpg");
  signer.writeFileAtomic(target, Buffer.from("hello"));
  assert.equal(fs.readFileSync(target, "utf8"), "hello");
  if (process.platform !== "win32") {
    assert.equal(fs.statSync(target).mode & 0o777, 0o600);
    assert.equal(fs.statSync(dir).mode & 0o777, 0o700);
  }
  signer.writeFileAtomic(target, Buffer.from("world!"));
  assert.equal(fs.readFileSync(target, "utf8"), "world!");
  assert.deepEqual(fs.readdirSync(dir), ["out.jpg"]);
});

test("httpStatusError marks only HTTP 412 as risk-control and strips URL query tokens", () => {
  const url = "https://mangaup.hdslb.com/cpx?token=supersecrettoken123";
  const err412 = signer.httpStatusError("Download failed", 412, url);
  assert.match(err412.message, /^\[risk-control\] /);
  assert.equal(err412.message.includes("supersecrettoken123"), false);
  for (const status of [403, 429, 404, 500]) {
    const err = signer.httpStatusError("Download failed", status, url);
    assert.equal(err.message.includes("[risk-control]"), false);
    assert.match(err.message, new RegExp("HTTP " + status));
    assert.equal(err.message.includes("supersecrettoken123"), false);
  }
});

test("risk-control codes and decrypt result helpers behave strictly", () => {
  assert.equal(signer.isRiskControlCode(-352), true);
  assert.equal(signer.isRiskControlCode(-412), true);
  for (const code of [0, 99, 403, 429, 404, 500, undefined, "-352"]) {
    assert.equal(signer.isRiskControlCode(code), false, `code ${code} must not be risk-control`);
  }

  const imgBytes = Buffer.from("ffd8ffe00010", "hex");
  assert.equal(signer.isEncryptedPayload(Buffer.from([0x08, 1, 2, 3])), true);
  assert.equal(signer.isEncryptedPayload(Buffer.from("ffd8ff08", "hex")), false);

  const bridge = signer.createContext();
  const ctxData = signer.contextBytesFromBase64(bridge.ctx, imgBytes);
  const outBytes = signer.parseDecryptResultBytes({ code: 0, bcode: 0, data: ctxData });
  assert.equal(outBytes.equals(imgBytes), true);
  assert.throws(() => signer.parseDecryptResultBytes({ code: 1, bcode: 4 }), /code=1 bcode=4/);
  assert.throws(() => signer.parseDecryptResultBytes({ code: 0, data: [] }), /empty data/);
  assert.throws(() => signer.parseDecryptResultBytes(null), /no result/);
});

test("signer source contains no cross-process cache lock machinery and guards command table", () => {
  const source = fs.readFileSync(signerPath, "utf8");
  for (const removed of [".bootstrap.lock", "acquireCacheLock", "CacheLockTimeoutError", "isCacheLockTimeout"]) {
    assert.equal(source.includes(removed), false, `must not contain ${removed}`);
  }
  assert.equal(source.includes("inFlightBootstrap"), true);
  assert.equal(signer.isValidCommand("comic-detail"), true);
  assert.equal(signer.isValidCommand("chapter-pages"), true);
  assert.equal(signer.isValidCommand("fetch-images"), true);
  for (const bad of ["constructor", "toString", "__proto__", "valueOf", "hasOwnProperty", "serve", "nonexistent"]) {
    assert.equal(signer.isValidCommand(bad), false, `${bad} must not be in command whitelist`);
  }
});

// ---------------------------------------------------------------- 7. CLI one-shot mode

test("CLI rejects prototype names and unknown commands with exit code 2", () => {
  for (const command of ["constructor", "toString", "__proto__", "valueOf", "hasOwnProperty", "no-such-command", ""]) {
    const args = command ? [command, "{}"] : [];
    const res = runCli(args);
    assert.equal(res.status, 2, `command ${JSON.stringify(command)} should exit with code 2: ${res.stdout}`);
    assert.equal(res.stdout.includes('"ok":true'), false);
    assert.match(res.stderr, /Usage: node manga-signer\.cjs/);
  }
});

test("CLI comic-detail without comic_id emits single-line JSON and never leaks cookie", () => {
  const secret = "SESSDATA=super_secret_cookie_value_987654";
  const res = runCli(["comic-detail"], {
    env: { MANGA_ARGS_STDIN: "1", MANGA_PROXY: "" },
    input: JSON.stringify({ cookie: secret }),
  });
  assert.notEqual(res.status, 2);
  const trimmed = res.stdout.trim();
  assert.equal(trimmed.split("\n").length, 1, "stdout must be exactly one line");
  const parsed = JSON.parse(trimmed);
  assert.equal(parsed.ok, false);
  assert.equal(typeof parsed.api_calls, "number");
  assert.match(parsed.error, /comic_id/);
  assert.equal(res.stdout.includes("super_secret_cookie_value_987654"), false);
  assert.equal(res.stderr.includes("super_secret_cookie_value_987654"), false);
});

// ---------------------------------------------------------------- 8. serve NDJSON mode

test("serve handles NDJSON requests serially, rejects bad commands without leaking cookies, and shuts down cleanly", async () => {
  const child = spawn(process.execPath, [signerPath, "serve"], {
    env: cleanEnv({ MANGA_PROXY: "" }),
    stdio: ["pipe", "pipe", "pipe"],
  });
  let stderrBuf = "";
  child.stderr.setEncoding("utf8");
  child.stderr.on("data", (d) => {
    stderrBuf += d;
  });
  const reader = makeLineReader(child.stdout);

  const send = (obj) => child.stdin.write(JSON.stringify(obj) + "\n");
  const sendRaw = (line) => child.stdin.write(line + "\n");
  const cookieSecret = "SESSDATA=should_never_appear_in_output_12345";

  try {
    send({ id: 1, cmd: "nonexistent", args: {}, cookie: cookieSecret });
    const r1 = JSON.parse(await reader.next());
    assert.equal(r1.id, 1);
    assert.equal(r1.ok, false);
    assert.equal(typeof r1.api_calls, "number");
    assert.equal(JSON.stringify(r1).includes("should_never_appear_in_output_12345"), false);

    send({ id: "req-2", cmd: "comic-detail", args: {}, cookie: cookieSecret, proxy: "" });
    const r2 = JSON.parse(await reader.next());
    assert.equal(r2.id, "req-2");
    assert.equal(r2.ok, false);
    assert.equal(r2.api_calls, 0, "missing comic_id must fail before any HTTP request");
    assert.match(r2.error, /comic_id/);
    assert.equal(JSON.stringify(r2).includes("should_never_appear_in_output_12345"), false);

    send({ id: 3, cmd: "chapter-pages", args: { cookie: cookieSecret } });
    const r3 = JSON.parse(await reader.next());
    assert.equal(r3.id, 3);
    assert.equal(r3.ok, false);
    assert.equal(r3.api_calls, 0);
    assert.match(r3.error, /ep_id/);

    send({ id: 4, cmd: "constructor" });
    const r4 = JSON.parse(await reader.next());
    assert.equal(r4.id, 4);
    assert.equal(r4.ok, false);
    assert.equal(r4.api_calls, 0);

    send({ id: 5, cmd: "fetch-images", args: {} });
    const r5 = JSON.parse(await reader.next());
    assert.equal(r5.id, 5);
    assert.equal(r5.ok, true);
    assert.deepEqual(r5.result, { results: [] });
    assert.equal(r5.api_calls, 0);

    // Malformed JSON line must not kill the serve loop.
    sendRaw("this is { not json");
    const r6 = JSON.parse(await reader.next());
    assert.equal(r6.ok, false);

    send({ cmd: "shutdown" });
    const r7 = JSON.parse(await reader.next());
    assert.equal(r7.ok, true);

    const exitCode = await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("serve did not exit after shutdown")), 5000);
      child.once("exit", (code) => {
        clearTimeout(timer);
        resolve(code);
      });
    });
    assert.equal(exitCode, 0);
    assert.equal(stderrBuf.includes("should_never_appear_in_output_12345"), false);
  } finally {
    if (child.exitCode === null) child.kill("SIGKILL");
  }
});

test("serve exits 0 on stdin EOF", async () => {
  const child = spawn(process.execPath, [signerPath, "serve"], {
    env: cleanEnv({ MANGA_PROXY: "" }),
    stdio: ["pipe", "pipe", "pipe"],
  });
  const reader = makeLineReader(child.stdout);
  child.stdin.write(JSON.stringify({ id: 99, cmd: "bogus-cmd" }) + "\n");
  child.stdin.end();
  const res = JSON.parse(await reader.next());
  assert.equal(res.id, 99);
  assert.equal(res.ok, false);
  const exitCode = await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error("serve did not exit after stdin EOF")), 5000);
    child.once("exit", (code) => {
      clearTimeout(timer);
      resolve(code);
    });
  });
  assert.equal(exitCode, 0);
});

test.after(() => {
  try {
    fs.rmSync(baseTmpDir, { recursive: true, force: true });
  } catch (_) {
    /* ignore */
  }
});
