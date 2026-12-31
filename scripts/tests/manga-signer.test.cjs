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
const net = require("net");
const dns = require("dns");
const http = require("http");
const https = require("https");
const tls = require("tls");
const { EventEmitter } = require("events");
const { spawn, spawnSync } = require("child_process");

// Hard network guard: tests may only talk to loopback. Installed before requiring the signer.
function isLoopbackHost(host) {
  const text = String(host || "")
    .replace(/^\[|\]$/g, "")
    .toLowerCase();
  if (!text || text === "localhost") return true;
  const family = net.isIP(text);
  if (family === 4) return text.startsWith("127.");
  if (family === 6) return text === "::1" || text === "0:0:0:0:0:0:0:1";
  return false;
}

function hostFromConnectArgs(args) {
  if (!args.length) return "localhost";
  let first = args[0];
  if (Array.isArray(first)) first = first[0];
  if (first && typeof first === "object") {
    if (first.path) return null;
    return first.host || "localhost";
  }
  if (typeof first === "string" && !/^\d+$/.test(first)) return null;
  if (typeof args[1] === "string") return args[1];
  return "localhost";
}

const originalSocketConnect = net.Socket.prototype.connect;
net.Socket.prototype.connect = function (...args) {
  const host = hostFromConnectArgs(args);
  if (host !== null && !isLoopbackHost(host)) {
    throw new Error("Blocked non-loopback network connection: " + host);
  }
  return originalSocketConnect.apply(this, args);
};

const originalDnsLookup = dns.lookup;
dns.lookup = function (hostname, options, callback) {
  let opts = options;
  let cb = callback;
  if (typeof options === "function") {
    cb = options;
    opts = {};
  }
  if (!isLoopbackHost(hostname)) {
    const err = new Error("Blocked non-loopback DNS lookup: " + hostname);
    err.code = "ENETUNREACH";
    if (typeof cb === "function") process.nextTick(cb, err);
    return;
  }
  return originalDnsLookup.call(dns, hostname, opts, cb);
};
if (dns.promises && typeof dns.promises.lookup === "function") {
  const originalPromisesLookup = dns.promises.lookup;
  dns.promises.lookup = async function (hostname, options) {
    if (!isLoopbackHost(hostname)) {
      throw new Error("Blocked non-loopback DNS lookup: " + hostname);
    }
    return originalPromisesLookup.call(dns.promises, hostname, options);
  };
}

const TEST_TLS_CERT = `-----BEGIN CERTIFICATE-----
MIIDBDCCAeygAwIBAgIUYynyOQbk+WW1/uQteVbc930OqjEwDQYJKoZIhvcNAQEL
BQAwFDESMBAGA1UEAwwJMTI3LjAuMC4xMB4XDTI2MTIzMTAyMzIwM1oXDTM2MTIy
ODAyMzIwM1owFDESMBAGA1UEAwwJMTI3LjAuMC4xMIIBIjANBgkqhkiG9w0BAQEF
AAOCAQ8AMIIBCgKCAQEA/UK9ijMWnsvg2gnzCr0BvlhSMMRKCZ4nVNuCl4LRwmzu
Q3Svod6aLlCCdYjJUJirtF57blV8kLIBXfo5G7EZLjLM4WUrXht+EW/oLKngRCRk
Rha2rxQ/2VVbNNw4nTy9ORiWAlCDbjixTcPAKJX59FXvYRbPxi3l0L98xW+Xk+wP
zOR9tjbVbkZ9Qm5h7/UqIpm/Mzyf2wct0AlbNybCHh05ajhI3eEie+FS1QYtVpo0
K5vFbEwE2UD+RfcNMX7CYbXf96NbNf6VsXhXBl0gw2r+mPCIep2r5D5mkbC+1Upf
mKzLBzaG8VIHYwM9GqJ0T7ki4I6NYfCMTM7WiqcXWQIDAQABo04wTDAdBgNVHQ4E
FgQUQEDXRghml7v0owyvHlYULusg4wQwDwYDVR0TAQH/BAUwAwEB/zAaBgNVHREE
EzARhwR/AAABgglsb2NhbGhvc3QwDQYJKoZIhvcNAQELBQADggEBAKCmI7rbkHz5
8COI5Esdstd7bxDkITjsP6Bf7x1cRT+JTNsOPQQ3SY1KQB0rDHW0VXo0umjdPhMJ
ccA1wa7Sn/lMC86b/ook5S2+yhpnh8V/0XGUG0c+gY1dkgmh21/PlcdDaTSMUBcP
kDFiLR5wCDCEaPpn3UEiU+NWZ37FC4XA2uJDx4wSbjw/9KgPzCHS8JeknpKgDIIr
TIBdlnRN3ZZvPoks793pJsuzulR5TQy2qdwG8Dl4j3vd9sFXLr8dvqre9IS2MGFr
uvoFlHuKR1M8o07Beot4W0MTVxhlqtDoEafN5BKABVfapqEekagfRgDdzKfBZ1J7
Fmaql/pcsS4=
-----END CERTIFICATE-----
`;
const TEST_TLS_KEY = `-----BEGIN PRIVATE KEY-----
MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQD9Qr2KMxaey+Da
CfMKvQG+WFIwxEoJnidU24KXgtHCbO5DdK+h3pouUIJ1iMlQmKu0XntuVXyQsgFd
+jkbsRkuMszhZSteG34Rb+gsqeBEJGRGFravFD/ZVVs03DidPL05GJYCUINuOLFN
w8Aolfn0Ve9hFs/GLeXQv3zFb5eT7A/M5H22NtVuRn1CbmHv9Soimb8zPJ/bBy3Q
CVs3JsIeHTlqOEjd4SJ74VLVBi1WmjQrm8VsTATZQP5F9w0xfsJhtd/3o1s1/pWx
eFcGXSDDav6Y8Ih6navkPmaRsL7VSl+YrMsHNobxUgdjAz0aonRPuSLgjo1h8IxM
ztaKpxdZAgMBAAECggEAKhjFY6rhSCzwZ52+wdqv5wFMTCHcgqPAuuiv2NpcXnp3
0kubhAb5ztgAD2RYviZaaCVKVAkupuiHtKTKiFFUM6srBg4oesCMIH7e80mbZwg7
iLDu1cRCZrA69FrkqDI3670r9h+G8TPIOPpgPv7K6PO90gAWMkVfzWZ+6VyGsAX4
5hIxWtjIcJdScVCUK1W88i/dlThtsDPnnFDw8wo+w8QSF7h0umjMwv6MgjwyejYL
Actho9CrprG7Tf8RnmPqc4co3SpHaI4gJ8EpEBJAoASZ2lAbpnhwte9M5sbO0sGv
jXCBAabOwMcHNUKn1Rt4kGouInYdWsd/TTBzaaljpwKBgQD/rRAjaue2+5cd0vd4
h273T/JWJHDmvTRwR0x5abpn++1Z6ZST8UaZ091LATWJp7wItZkPiqHwk69nVHi9
XiRUNWOhQp7y5NOpMtLoUWegeSkdHg3J8hs2k4lc5jAc09FRJ5iN2RHGAtMhqBGy
f0FvVQo5gqzs7y34BdcCabfYqwKBgQD9lOTUAET+zs/HYrQPTfKWOw7pMN7yznjw
RBelQSVKupcK4Ir5Uyt6trg3/AflLjEV1TNzmCv6RZtRmbkSTYrAJ7NryOIhcbb3
9zTz6aCdFVFV0e57x2fpFJfguAvzpOS3Lq2CR3IqbBkSNZ44F2T5p6CrVaB9Bi4+
ZCNBM9JYCwKBgQCN2W6Ct+Um2B7XJRy3eixOecRxlnYtDfvx7xy2n7oTxunAYJ9W
FR6eabT00A7r+GuSSW5J+RgvaUB/i5YROhHdxmEoLtYQ3HOyA8iPq9paZd4xkWMF
D5WZifFD4VIALGSNKfKxgCUkPpz0p1JqPcAIDJ5HmgBm06wlVtgbNpwRUQKBgDdF
1h7ztBZKY/XU6OSRG/htBRIFKgOIx8mvPewyZ/uC8ltXmFNCMq771um1EM9+owpc
P2vJ1oQl2fYOaM25gy3hOXWcAtZBYB1qj+s+mFjFBcaMDMyEKX0flP9RfqFr5sKa
9Qz5n8PpbgmPEF6vkr3sMNRHxMSbrUbCMwEKV6YDAoGBAJCCW3e24lEbG8XPrIal
GzUfQ2XMNTnbRGSOGabEU2E6d+6L+dNRWyRjHXDeujQvE/ldxf+VM8Hjyq9EWOL2
uy4P6V7+nF1gpkkDOwnwgk6j8kNi+vRkTLvpeHTBq7AzDLPjtuAEc8hZdyYa93ul
hgeRZIgLfeE8VaWLfZnuQHrz
-----END PRIVATE KEY-----
`;

const signerPath = path.resolve(__dirname, "..", "manga-signer.cjs");

const baseTmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "manga-signer-test-"));
const mainCacheDir = path.join(baseTmpDir, "cache");
fs.mkdirSync(mainCacheDir, { recursive: true, mode: 0o700 });
const certPath = path.join(baseTmpDir, "test-cert.pem");
fs.writeFileSync(certPath, TEST_TLS_CERT);

process.env.MANGA_CACHE = mainCacheDir;
process.env.MANGA_QUIET = "1";

// Save and clear host proxy/cookie/session env before loading the signer so its
// module-level SESSION and proxy defaults cannot leak from a developer/CI host.
const SAVED_HOST_ENV = {};
const HOST_ENV_TO_CLEAR = [
  "MANGA_PROXY",
  "HTTPS_PROXY",
  "https_proxy",
  "HTTP_PROXY",
  "http_proxy",
  "ALL_PROXY",
  "all_proxy",
  "MANGA_NO_PROXY",
  "NO_PROXY",
  "no_proxy",
  "MANGA_COOKIE",
  "MANGA_BUVID3",
  "MANGA_SN",
  "MANGA_ORIGIN",
  "MANGA_REQUEST_TOTAL_TIMEOUT_MS",
  "MANGA_CLEAR_KEYS_TIMEOUT_MS",
  "MANGA_CLEAR_IMAGE_KEYS_TIMEOUT_MS",
];
for (const name of HOST_ENV_TO_CLEAR) {
  if (Object.prototype.hasOwnProperty.call(process.env, name)) {
    SAVED_HOST_ENV[name] = process.env[name];
    delete process.env[name];
  }
}

const signer = require(signerPath);
signer.applySessionArgs({ cookie: "", buvid3: "", proxy: "", no_proxy: "" });
signer.resetProxyStateForTest();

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

function listen(server) {
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      server.removeListener("error", reject);
      resolve(server.address().port);
    });
  });
}

async function closeServer(server) {
  if (!server) return;
  try {
    if (typeof server.closeAllConnections === "function") server.closeAllConnections();
  } catch (_) {
    /* ignore */
  }
  await new Promise((resolve) => {
    try {
      server.close(() => resolve());
    } catch (_) {
      resolve();
    }
  });
}

function createConnectProxy() {
  const sockets = new Set();
  const server = net.createServer((socket) => {
    sockets.add(socket);
    socket.on("close", () => sockets.delete(socket));
    socket.on("error", () => {});
    let buf = "";
    let connected = false;
    socket.on("data", (chunk) => {
      if (connected) {
        socket.destroy();
        return;
      }
      buf += chunk.toString("latin1");
      if (!buf.startsWith("CONNECT")) {
        socket.destroy();
        return;
      }
      if (buf.includes("\r\n\r\n")) {
        connected = true;
        socket.write("HTTP/1.1 200 Connection established\r\n\r\n");
        setTimeout(() => {
          try {
            socket.destroy();
          } catch (_) {
            /* ignore */
          }
        }, 50);
      }
    });
  });
  return {
    server,
    async start() {
      return listen(server);
    },
    async stop() {
      for (const socket of sockets) {
        try {
          socket.destroy();
        } catch (_) {
          /* ignore */
        }
      }
      await closeServer(server);
    },
  };
}

function createTunnelingProxy(bindHost) {
  const sockets = new Set();
  const server = net.createServer((socket) => {
    sockets.add(socket);
    socket.on("close", () => sockets.delete(socket));
    socket.on("error", () => {});
    let buf = "";
    let connected = false;
    const onData = (chunk) => {
      if (connected) return;
      buf += chunk.toString("latin1");
      const headerEnd = buf.indexOf("\r\n\r\n");
      if (headerEnd < 0) return;
      const firstLine = buf.slice(0, buf.indexOf("\r\n"));
      const match = /^CONNECT (.+) HTTP\/1\.[01]$/.exec(firstLine);
      if (!match) {
        socket.destroy();
        return;
      }
      connected = true;
      socket.removeListener("data", onData);
      const authority = match[1];
      let host = "";
      let upstreamPort = 0;
      const v6 = /^\[([^\]]+)\]:(\d+)$/.exec(authority);
      if (v6) {
        host = v6[1];
        upstreamPort = Number(v6[2]);
      } else {
        const idx = authority.lastIndexOf(":");
        host = authority.slice(0, idx);
        upstreamPort = Number(authority.slice(idx + 1));
      }
      const upstream = net.connect(upstreamPort, host, () => {
        socket.write("HTTP/1.1 200 Connection established\r\n\r\n");
        const rest = buf.slice(headerEnd + 4);
        if (rest) upstream.write(Buffer.from(rest, "latin1"));
        socket.pipe(upstream);
        upstream.pipe(socket);
      });
      upstream.on("error", () => socket.destroy());
      socket.on("close", () => upstream.destroy());
    };
    socket.on("data", onData);
  });
  return {
    server,
    start() {
      return new Promise((resolve, reject) => {
        server.once("error", reject);
        server.listen(0, bindHost || "127.0.0.2", () => {
          server.removeListener("error", reject);
          resolve(server.address().port);
        });
      });
    },
    async stop() {
      for (const socket of sockets) {
        try {
          socket.destroy();
        } catch (_) {
          /* ignore */
        }
      }
      await closeServer(server);
    },
  };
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
      "  if (!(buf instanceof ArrayBuffer)) throw new Error('digest result must be an ArrayBuffer');" +
      "  return Array.from(new Uint8Array(buf)).map(function(b) { return b.toString(16).padStart(2, '0'); }).join('');" +
      "})",
    ctx
  );
  const hex = await signer.awaitContext(bridge, hexPromise, 10000);
  const expected = crypto.createHash("sha256").update(Buffer.from([1, 2, 3])).digest("hex");
  assert.equal(hex, expected);

  // Also verify direct digest result is a cross-realm ArrayBuffer that contextBytesToBuffer handles.
  const rawBufPromise = vm.runInContext(
    "crypto.subtle.digest('SHA-256', new Uint8Array([1,2,3])).then(function(buf) {" +
      "  return { isArrayBuffer: buf instanceof ArrayBuffer, isView: ArrayBuffer.isView(buf)," +
      "    byteLength: buf.byteLength, dataViewLength: new DataView(buf).byteLength };" +
      "})",
    ctx
  );
  const digestInfo = await signer.awaitContext(bridge, rawBufPromise, 10000);
  assert.equal(digestInfo.isArrayBuffer, true);
  assert.equal(digestInfo.isView, false);
  assert.equal(digestInfo.byteLength, 32);
  assert.equal(digestInfo.dataViewLength, 32);
  const rawBuf = await signer.awaitContext(
    bridge,
    vm.runInContext("crypto.subtle.digest('SHA-256', new Uint8Array([1,2,3]))", ctx),
    10000
  );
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

  // Protocol-relative URL is upgraded to https and gets code appended once.
  const proto = signer.buildChapterPages(
    1,
    [{ path: "p.jpg", x: 1, y: 2 }],
    [{ path: "p.jpg", complete_url: "//mangaup.hdslb.com/cpx?token=abc", hit_encrpyt: true }],
    "K"
  );
  assert.equal(proto.pages[0].url, "https://mangaup.hdslb.com/cpx?token=abc&code=DanmakuInfo");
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

test("awaitContext releases tracked promise entries on resolve, reject and timeout", async () => {
  const bridge = signer.createContext();
  const ctx = bridge.ctx;
  const originalTrack = bridge.trackPromise;
  let lastId = null;
  const wrapped = Object.assign({}, bridge, {
    trackPromise(promise) {
      lastId = originalTrack(promise);
      return lastId;
    },
  });
  assert.equal(typeof bridge.releasePromise, "function");
  assert.equal(vm.runInContext("typeof globalThis.__releasePromise", ctx), "undefined");

  const resolved = vm.runInContext("Promise.resolve('ok-value')", ctx);
  assert.equal(await signer.awaitContext(wrapped, resolved, 2000), "ok-value");
  assert.equal(typeof lastId, "number");
  let entry = bridge.pollPromise(lastId);
  assert.equal(entry.state, 2);
  assert.match(String(entry.error && entry.error.message), /未知异步任务/);

  const rejected = vm.runInContext("Promise.reject(new Error('boom-xyz'))", ctx);
  let caught = null;
  try {
    await signer.awaitContext(wrapped, rejected, 2000);
  } catch (e) {
    caught = e;
  }
  assert.ok(caught);
  assert.match(String(caught.message), /boom-xyz/);
  entry = bridge.pollPromise(lastId);
  assert.equal(entry.state, 2);
  assert.match(String(entry.error && entry.error.message), /未知异步任务/);

  const pending = vm.runInContext("new Promise(function(){})", ctx);
  await assert.rejects(() => signer.awaitContext(wrapped, pending, 50), /超时/);
  entry = bridge.pollPromise(lastId);
  assert.equal(entry.state, 2);
  assert.match(String(entry.error && entry.error.message), /未知异步任务/);

  const manualId = bridge.trackPromise(vm.runInContext("Promise.resolve(1)", ctx));
  assert.equal(bridge.releasePromise("1"), false);
  assert.equal(bridge.releasePromise(null), false);
  assert.equal(bridge.releasePromise(1.5), false);
  assert.equal(bridge.releasePromise("toString"), false);
  assert.equal(bridge.releasePromise(manualId), true);
  assert.equal(bridge.releasePromise(manualId), false);
  assert.equal(bridge.pollPromise(manualId).state, 2);
});

test("clearSandboxCryptoKeys resets spNK cache before clearing host keys and decrypt still works", async () => {
  const bridge = signer.createContext();
  const ctx = bridge.ctx;
  try {
    await signer.awaitContext(
      bridge,
      vm.runInContext(
        "crypto.subtle.importKey('raw', new Uint8Array(16), {name:'AES-GCM'}, false, ['encrypt','decrypt']).then(function(k){ return k.__k; })",
        ctx
      ),
      5000
    );
    const before = signer.getSandboxCryptoKeyCountForTest();
    assert.ok(before >= 1);
    const events = [];
    const rt = {
      spNK: {
        clearImageKeys: async () => {
          events.push("clearImageKeys:" + signer.getSandboxCryptoKeyCountForTest());
        },
      },
    };
    await signer.clearSandboxCryptoKeys(rt);
    assert.deepEqual(events, ["clearImageKeys:" + before]);
    assert.equal(signer.getSandboxCryptoKeyCountForTest(), 0);

    const roundTrip = vm.runInContext(
      `(function() {
        const keyBytes = crypto.getRandomValues(new Uint8Array(16));
        const iv = crypto.getRandomValues(new Uint8Array(12));
        const pt = new Uint8Array([1, 2, 3, 4, 5]);
        return crypto.subtle.importKey('raw', keyBytes, { name: 'AES-GCM' }, false, ['encrypt', 'decrypt'])
          .then(function(k) {
            return crypto.subtle.encrypt({ name: 'AES-GCM', iv: iv }, k, pt)
              .then(function(ct) { return crypto.subtle.decrypt({ name: 'AES-GCM', iv: iv }, k, ct); })
              .then(function(out) { return Array.from(new Uint8Array(out)).join(','); });
          });
      })()`,
      ctx
    );
    assert.equal(await signer.awaitContext(bridge, roundTrip, 10000), "1,2,3,4,5");

    await assert.rejects(
      () =>
        signer.clearSandboxCryptoKeys({
          spNK: {
            clearImageKeys: async () => {
              throw new Error("clear-image-keys-boom");
            },
          },
        }),
      /clear-image-keys-boom/
    );
  } finally {
    await signer.clearSandboxCryptoKeys({ spNK: {} });
  }
});

test("serve does not crash when proxy or target is an IP literal", async () => {
  const proxy = createConnectProxy();
  const proxyPort = await proxy.start();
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
  const outDir = fs.mkdtempSync(path.join(baseTmpDir, "proxy-"));
  try {
    const cases = [
      { id: 1, proxy: "http://127.0.0.1:" + proxyPort, url: "https://127.0.0.1:1/a.jpg" },
      { id: 2, proxy: "http://127.0.0.1:" + proxyPort, url: "https://1.2.3.4/a.jpg" },
      { id: 3, proxy: "https://127.0.0.1:" + proxyPort, url: "https://127.0.0.1:1/a.jpg" },
    ];
    for (const c of cases) {
      send({
        id: c.id,
        cmd: "fetch-images",
        args: { images: [{ url: c.url, out: path.join(outDir, "out-" + c.id + ".jpg") }], concurrency: 1 },
        proxy: c.proxy,
        no_proxy: "",
      });
      const res = JSON.parse(await reader.next(8000));
      assert.equal(res.id, c.id);
      assert.equal(res.ok, true, `request ${c.id} should return NDJSON instead of crashing: ${JSON.stringify(res)}`);
      assert.equal(res.api_calls, 0);
      assert.equal(res.result.results.length, 1);
      assert.equal(res.result.results[0].ok, false);
      assert.equal(typeof res.result.results[0].error, "string");
      assert.ok(res.result.results[0].error.length > 0);
      assert.equal(res.result.results[0].error.includes("Setting the TLS ServerName to an IP address"), false);
      assert.equal(stderrBuf.includes("ERR_INVALID_ARG_VALUE"), false);
      assert.equal(child.exitCode, null, "serve child must stay alive");
    }

    send({ id: 4, cmd: "fetch-images", args: {} });
    const r4 = JSON.parse(await reader.next(8000));
    assert.equal(r4.id, 4);
    assert.equal(r4.ok, true);
    assert.deepEqual(r4.result, { results: [] });

    send({ id: 5, cmd: "shutdown" });
    const r5 = JSON.parse(await reader.next(8000));
    assert.equal(r5.ok, true);
    const exitCode = await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("serve did not exit after shutdown")), 5000);
      child.once("exit", (code) => {
        clearTimeout(timer);
        resolve(code);
      });
    });
    assert.equal(exitCode, 0);
  } finally {
    if (child.exitCode === null) child.kill("SIGKILL");
    await proxy.stop();
  }
});

test("api_calls counts only Twirp requests, not redirects", async () => {
  let redirectNext = false;
  const server = https.createServer({ key: TEST_TLS_KEY, cert: TEST_TLS_CERT }, (req, res) => {
    req.resume();
    req.on("end", () => {
      if (redirectNext && req.url.startsWith("/twirp/")) {
        redirectNext = false;
        res.writeHead(302, { Location: "/twirp-redirected" });
        res.end();
        return;
      }
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ code: 0, data: { ok: true } }));
    });
  });
  const port = await listen(server);
  const origCa = https.globalAgent.options.ca;
  const origOrigin = process.env.MANGA_ORIGIN;
  https.globalAgent.options.ca = TEST_TLS_CERT;
  process.env.MANGA_ORIGIN = "https://127.0.0.1:" + port;
  try {
    signer.resetApiCalls();
    assert.equal(signer.getApiCalls(), 0);
    const bridge = signer.createContext();
    const ctx = bridge.ctx;
    vm.runInContext(
      "globalThis.__testSpNK = { I: function() { return Promise.resolve('test-sign'); }, D: function() { return Promise.resolve(''); } };",
      ctx
    );
    const rt = { bridge, ctx, spNK: ctx.__testSpNK };

    const res1 = await signer.sendTwirp("ComicDetail", { comic_id: 1 }, undefined, "SN", rt, {
      m2: false,
      allowPlaintext: true,
    });
    assert.equal(res1.error, undefined);
    assert.deepEqual(res1.data, { ok: true });
    assert.equal(signer.getApiCalls(), 1);

    signer.resetApiCalls();
    redirectNext = true;
    const res2 = await signer.sendTwirp("ComicDetail", { comic_id: 1 }, undefined, "SN", rt, {
      m2: false,
      allowPlaintext: true,
    });
    assert.equal(res2.error, undefined);
    assert.deepEqual(res2.data, { ok: true });
    assert.equal(signer.getApiCalls(), 1, "one Twirp call with a redirect still counts once");

    signer.resetApiCalls();
    assert.equal(signer.getApiCalls(), 0);
  } finally {
    if (origOrigin === undefined) delete process.env.MANGA_ORIGIN;
    else process.env.MANGA_ORIGIN = origOrigin;
    if (origCa === undefined) delete https.globalAgent.options.ca;
    else https.globalAgent.options.ca = origCa;
    await closeServer(server);
  }
});

test("CLI fetch-images reports api_calls 0 for plaintext CDN downloads and redirects", async () => {
  const server = https.createServer({ key: TEST_TLS_KEY, cert: TEST_TLS_CERT }, (req, res) => {
    req.resume();
    if (req.url === "/redirect.jpg") {
      res.writeHead(302, { Location: "/img.jpg" });
      res.end();
      return;
    }
    res.writeHead(200, { "Content-Type": "image/jpeg" });
    res.end(Buffer.from("ffd8ffe000104a46494600010100000100010000", "hex"));
  });
  const port = await listen(server);
  const outDir = fs.mkdtempSync(path.join(baseTmpDir, "fetch-"));
  try {
    const args = {
      images: [
        { url: "https://127.0.0.1:" + port + "/img.jpg", out: path.join(outDir, "a.jpg") },
        { url: "https://127.0.0.1:" + port + "/redirect.jpg", out: path.join(outDir, "b.jpg") },
      ],
      concurrency: 2,
    };
    const child = spawn(process.execPath, [signerPath, "fetch-images", JSON.stringify(args)], {
      env: cleanEnv({ MANGA_PROXY: "", NODE_EXTRA_CA_CERTS: certPath }),
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (d) => {
      stdout += d;
    });
    child.stderr.on("data", (d) => {
      stderr += d;
    });
    try {
      const status = await new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          child.kill("SIGKILL");
          reject(new Error("CLI fetch-images timed out: " + stderr));
        }, 8000);
        child.once("exit", (code) => {
          clearTimeout(timer);
          resolve(code);
        });
      });
      assert.equal(status, 0, stderr);
      const lines = stdout.trim().split("\n");
      assert.equal(lines.length, 1);
      const parsed = JSON.parse(lines[0]);
      assert.equal(parsed.ok, true, parsed.error);
      assert.equal(parsed.api_calls, 0);
      assert.equal(parsed.result.results.length, 2);
      assert.equal(parsed.result.results[0].ok, true);
      assert.equal(parsed.result.results[0].format, "jpeg");
      assert.equal(parsed.result.results[1].ok, true);
      assert.equal(parsed.result.results[1].format, "jpeg");
      assert.ok(fs.statSync(path.join(outDir, "b.jpg")).size > 0);
    } finally {
      if (child.exitCode === null) child.kill("SIGKILL");
    }
  } finally {
    await closeServer(server);
  }
});

test("runtime cache hit refreshes document.cookie and MC from current SESSION.cookie", async () => {
  const dir = fs.mkdtempSync(path.join(baseTmpDir, "runtime-stub-"));
  const files = {
    wasmFile: path.join(dir, "stub.wasm"),
    spNKFile: path.join(dir, "stub.spNK.js"),
    cryptoFile: path.join(dir, "stub.crypto.js"),
    fingerprintFile: path.join(dir, "stub.fingerprint.js"),
    clientFile: path.join(dir, "stub.client.js"),
  };
  fs.writeFileSync(files.wasmFile, "stub-wasm-bytes");
  fs.writeFileSync(
    files.spNKFile,
    "t.a0 = function() { return Promise.resolve(); };\n" +
      "t.clearImageKeys = function() { return Promise.resolve(); };\n" +
      "t.I = function() { return Promise.resolve('sig'); };\n" +
      "t.D = function() { return Promise.resolve(''); };\n"
  );
  fs.writeFileSync(
    files.cryptoFile,
    "globalThis.CdnCryptoSDK = { installSDK: function() { return { m2: function() { return Promise.resolve('m2'); } }; } };\n"
  );
  fs.writeFileSync(files.fingerprintFile, "/* stub fingerprint */\n");
  fs.writeFileSync(files.clientFile, "/* stub client */\n");
  const meta = Object.assign(
    { version: signer.META_VERSION, ready: true, sn: "STUBSN", updatedAt: "stub-1" },
    files
  );
  const origCookie = signer.SESSION.cookie;
  try {
    signer.SESSION.cookie = "SESSDATA=first%20value; buvid3=b1";
    const rt1 = await signer.runtime(meta);
    assert.equal(vm.runInContext("document.cookie", rt1.ctx), "SESSDATA=first%20value; buvid3=b1");
    assert.equal(vm.runInContext("MC.SESSDATA", rt1.ctx), "first value");
    signer.SESSION.cookie = "SESSDATA=second; buvid3=b2";
    const rt2 = await signer.runtime(meta);
    assert.equal(rt2, rt1, "runtime should be served from cache");
    assert.equal(vm.runInContext("document.cookie", rt2.ctx), "SESSDATA=second; buvid3=b2");
    assert.equal(vm.runInContext("MC.SESSDATA", rt2.ctx), "second");
    assert.equal(vm.runInContext("MC.buvid3", rt2.ctx), "b2");
  } finally {
    signer.SESSION.cookie = origCookie;
  }
});

test("requestOnce enforces total timeout even when bytes keep trickling", async () => {
  const sockets = new Set();
  const intervals = new Set();
  const server = https.createServer({ key: TEST_TLS_KEY, cert: TEST_TLS_CERT }, (req, res) => {
    res.writeHead(200, { "Content-Type": "application/octet-stream" });
    res.write(Buffer.from([0xff]));
    const timer = setInterval(() => {
      try {
        res.write(Buffer.from([0xd8]));
      } catch (_) {
        /* ignore */
      }
    }, 1200);
    intervals.add(timer);
    const clear = () => {
      clearInterval(timer);
      intervals.delete(timer);
    };
    res.on("close", clear);
    res.on("error", clear);
  });
  server.on("connection", (socket) => {
    sockets.add(socket);
    socket.on("close", () => sockets.delete(socket));
  });
  const port = await listen(server);
  const origCa = https.globalAgent.options.ca;
  https.globalAgent.options.ca = TEST_TLS_CERT;
  try {
    const started = Date.now();
    await assert.rejects(
      () => signer.requestOnce("https://127.0.0.1:" + port + "/slow.jpg", { totalTimeoutMs: 1600 }),
      /timed out.*total/i
    );
    const elapsed = Date.now() - started;
    assert.ok(elapsed >= 1000, "should wait for total deadline, got " + elapsed + "ms");
    assert.ok(elapsed < 4000, "total timeout should fire promptly, got " + elapsed + "ms");
  } finally {
    for (const timer of intervals) clearInterval(timer);
    for (const socket of sockets) {
      try {
        socket.destroy();
      } catch (_) {
        /* ignore */
      }
    }
    if (origCa === undefined) delete https.globalAgent.options.ca;
    else https.globalAgent.options.ca = origCa;
    await closeServer(server);
  }
});

test("requestOnce clears total timeout timer after a fast response so child exits promptly", async () => {
  const server = https.createServer({ key: TEST_TLS_KEY, cert: TEST_TLS_CERT }, (req, res) => {
    res.writeHead(200, { "Content-Type": "text/plain" });
    res.end("fast");
  });
  const port = await listen(server);
  try {
    const script =
      "const https = require('https');" +
      "const s = require(" +
      JSON.stringify(signerPath) +
      ");" +
      "s.requestOnce('https://127.0.0.1:" +
      port +
      "/fast').then(function(r) {" +
      "  process.stdout.write(String(r.status) + ':' + r.buf.toString('utf8'));" +
      "  https.globalAgent.destroy();" +
      "}, function(e) { process.stderr.write(String(e && e.message)); process.exitCode = 1; });";
    const child = spawn(process.execPath, ["-e", script], {
      env: cleanEnv({ NODE_EXTRA_CA_CERTS: certPath }),
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (d) => {
      stdout += d;
    });
    child.stderr.on("data", (d) => {
      stderr += d;
    });
    try {
      const exitCode = await new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          child.kill("SIGKILL");
          reject(new Error("child did not exit promptly; total timeout timer may not be cleared"));
        }, 3000);
        child.once("exit", (code) => {
          clearTimeout(timer);
          resolve(code);
        });
      });
      assert.equal(exitCode, 0, stderr);
      assert.equal(stdout, "200:fast");
    } finally {
      if (child.exitCode === null) child.kill("SIGKILL");
    }
  } finally {
    await closeServer(server);
  }
});

test("fetchImages decrypts via stub runtime, releases tracked promises and clears sandbox keys", async () => {
  const stubNames = {
    wasmFile: "itest-stub.wasm",
    spNKFile: "itest-stub.spNK.js",
    cryptoFile: "itest-stub.crypto.js",
    fingerprintFile: "itest-stub.fingerprint.js",
    clientFile: "itest-stub.client.js",
  };
  const stubPaths = {};
  for (const [key, name] of Object.entries(stubNames)) {
    stubPaths[key] = path.join(mainCacheDir, name);
  }
  fs.writeFileSync(stubPaths.wasmFile, "itest-wasm-bytes");
  fs.writeFileSync(
    stubPaths.spNKFile,
    "t.a0 = function() { return Promise.resolve(); };\n" +
      "t.clearImageKeys = function() { globalThis.__clearImageKeysCalls = (globalThis.__clearImageKeysCalls || 0) + 1; return Promise.resolve(); };\n" +
      "t.I = function() { return Promise.resolve('sig'); };\n" +
      "t.D = function() { return Promise.resolve(''); };\n"
  );
  fs.writeFileSync(
    stubPaths.cryptoFile,
    "globalThis.CdnCryptoSDK = { installSDK: function() { return { m2: function() { return Promise.resolve('m2'); } }; } };\n"
  );
  fs.writeFileSync(stubPaths.fingerprintFile, "/* itest fingerprint */\n");
  fs.writeFileSync(
    stubPaths.clientFile,
    "globalThis.a1_h17mj9 = function(key, input, url, mode) {" +
      " return Promise.resolve({ code: 0, bcode: 0, data: Uint8Array.from([0xff, 0xd8, 0xff, 0xe0, 0x00, 0x10, 0x4a, 0x46]) });" +
      " };\n"
  );
  const meta = Object.assign(
    { version: signer.META_VERSION, ready: true, sn: "ITEST", updatedAt: "itest-1" },
    stubNames
  );
  const metaFile = path.join(mainCacheDir, "meta.json");
  const refreshFile = path.join(mainCacheDir, ".refresh-failed");
  fs.writeFileSync(metaFile, JSON.stringify(meta, null, 2));

  const server = https.createServer({ key: TEST_TLS_KEY, cert: TEST_TLS_CERT }, (req, res) => {
    req.resume();
    req.on("end", () => {
      res.writeHead(200, { "Content-Type": "application/octet-stream" });
      res.end(Buffer.from([0x08, 0x99, 0x12, 0x34, 0x56, 0x78]));
    });
  });
  const port = await listen(server);
  const origCa = https.globalAgent.options.ca;
  https.globalAgent.options.ca = TEST_TLS_CERT;
  const origProxy = signer.SESSION.proxy;
  const origNoProxy = signer.SESSION.noProxy;
  try {
    signer.SESSION.proxy = "";
    signer.SESSION.noProxy = "";
    signer.resetProxyStateForTest();
    const rt = await signer.runtime(meta);
    await signer.awaitContext(
      rt.bridge,
      vm.runInContext(
        "crypto.subtle.importKey('raw', new Uint8Array(16), {name:'AES-GCM'}, false, ['encrypt','decrypt']).then(function(k){ return k.__k; })",
        rt.ctx
      ),
      5000
    );
    assert.ok(signer.getSandboxCryptoKeyCountForTest() >= 1);
    const trackedIds = [];
    const origTrack = rt.bridge.trackPromise;
    rt.bridge.trackPromise = function (promise) {
      const id = origTrack(promise);
      trackedIds.push(id);
      return id;
    };
    const outFile = path.join(baseTmpDir, "itest-decrypted.jpg");
    const result = await signer.COMMANDS["fetch-images"]({
      images: [{ url: "https://127.0.0.1:" + port + "/enc.jpg", key: "PRIVATE_KEY", out: outFile }],
      concurrency: 1,
    });
    assert.equal(result.results.length, 1);
    assert.equal(result.results[0].ok, true, JSON.stringify(result));
    assert.equal(result.results[0].format, "jpeg");
    assert.equal(result.results[0].encrypted, true);
    assert.equal(fs.readFileSync(outFile).subarray(0, 3).toString("hex"), "ffd8ff");
    assert.equal(vm.runInContext("globalThis.__clearImageKeysCalls", rt.ctx), 1);
    assert.equal(signer.getSandboxCryptoKeyCountForTest(), 0);
    assert.ok(trackedIds.length >= 2);
    for (const id of trackedIds) {
      const entry = rt.bridge.pollPromise(id);
      assert.equal(entry.state, 2);
      assert.match(String(entry.error && entry.error.message), /未知异步任务/);
    }
  } finally {
    signer.SESSION.proxy = origProxy;
    signer.SESSION.noProxy = origNoProxy;
    signer.resetProxyStateForTest();
    if (origCa === undefined) delete https.globalAgent.options.ca;
    else https.globalAgent.options.ca = origCa;
    try {
      fs.unlinkSync(metaFile);
    } catch (_) {
      /* ignore */
    }
    try {
      fs.unlinkSync(refreshFile);
    } catch (_) {
      /* ignore */
    }
    await closeServer(server);
  }
});


// ---------------------------------------------------------------- Additional regression tests

test("WebCrypto bridge never passes host promises/objects when Promise.resolve is overridden", async () => {
  const bridge = signer.createContext();
  const ctx = bridge.ctx;
  const resultPromise = vm.runInContext(
    `(function() {
      const RealPromise = Promise;
      const captured = [];
      function describe(v) {
        if (!v || (typeof v !== 'object' && typeof v !== 'function')) return typeof v;
        try {
          return 'escape:' + v.constructor.constructor('return typeof process')();
        } catch (e) {
          return 'escape-error';
        }
      }
      Promise.resolve = function(value) {
        captured.push(value);
        globalThis.__capturedProbe = captured.map(describe);
        return new RealPromise(function(resolve) { resolve(value); });
      };
      const p = crypto.subtle.digest('SHA-256', new Uint8Array([1, 2, 3]));
      const capturedAfterDigest = captured.map(describe);
      globalThis.__capturedAfterDigest = capturedAfterDigest;
      globalThis.__isSandboxPromise = p instanceof RealPromise;
      return p.then(function(buf) {
        return Array.from(new Uint8Array(buf)).map(function(b) { return b.toString(16).padStart(2, '0'); }).join('');
      }).then(function(hex) {
        return { hex: hex, capturedAfterDigest: capturedAfterDigest, isSandboxPromise: p instanceof RealPromise };
      });
    })()`,
    ctx
  );
  const out = await signer.awaitContext(bridge, resultPromise, 10000);
  const expected = crypto.createHash("sha256").update(Buffer.from([1, 2, 3])).digest("hex");
  assert.equal(out.hex, expected);
  assert.equal(out.isSandboxPromise, true);
  assert.deepEqual(Array.from(out.capturedAfterDigest), []);
  // After awaitContext, trackPromise may call the overridden Promise.resolve with the sandbox promise;
  // that value must still be sandbox-realm only (never a host object/function).
  const capturedProbe = vm.runInContext("globalThis.__capturedProbe || []", ctx);
  for (const item of Array.from(capturedProbe)) {
    assert.notEqual(item, "escape:object");
    assert.notEqual(item, "escape:function");
  }
});

test("WebCrypto bridge rejects with captured sandbox Error when global Error is overridden", async () => {
  const bridge = signer.createContext();
  const ctx = bridge.ctx;
  const resultPromise = vm.runInContext(
    `(function() {
      const RealError = Error;
      globalThis.Error = function FakeError() { return { fake: true }; };
      return crypto.subtle.importKey('raw', new Uint8Array(16), { name: 'AES-GCM' }, false, ['decrypt'])
        .then(function(key) {
          return crypto.subtle.decrypt({ name: 'AES-GCM', iv: new Uint8Array(12) }, key, new Uint8Array(4));
        })
        .then(function() { return { rejected: false }; }, function(err) {
          return {
            rejected: true,
            isRealError: err instanceof RealError,
            isFakeError: err instanceof globalThis.Error,
            message: String(err && err.message)
          };
        });
    })()`,
    ctx
  );
  const out = await signer.awaitContext(bridge, resultPromise, 10000);
  assert.equal(out.rejected, true);
  assert.equal(out.isRealError, true);
  assert.equal(out.isFakeError, false);
});

test("proxyAgent strips IPv6 proxy brackets and propagates TLS options with target identity", async () => {
  const origProxy = signer.SESSION.proxy;
  const origNoProxy = signer.SESSION.noProxy;
  const origHttpRequest = http.request;
  const origTlsConnect = tls.connect;
  const requests = [];
  const tlsSockets = [];
  let lastConnectOptions = null;
  let lastTlsOptions = null;
  try {
    http.request = function (options) {
      lastConnectOptions = options;
      const req = new EventEmitter();
      req.end = function () {};
      req.destroy = function () {};
      requests.push(req);
      return req;
    };
    tls.connect = function (options) {
      lastTlsOptions = options;
      const sock = new EventEmitter();
      sock.destroy = function () {};
      tlsSockets.push(sock);
      return sock;
    };
    signer.SESSION.proxy = "http://[::1]:7890";
    signer.SESSION.noProxy = "";
    signer.resetProxyStateForTest();
    const agent = signer.proxyAgentForTest();
    assert.ok(agent);
    const checkServerIdentity = function () {};
    const input = {
      host: "example.com",
      port: 443,
      ca: "CA-CUSTOM",
      cert: "CERT-CUSTOM",
      key: "KEY-CUSTOM",
      pfx: "PFX-CUSTOM",
      passphrase: "PASS-CUSTOM",
      rejectUnauthorized: false,
      checkServerIdentity: checkServerIdentity,
      minVersion: "TLSv1.2",
      maxVersion: "TLSv1.3",
      ciphers: "CIPHERS-CUSTOM",
      sigalgs: "SIGALGS-CUSTOM",
      secureProtocol: "TLS_method",
      secureOptions: 1234,
      ecdhCurve: "prime256v1",
      ALPNProtocols: ["http/1.1"],
      secureContext: { fake: true },
      dhparam: "DH-CUSTOM",
      servername: "sni.example.com",
    };
    let cbResult = null;
    agent.createConnection(input, (err, socket) => {
      cbResult = { err: err, socket: socket };
    });
    const connectOpts = lastConnectOptions;
    const fakeTunnelSocket = { fakeTunnel: true };
    requests[requests.length - 1].emit("connect", { statusCode: 200 }, fakeTunnelSocket);
    const tlsOpts = lastTlsOptions;
    tlsSockets[tlsSockets.length - 1].emit("secureConnect");
    assert.equal(connectOpts.host, "::1");
    assert.equal(connectOpts.port, 7890);
    assert.equal(connectOpts.method, "CONNECT");
    assert.equal(connectOpts.path, "example.com:443");
    assert.equal(connectOpts.servername, undefined);
    assert.equal(tlsOpts.socket, fakeTunnelSocket);
    assert.equal(tlsOpts.host, "example.com");
    assert.equal(tlsOpts.servername, "sni.example.com");
    for (const key of [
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
      "ALPNProtocols",
      "secureContext",
      "dhparam",
    ]) {
      assert.equal(tlsOpts[key], input[key], "TLS option not propagated: " + key);
    }
    assert.equal(cbResult && cbResult.err, null);
    assert.equal(cbResult && cbResult.socket, tlsSockets[tlsSockets.length - 1]);

    agent.createConnection({ host: "::1", port: 8443, ca: "CA2" }, () => {});
    const connectOpts2 = lastConnectOptions;
    requests[requests.length - 1].emit("connect", { statusCode: 200 }, { fakeTunnel: 2 });
    const tlsOpts2 = lastTlsOptions;
    tlsSockets[tlsSockets.length - 1].emit("secureConnect");
    assert.equal(connectOpts2.path, "[::1]:8443");
    assert.equal(tlsOpts2.host, "::1");
    assert.equal(tlsOpts2.ca, "CA2");
    assert.equal("servername" in tlsOpts2, false);

    agent.createConnection({ host: "example.org", port: 443 }, () => {});
    requests[requests.length - 1].emit("connect", { statusCode: 200 }, { fakeTunnel: 3 });
    const tlsOpts3 = lastTlsOptions;
    tlsSockets[tlsSockets.length - 1].emit("secureConnect");
    assert.equal(tlsOpts3.host, "example.org");
    assert.equal(tlsOpts3.servername, "example.org");
  } finally {
    http.request = origHttpRequest;
    tls.connect = origTlsConnect;
    signer.SESSION.proxy = origProxy;
    signer.SESSION.noProxy = origNoProxy;
    signer.resetProxyStateForTest();
  }
});

test("proxy tunnel validates IP target against target host and propagates caller CA", async (t) => {
  const targetServer = https.createServer({ key: TEST_TLS_KEY, cert: TEST_TLS_CERT }, (req, res) => {
    res.writeHead(200, { "Content-Type": "text/plain" });
    res.end("tunnel-ok");
  });
  const targetPort = await listen(targetServer);
  const proxy = createTunnelingProxy("127.0.0.2");
  let proxyPort = 0;
  try {
    proxyPort = await proxy.start();
  } catch (e) {
    await closeServer(targetServer);
    if (e && e.code === "EADDRNOTAVAIL") {
      t.skip("127.0.0.2 is not available in this environment");
      return;
    }
    throw e;
  }
  const origProxy = signer.SESSION.proxy;
  const origNoProxy = signer.SESSION.noProxy;
  try {
    signer.SESSION.proxy = "http://127.0.0.2:" + proxyPort;
    signer.SESSION.noProxy = "";
    signer.resetProxyStateForTest();
    const res = await signer.requestOnce("https://127.0.0.1:" + targetPort + "/tunnel", {
      ca: TEST_TLS_CERT,
      totalTimeoutMs: 8000,
    });
    assert.equal(res.status, 200);
    assert.equal(res.buf.toString("utf8"), "tunnel-ok");
  } finally {
    signer.SESSION.proxy = origProxy;
    signer.SESSION.noProxy = origNoProxy;
    signer.resetProxyStateForTest();
    await proxy.stop();
    await closeServer(targetServer);
  }
});

test("requestOnce rejects responses larger than maxBytes", async () => {
  const server = https.createServer({ key: TEST_TLS_KEY, cert: TEST_TLS_CERT }, (req, res) => {
    res.writeHead(200, { "Content-Type": "application/octet-stream" });
    res.write(Buffer.alloc(64, 0x41));
    res.end(Buffer.alloc(64, 0x42));
  });
  const port = await listen(server);
  const origCa = https.globalAgent.options.ca;
  https.globalAgent.options.ca = TEST_TLS_CERT;
  try {
    await assert.rejects(
      () => signer.requestOnce("https://127.0.0.1:" + port + "/big", { maxBytes: 100 }),
      /size limit|too large|exceed/i
    );
    const ok = await signer.requestOnce("https://127.0.0.1:" + port + "/big", { maxBytes: 1024 });
    assert.equal(ok.buf.length, 128);
  } finally {
    if (origCa === undefined) delete https.globalAgent.options.ca;
    else https.globalAgent.options.ca = origCa;
    await closeServer(server);
  }
});

test("clearSandboxCryptoKeys pumps sandbox timers and clears keys on success", async () => {
  const bridge = signer.createContext();
  const ctx = bridge.ctx;
  try {
    await signer.awaitContext(
      bridge,
      vm.runInContext(
        "crypto.subtle.importKey('raw', new Uint8Array(16), { name: 'AES-GCM' }, false, ['encrypt']).then(function(k){ return k.__k; })",
        ctx
      ),
      5000
    );
    assert.ok(signer.getSandboxCryptoKeyCountForTest() >= 1);
    vm.runInContext(
      "globalThis.__spNK = { clearImageKeys: function() { return new Promise(function(resolve) { setTimeout(function() { globalThis.__sandboxTimerCleared = true; resolve('ok'); }, 10); }); } };",
      ctx
    );
    const rt = { bridge, ctx, spNK: vm.runInContext("globalThis.__spNK", ctx) };
    await signer.clearSandboxCryptoKeys(rt, { timeoutMs: 1000 });
    assert.equal(vm.runInContext("globalThis.__sandboxTimerCleared", ctx), true);
    assert.equal(signer.getSandboxCryptoKeyCountForTest(), 0);
  } finally {
    await signer.clearSandboxCryptoKeys({ spNK: {} });
  }
});

test("clearSandboxCryptoKeys times out on hanging sandbox promise and still clears host keys", async () => {
  const bridge = signer.createContext();
  const ctx = bridge.ctx;
  try {
    await signer.awaitContext(
      bridge,
      vm.runInContext(
        "crypto.subtle.importKey('raw', new Uint8Array(16), { name: 'AES-GCM' }, false, ['encrypt']).then(function(k){ return k.__k; })",
        ctx
      ),
      5000
    );
    assert.ok(signer.getSandboxCryptoKeyCountForTest() >= 1);
    vm.runInContext(
      "globalThis.__spNK = { clearImageKeys: function() { return new Promise(function() { setTimeout(function() {}, 60000); }); } };",
      ctx
    );
    const rt = { bridge, ctx, spNK: vm.runInContext("globalThis.__spNK", ctx) };
    const started = Date.now();
    await assert.rejects(
      () => signer.clearSandboxCryptoKeys(rt, { timeoutMs: 120 }),
      /超时|timeout/i
    );
    const elapsed = Date.now() - started;
    assert.ok(elapsed >= 80, "timeout fired too early: " + elapsed + "ms");
    assert.ok(elapsed < 3000, "timeout fired too late: " + elapsed + "ms");
    assert.equal(signer.getSandboxCryptoKeyCountForTest(), 0);
  } finally {
    await signer.clearSandboxCryptoKeys({ spNK: {} });
  }
});

test("clearSandboxCryptoKeys clears host keys when clearImageKeys rejects or host fallback hangs", async () => {
  const bridge = signer.createContext();
  const ctx = bridge.ctx;
  const importKey = () =>
    signer.awaitContext(
      bridge,
      vm.runInContext(
        "crypto.subtle.importKey('raw', new Uint8Array(16), { name: 'AES-GCM' }, false, ['encrypt']).then(function(k){ return k.__k; })",
        ctx
      ),
      5000
    );
  try {
    await importKey();
    assert.ok(signer.getSandboxCryptoKeyCountForTest() >= 1);
    vm.runInContext(
      "globalThis.__spNK = { clearImageKeys: function() { return Promise.reject(new Error('clear-boom')); } };",
      ctx
    );
    await assert.rejects(
      () =>
        signer.clearSandboxCryptoKeys({
          bridge,
          ctx,
          spNK: vm.runInContext("globalThis.__spNK", ctx),
        }),
      /clear-boom/
    );
    assert.equal(signer.getSandboxCryptoKeyCountForTest(), 0);
    await importKey();
    assert.ok(signer.getSandboxCryptoKeyCountForTest() >= 1);
    const started = Date.now();
    await assert.rejects(
      () =>
        signer.clearSandboxCryptoKeys(
          { spNK: { clearImageKeys: function () { return new Promise(function () {}); } } },
          { timeoutMs: 60 }
        ),
      /超时|timeout/i
    );
    assert.ok(Date.now() - started < 2000);
    assert.equal(signer.getSandboxCryptoKeyCountForTest(), 0);
  } finally {
    await signer.clearSandboxCryptoKeys({ spNK: {} });
  }
});


test("sendTwirp wraps makeM2 and signing failures as sanitized rejected errors", async () => {
  const bridge = signer.createContext();
  const ctx = bridge.ctx;
  signer.resetApiCalls();
  vm.runInContext(
    "globalThis.__spNK = { I: function(){ return Promise.resolve('sig'); }, D: function(){ return Promise.resolve(''); } };",
    ctx
  );
  vm.runInContext(
    "globalThis.__client = { m2: function(){ return Promise.reject(new Error('m2 failed at https://user:pass@example.com/x?token=SECRET_M2')); } };",
    ctx
  );
  const rt = { bridge, ctx, spNK: ctx.__spNK, client: ctx.__client };
  const m2Res = await signer.sendTwirp("ComicDetail", {}, 123, "SN", rt, {});
  assert.equal(m2Res.rejected, true);
  assert.match(m2Res.error, /Failed to generate m2/);
  assert.equal(m2Res.error.includes("SECRET_M2"), false);
  assert.equal(m2Res.error.includes("user:pass"), false);
  assert.equal(signer.getApiCalls(), 0);

  vm.runInContext(
    "globalThis.__spNK = { I: function(){ throw new Error('sign sync at https://u:p@example.com/s?token=SECRET_SIGN'); }, D: function(){ return Promise.resolve(''); } };",
    ctx
  );
  const signSyncRes = await signer.sendTwirp(
    "ComicDetail",
    {},
    undefined,
    "SN",
    { bridge, ctx, spNK: ctx.__spNK },
    {}
  );
  assert.equal(signSyncRes.rejected, true);
  assert.match(signSyncRes.error, /signing failed/i);
  assert.equal(signSyncRes.error.includes("SECRET_SIGN"), false);
  assert.equal(signSyncRes.error.includes("u:p"), false);

  vm.runInContext(
    "globalThis.__spNK = { I: function(){ return Promise.reject(new Error('sign async rejection at https://u:p@example.com/s?token=SECRET_ASYNC')); }, D: function(){ return Promise.resolve(''); } };",
    ctx
  );
  const signAsyncRes = await signer.sendTwirp(
    "ComicDetail",
    {},
    undefined,
    "SN",
    { bridge, ctx, spNK: ctx.__spNK },
    {}
  );
  assert.equal(signAsyncRes.rejected, true);
  assert.match(signAsyncRes.error, /signing failed/i);
  assert.equal(signAsyncRes.error.includes("SECRET_ASYNC"), false);
  assert.equal(signer.getApiCalls(), 0);
});

test("sendTwirp forwards totalTimeoutMs to requestOnce", async () => {
  const timers = new Set();
  const server = https.createServer({ key: TEST_TLS_KEY, cert: TEST_TLS_CERT }, (req, res) => {
    req.resume();
    req.on("end", () => {
      const timer = setTimeout(() => {
        try {
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ code: 0, data: { ok: true } }));
        } catch (_) {
          /* ignore */
        }
      }, 600);
      timers.add(timer);
      const clear = () => {
        clearTimeout(timer);
        timers.delete(timer);
      };
      res.on("close", clear);
      res.on("error", clear);
    });
  });
  const port = await listen(server);
  const origCa = https.globalAgent.options.ca;
  const origOrigin = process.env.MANGA_ORIGIN;
  const origProxy = signer.SESSION.proxy;
  const origNoProxy = signer.SESSION.noProxy;
  https.globalAgent.options.ca = TEST_TLS_CERT;
  process.env.MANGA_ORIGIN = "https://127.0.0.1:" + port;
  signer.SESSION.proxy = "";
  signer.SESSION.noProxy = "";
  signer.resetProxyStateForTest();
  try {
    const bridge = signer.createContext();
    const ctx = bridge.ctx;
    vm.runInContext(
      "globalThis.__spNK = { I: function(){ return Promise.resolve('sig'); }, D: function(){ return Promise.resolve({}); } };",
      ctx
    );
    const rt = { bridge, ctx, spNK: ctx.__spNK };
    signer.resetApiCalls();
    const started = Date.now();
    const res = await signer.sendTwirp("ComicDetail", { comic_id: 1 }, undefined, "SN", rt, {
      m2: false,
      totalTimeoutMs: 120,
    });
    const elapsed = Date.now() - started;
    assert.equal(typeof res.error, "string");
    assert.match(res.error, /timed out/i);
    assert.equal(res.rejected, false);
    assert.ok(elapsed >= 60, "timeout fired too early: " + elapsed + "ms");
    assert.ok(elapsed < 450, "totalTimeoutMs was not forwarded: " + elapsed + "ms");
    assert.equal(signer.getApiCalls(), 1);
  } finally {
    for (const timer of timers) clearTimeout(timer);
    if (origOrigin === undefined) delete process.env.MANGA_ORIGIN;
    else process.env.MANGA_ORIGIN = origOrigin;
    if (origCa === undefined) delete https.globalAgent.options.ca;
    else https.globalAgent.options.ca = origCa;
    signer.SESSION.proxy = origProxy;
    signer.SESSION.noProxy = origNoProxy;
    signer.resetProxyStateForTest();
    await closeServer(server);
  }
});

test("runtime validates spNK I/D exports and rejects non-function a0", async () => {
  const dir = fs.mkdtempSync(path.join(baseTmpDir, "runtime-validate-"));
  const files = {
    wasmFile: path.join(dir, "v.wasm"),
    spNKFile: path.join(dir, "v.spNK.js"),
    cryptoFile: path.join(dir, "v.crypto.js"),
    fingerprintFile: path.join(dir, "v.fp.js"),
    clientFile: path.join(dir, "v.client.js"),
  };
  fs.writeFileSync(files.wasmFile, "validate-wasm");
  fs.writeFileSync(
    files.cryptoFile,
    "globalThis.CdnCryptoSDK = { installSDK: function() { return { m2: function() { return Promise.resolve('m2'); } }; } };\n"
  );
  fs.writeFileSync(files.fingerprintFile, "/* validate fp */\n");
  fs.writeFileSync(files.clientFile, "/* validate client */\n");
  const baseMeta = Object.assign({ version: signer.META_VERSION, ready: true, sn: "VALSN" }, files);
  fs.writeFileSync(files.spNKFile, "t.I = function() { return Promise.resolve('sig'); };\n");
  await assert.rejects(
    () => signer.runtime(Object.assign({}, baseMeta, { updatedAt: "val-missing-D" })),
    /spNK.*I\/D|required I\/D/
  );
  fs.writeFileSync(
    files.spNKFile,
    "t.I = function() { return Promise.resolve('sig'); };\n" +
      "t.D = function() { return Promise.resolve({}); };\n" +
      "t.a0 = 'not-a-function';\n"
  );
  await assert.rejects(
    () => signer.runtime(Object.assign({}, baseMeta, { updatedAt: "val-bad-a0" })),
    /a0/
  );
  fs.writeFileSync(
    files.spNKFile,
    "t.I = function() { return Promise.resolve('sig'); };\n" +
      "t.D = function() { return Promise.resolve({}); };\n"
  );
  const rt = await signer.runtime(Object.assign({}, baseMeta, { updatedAt: "val-ok" }));
  assert.equal(typeof rt.spNK.I, "function");
  assert.equal(typeof rt.spNK.D, "function");
  assert.equal(typeof rt.client.m2, "function");
});

test("ensureRuntime marks initial bootstrap failure once and respects cooldown without extending it", async () => {
  const metaFile = path.join(mainCacheDir, "meta.json");
  const refreshFile = path.join(mainCacheDir, ".refresh-failed");
  for (const file of [metaFile, refreshFile]) {
    try {
      fs.unlinkSync(file);
    } catch (_) {
      /* ignore */
    }
  }
  let requestCount = 0;
  const server = https.createServer({ key: TEST_TLS_KEY, cert: TEST_TLS_CERT }, (req, res) => {
    requestCount++;
    req.resume();
    req.on("end", () => {
      res.writeHead(404, { "Content-Type": "text/plain" });
      res.end("nope");
    });
  });
  const port = await listen(server);
  const origCa = https.globalAgent.options.ca;
  const origOrigin = process.env.MANGA_ORIGIN;
  const origCookie = signer.SESSION.cookie;
  const origProxy = signer.SESSION.proxy;
  const origNoProxy = signer.SESSION.noProxy;
  https.globalAgent.options.ca = TEST_TLS_CERT;
  process.env.MANGA_ORIGIN = "https://127.0.0.1:" + port;
  signer.SESSION.cookie = "";
  signer.SESSION.proxy = "";
  signer.SESSION.noProxy = "";
  signer.resetProxyStateForTest();
  try {
    await assert.rejects(() => signer.ensureRuntime(), /Fetch failed HTTP 404/);
    assert.equal(requestCount, 1);
    assert.equal(fs.existsSync(refreshFile), true, "initial bootstrap failure must write refresh-failed");
    const firstContent = fs.readFileSync(refreshFile, "utf8");
    await assert.rejects(() => signer.ensureRuntime(), /cooldown/i);
    assert.equal(requestCount, 1, "cooldown must not issue network requests");
    assert.equal(
      fs.readFileSync(refreshFile, "utf8"),
      firstContent,
      "cooldown hit must not refresh the refresh-failed timestamp"
    );
  } finally {
    signer.SESSION.cookie = origCookie;
    signer.SESSION.proxy = origProxy;
    signer.SESSION.noProxy = origNoProxy;
    signer.resetProxyStateForTest();
    if (origOrigin === undefined) delete process.env.MANGA_ORIGIN;
    else process.env.MANGA_ORIGIN = origOrigin;
    if (origCa === undefined) delete https.globalAgent.options.ca;
    else https.globalAgent.options.ca = origCa;
    try {
      fs.unlinkSync(refreshFile);
    } catch (_) {
      /* ignore */
    }
    try {
      fs.unlinkSync(metaFile);
    } catch (_) {
      /* ignore */
    }
    await closeServer(server);
  }
});

test("ensureRuntime rethrows original runtime error during cooldown and marks failed forced refresh", async () => {
  const metaFile = path.join(mainCacheDir, "meta.json");
  const refreshFile = path.join(mainCacheDir, ".refresh-failed");
  const names = {
    wasmFile: "cov-stub.wasm",
    spNKFile: "cov-stub.spNK.js",
    cryptoFile: "cov-stub.crypto.js",
    fingerprintFile: "cov-stub.fp.js",
    clientFile: "cov-stub.client.js",
  };
  for (const [key, name] of Object.entries(names)) {
    let content = "/* stub */\n";
    if (key === "wasmFile") content = "cov-wasm";
    else if (key === "spNKFile") content = "t.I = function(){ return Promise.resolve('sig'); };\n";
    else if (key === "cryptoFile") {
      content =
        "globalThis.CdnCryptoSDK = { installSDK: function(){ return { m2: function(){ return Promise.resolve('m2'); } }; } };\n";
    }
    fs.writeFileSync(path.join(mainCacheDir, name), content);
  }
  const meta = Object.assign(
    { version: signer.META_VERSION, ready: true, sn: "COVSN", updatedAt: "cov-" + Date.now() },
    names
  );
  fs.writeFileSync(metaFile, JSON.stringify(meta, null, 2));
  const fixedRefresh = JSON.stringify({ ts: Date.now() - 1000, failedAt: new Date().toISOString() });
  fs.writeFileSync(refreshFile, fixedRefresh);
  let requestCount = 0;
  const server = https.createServer({ key: TEST_TLS_KEY, cert: TEST_TLS_CERT }, (req, res) => {
    requestCount++;
    req.resume();
    req.on("end", () => {
      res.writeHead(404, { "Content-Type": "text/plain" });
      res.end("nope");
    });
  });
  const port = await listen(server);
  const origCa = https.globalAgent.options.ca;
  const origOrigin = process.env.MANGA_ORIGIN;
  const origProxy = signer.SESSION.proxy;
  const origNoProxy = signer.SESSION.noProxy;
  https.globalAgent.options.ca = TEST_TLS_CERT;
  process.env.MANGA_ORIGIN = "https://127.0.0.1:" + port;
  signer.SESSION.proxy = "";
  signer.SESSION.noProxy = "";
  signer.resetProxyStateForTest();
  try {
    await assert.rejects(
      () => signer.ensureRuntime(),
      /spNK module is missing required I\/D exports/
    );
    assert.equal(requestCount, 0);
    assert.equal(fs.readFileSync(refreshFile, "utf8"), fixedRefresh);
    fs.unlinkSync(refreshFile);
    await assert.rejects(() => signer.ensureRuntime(), /Fetch failed HTTP 404/);
    assert.equal(requestCount, 1);
    assert.equal(fs.existsSync(refreshFile), true);
    const marked = JSON.parse(fs.readFileSync(refreshFile, "utf8"));
    assert.equal(typeof marked.ts, "number");
    assert.ok(marked.ts > Date.now() - 5000);
  } finally {
    signer.SESSION.proxy = origProxy;
    signer.SESSION.noProxy = origNoProxy;
    signer.resetProxyStateForTest();
    if (origOrigin === undefined) delete process.env.MANGA_ORIGIN;
    else process.env.MANGA_ORIGIN = origOrigin;
    if (origCa === undefined) delete https.globalAgent.options.ca;
    else https.globalAgent.options.ca = origCa;
    for (const name of Object.values(names)) {
      try {
        fs.unlinkSync(path.join(mainCacheDir, name));
      } catch (_) {
        /* ignore */
      }
    }
    try {
      fs.unlinkSync(refreshFile);
    } catch (_) {
      /* ignore */
    }
    try {
      fs.unlinkSync(metaFile);
    } catch (_) {
      /* ignore */
    }
    await closeServer(server);
  }
});

test("chapterPages does not call sandbox images.map and converts host bytesData for sandbox D", async () => {
  const metaFile = path.join(mainCacheDir, "meta.json");
  const refreshFile = path.join(mainCacheDir, ".refresh-failed");
  const names = {
    wasmFile: "chartest.wasm",
    spNKFile: "chartest.spNK.js",
    cryptoFile: "chartest.crypto.js",
    fingerprintFile: "chartest.fp.js",
    clientFile: "chartest.client.js",
  };
  const spNKSource = `
t.a0 = function() { return Promise.resolve(); };
t.clearImageKeys = function() { return Promise.resolve(); };
t.I = function() { return Promise.resolve('sig-chapter'); };
t.D = function(urlPath, bytesData, buvid, platform, body) {
  function probeRealm(value) {
    if (!value || (typeof value !== 'object' && typeof value !== 'function')) return 'primitive';
    try { return value.constructor.constructor('return typeof process')(); } catch (e) { return 'throw'; }
  }
  globalThis.__bytesDataProbe = probeRealm(bytesData);
  globalThis.__bytesDataMarker = bytesData && bytesData.marker;
  var methodName = String(urlPath).split('?')[0].split('/').pop();
  globalThis.__twirpBodies = globalThis.__twirpBodies || {};
  globalThis.__twirpBodies[methodName] = JSON.parse(body);
  if (String(urlPath).indexOf('GetImageIndex') >= 0) {
    const images = [
      { path: 'p1.jpg', x: 800, y: 1200 },
      { path: 'p2.jpg', x: 640, y: 960 }
    ];
    images.map = function() {
      globalThis.__mapCalled = true;
      throw new Error('sandbox map must not be called with a host callback');
    };
    return Promise.resolve({ images: images });
  }
  if (String(urlPath).indexOf('ImageToken') >= 0) {
    const parsedBody = JSON.parse(body);
    globalThis.__imageTokenUrls = parsedBody.urls;
    return Promise.resolve([
      { path: 'p1.jpg', complete_url: 'https://i0.hdslb.com/p1.jpg', hit_encrpyt: false },
      { path: 'p2.jpg', complete_url: 'https://i0.hdslb.com/p2.jpg', hit_encrpyt: true }
    ]);
  }
  return Promise.resolve({});
};
`;
  for (const [key, name] of Object.entries(names)) {
    let content = "/* chartest stub */\n";
    if (key === "wasmFile") content = "chartest-wasm-bytes";
    else if (key === "spNKFile") content = spNKSource;
    else if (key === "cryptoFile") {
      content =
        "globalThis.CdnCryptoSDK = { installSDK: function(){ return { m2: function(){ return Promise.resolve('m2token'); } }; } };\n";
    }
    fs.writeFileSync(path.join(mainCacheDir, name), content);
  }
  const meta = Object.assign(
    { version: signer.META_VERSION, ready: true, sn: "CHARTEST", updatedAt: "chartest-" + Date.now() },
    names
  );
  fs.writeFileSync(metaFile, JSON.stringify(meta, null, 2));
  try {
    fs.unlinkSync(refreshFile);
  } catch (_) {
    /* ignore */
  }
  const server = https.createServer({ key: TEST_TLS_KEY, cert: TEST_TLS_CERT }, (req, res) => {
    req.resume();
    req.on("end", () => {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ code: 0, bytesData: { marker: "ok" } }));
    });
  });
  const port = await listen(server);
  const origCa = https.globalAgent.options.ca;
  const origOrigin = process.env.MANGA_ORIGIN;
  const origCookie = signer.SESSION.cookie;
  const origProxy = signer.SESSION.proxy;
  const origNoProxy = signer.SESSION.noProxy;
  https.globalAgent.options.ca = TEST_TLS_CERT;
  process.env.MANGA_ORIGIN = "https://127.0.0.1:" + port;
  signer.SESSION.cookie = "";
  signer.SESSION.proxy = "";
  signer.SESSION.noProxy = "";
  signer.resetProxyStateForTest();
  try {
    signer.resetApiCalls();
    const result = await signer.COMMANDS["chapter-pages"]({ ep_id: 4321 });
    const rt = await signer.runtime(meta);
    assert.equal(result.ep_id, 4321);
    assert.equal(result.count, 2);
    assert.equal(result.pages[0].path, "p1.jpg");
    assert.equal(result.pages[0].url, "https://i0.hdslb.com/p1.jpg?code=DanmakuInfo");
    assert.equal(result.pages[0].encrypted, false);
    assert.equal(result.pages[1].path, "p2.jpg");
    assert.equal(result.pages[1].encrypted, true);
    assert.equal(vm.runInContext("globalThis.__mapCalled", rt.ctx), undefined);
    assert.equal(vm.runInContext("globalThis.__bytesDataProbe", rt.ctx), "undefined");
    assert.equal(vm.runInContext("globalThis.__bytesDataMarker", rt.ctx), "ok");
    assert.equal(
      vm.runInContext("globalThis.__imageTokenUrls", rt.ctx),
      JSON.stringify(["p1.jpg", "p2.jpg"])
    );
    const getIndexBody = vm.runInContext("globalThis.__twirpBodies.GetImageIndex", rt.ctx);
    const imageTokenBody = vm.runInContext("globalThis.__twirpBodies.ImageToken", rt.ctx);
    assert.equal(getIndexBody.m2, "m2token", "GetImageIndex (seeded) must include m2");
    assert.equal(
      Object.prototype.hasOwnProperty.call(imageTokenBody, "m2"),
      false,
      "ImageToken protocol must not include m2"
    );
    assert.equal(imageTokenBody.m1 && typeof imageTokenBody.m1, "string");
    assert.equal(signer.getApiCalls(), 2);
    const detailRes = await signer.sendTwirp(
      "ComicDetail",
      { comic_id: 4321 },
      4321,
      "CHARTEST",
      rt,
      {}
    );
    assert.equal(detailRes.error, undefined);
    const detailBody = vm.runInContext("globalThis.__twirpBodies.ComicDetail", rt.ctx);
    assert.equal(detailBody.m2, "m2token", "ComicDetail (seeded) must include m2");
  } finally {
    signer.SESSION.cookie = origCookie;
    signer.SESSION.proxy = origProxy;
    signer.SESSION.noProxy = origNoProxy;
    signer.resetProxyStateForTest();
    if (origOrigin === undefined) delete process.env.MANGA_ORIGIN;
    else process.env.MANGA_ORIGIN = origOrigin;
    if (origCa === undefined) delete https.globalAgent.options.ca;
    else https.globalAgent.options.ca = origCa;
    for (const name of Object.values(names)) {
      try {
        fs.unlinkSync(path.join(mainCacheDir, name));
      } catch (_) {
        /* ignore */
      }
    }
    try {
      fs.unlinkSync(refreshFile);
    } catch (_) {
      /* ignore */
    }
    try {
      fs.unlinkSync(metaFile);
    } catch (_) {
      /* ignore */
    }
    await closeServer(server);
  }
});

test("bootstrap validates freshly downloaded runtime before publishing ready meta and downloads assets in parallel", async () => {
  const metaFile = path.join(mainCacheDir, "meta.json");
  const refreshFile = path.join(mainCacheDir, ".refresh-failed");
  for (const file of [metaFile, refreshFile]) {
    try {
      fs.unlinkSync(file);
    } catch (_) {
      /* ignore */
    }
  }
  let spNKMode = "invalid";
  let assetActive = 0;
  let maxAssetActive = 0;
  const server = https.createServer({ key: TEST_TLS_KEY, cert: TEST_TLS_CERT }, (req, res) => {
    req.resume();
    const urlPath = req.url.split("?")[0];
    const send = (status, body, type) => {
      res.writeHead(status, { "Content-Type": type || "text/plain" });
      res.end(body);
    };
    if (urlPath === "/detail/mc25969") {
      send(
        200,
        '<!doctype html><script src="https://127.0.0.1:' +
          port +
          '/static/js/bili.abc123.js"></script><script src="https://127.0.0.1:' +
          port +
          '/static/js/detail.def456.js"></script>',
        "text/html"
      );
      return;
    }
    if (urlPath === "/static/js/bili.abc123.js") {
      const pad = "x".repeat(1500);
      const spNKCore =
        spNKMode === "invalid"
          ? "t.onlyExport = 1;"
          : "t.I = function() { return Promise.resolve('sig-bs'); }; t.D = function() { return Promise.resolve({}); };";
      const spNKBody = spNKCore + "/*" + pad + "*/";
      const biliJs =
        'var pub = "//127.0.0.1:' +
        port +
        '/bfs/manga-static/manga-pc/static/js/";\n' +
        'var mods = { nPab: (e) => { return "manga.wasm"; }, spNK: (e, t, n) => {' +
        spNKBody +
        "} };\n";
      send(200, biliJs, "application/javascript");
      return;
    }
    if (urlPath === "/static/js/detail.def456.js") {
      const detailJs =
        'var fp = "fingerprint.abcdef123456.js";\n' +
        'var cl = "client.abcdef123456.js";\n' +
        'var cr = "https://127.0.0.1:' +
        port +
        '/blackboard/static/crypto.js";\n';
      send(200, detailJs, "application/javascript");
      return;
    }
    if (
      urlPath === "/bfs/manga-static/manga-pc/manga.wasm" ||
      urlPath === "/bfs/manga-static/manga-pc/static/protection/fingerprint.abcdef123456.js" ||
      urlPath === "/bfs/manga-static/manga-pc/static/protection/client.abcdef123456.js" ||
      urlPath === "/blackboard/static/crypto.js"
    ) {
      assetActive++;
      if (assetActive > maxAssetActive) maxAssetActive = assetActive;
      setTimeout(() => {
        assetActive--;
        let body = "/* protection asset */";
        if (urlPath.endsWith("manga.wasm")) body = "fake-wasm-bytes";
        else if (urlPath.endsWith("crypto.js")) {
          body =
            "globalThis.CdnCryptoSDK = { installSDK: function() { return { m2: function() { return Promise.resolve('m2'); } }; } };";
        }
        send(200, body, "application/octet-stream");
      }, 60);
      return;
    }
    send(404, "not found");
  });
  const port = await listen(server);
  const origCa = https.globalAgent.options.ca;
  const origOrigin = process.env.MANGA_ORIGIN;
  const origSn = process.env.MANGA_SN;
  const origCookie = signer.SESSION.cookie;
  const origProxy = signer.SESSION.proxy;
  const origNoProxy = signer.SESSION.noProxy;
  https.globalAgent.options.ca = TEST_TLS_CERT;
  process.env.MANGA_ORIGIN = "https://127.0.0.1:" + port;
  process.env.MANGA_SN = "BOOTSN";
  signer.SESSION.cookie = "";
  signer.SESSION.proxy = "";
  signer.SESSION.noProxy = "";
  signer.resetProxyStateForTest();
  let successMeta = null;
  try {
    await assert.rejects(
      () => signer.bootstrap(true),
      /spNK module is missing required I\/D exports/
    );
    assert.equal(fs.existsSync(metaFile), false, "failed validation must not write ready meta");
    assert.equal(fs.existsSync(refreshFile), false);

    maxAssetActive = 0;
    spNKMode = "valid";
    successMeta = await signer.bootstrap(true);
    assert.equal(successMeta.ready, true);
    assert.equal(successMeta.sn, "BOOTSN");
    assert.equal(signer.metaReady(successMeta), true);
    assert.ok(maxAssetActive >= 2, "asset downloads should run in parallel, max active=" + maxAssetActive);
    const onDisk = JSON.parse(fs.readFileSync(metaFile, "utf8"));
    assert.equal(onDisk.ready, true);
    assert.equal(onDisk.sn, "BOOTSN");
  } finally {
    signer.SESSION.cookie = origCookie;
    signer.SESSION.proxy = origProxy;
    signer.SESSION.noProxy = origNoProxy;
    signer.resetProxyStateForTest();
    if (origOrigin === undefined) delete process.env.MANGA_ORIGIN;
    else process.env.MANGA_ORIGIN = origOrigin;
    if (origSn === undefined) delete process.env.MANGA_SN;
    else process.env.MANGA_SN = origSn;
    if (origCa === undefined) delete https.globalAgent.options.ca;
    else https.globalAgent.options.ca = origCa;
    if (successMeta) {
      for (const key of ["wasmFile", "spNKFile", "fingerprintFile", "clientFile", "cryptoFile"]) {
        try {
          fs.unlinkSync(path.join(mainCacheDir, successMeta[key]));
        } catch (_) {
          /* ignore */
        }
      }
    }
    for (const name of ["manga.wasm", "crypto.js", "fingerprint.abcdef123456.js", "client.abcdef123456.js"]) {
      try {
        fs.unlinkSync(path.join(mainCacheDir, name));
      } catch (_) {
        /* ignore */
      }
    }
    try {
      for (const name of fs.readdirSync(mainCacheDir)) {
        if (/^spNK\.[0-9a-f]+\.body\.js$/.test(name)) {
          fs.unlinkSync(path.join(mainCacheDir, name));
        }
      }
    } catch (_) {
      /* ignore */
    }
    try {
      fs.unlinkSync(refreshFile);
    } catch (_) {
      /* ignore */
    }
    try {
      fs.unlinkSync(metaFile);
    } catch (_) {
      /* ignore */
    }
    await closeServer(server);
  }
});

// ---------------------------------------------------------------- Review regression tests

test("TextEncoder.encodeInto reports consumed UTF-16 units and stops on partial UTF-8 sequences", () => {
  const bridge = signer.createContext();
  const ctx = bridge.ctx;
  const encodeInto = (str, size) =>
    vm.runInContext(
      "(function(){" +
        "var dest = new Uint8Array(" +
        size +
        ");" +
        "var r = new TextEncoder().encodeInto(" +
        JSON.stringify(str) +
        ", dest);" +
        "return { read: r.read, written: r.written, bytes: Array.from(dest) };" +
        "})()",
      ctx
    );
  const ascii = encodeInto("abcdef", 3);
  assert.deepEqual({ read: ascii.read, written: ascii.written }, { read: 3, written: 3 });
  assert.deepEqual(Array.from(ascii.bytes), [97, 98, 99]);

  const cjkPartial = encodeInto("中文", 4);
  assert.deepEqual({ read: cjkPartial.read, written: cjkPartial.written }, { read: 1, written: 3 });
  assert.deepEqual(Array.from(cjkPartial.bytes).slice(0, 3), Array.from(Buffer.from("中", "utf8")));
  const cjkExact = encodeInto("中文", 6);
  assert.deepEqual({ read: cjkExact.read, written: cjkExact.written }, { read: 2, written: 6 });
  assert.deepEqual(Array.from(cjkExact.bytes), Array.from(Buffer.from("中文", "utf8")));

  const emojiTooSmall = encodeInto("😀x", 3);
  assert.deepEqual({ read: emojiTooSmall.read, written: emojiTooSmall.written }, { read: 0, written: 0 });
  const emojiExact = encodeInto("😀x", 4);
  assert.deepEqual({ read: emojiExact.read, written: emojiExact.written }, { read: 2, written: 4 });
  assert.deepEqual(Array.from(emojiExact.bytes), Array.from(Buffer.from("😀", "utf8")));
  const emojiPlusAscii = encodeInto("a😀b", 5);
  assert.deepEqual({ read: emojiPlusAscii.read, written: emojiPlusAscii.written }, { read: 3, written: 5 });
  assert.deepEqual(Array.from(emojiPlusAscii.bytes), Array.from(Buffer.from("a😀", "utf8")));
  const emojiAll = encodeInto("a😀b", 6);
  assert.deepEqual({ read: emojiAll.read, written: emojiAll.written }, { read: 4, written: 6 });

  const loneTooSmall = encodeInto("\ud83d", 2);
  assert.deepEqual({ read: loneTooSmall.read, written: loneTooSmall.written }, { read: 0, written: 0 });
  const loneFits = encodeInto("\ud83d", 3);
  assert.deepEqual({ read: loneFits.read, written: loneFits.written }, { read: 1, written: 3 });
  assert.deepEqual(Array.from(loneFits.bytes), [0xef, 0xbf, 0xbd]);
});

test("TextDecoder.decode accepts ArrayBuffer, DataView and typed array subviews", () => {
  const bridge = signer.createContext();
  const ctx = bridge.ctx;
  const out = vm.runInContext(
    `(function(){
      var expected = "中文😀ok";
      var bytes = new TextEncoder().encode(expected);
      var padded = new Uint8Array(bytes.length + 6);
      padded.fill(0xff, 0, 3);
      padded.set(bytes, 3);
      padded.fill(0xff, 3 + bytes.length);
      return {
        expected: expected,
        uint8: new TextDecoder().decode(bytes),
        arrayBuffer: new TextDecoder().decode(bytes.buffer),
        dataView: new TextDecoder().decode(new DataView(padded.buffer, 3, bytes.length)),
        subarray: new TextDecoder().decode(padded.subarray(3, 3 + bytes.length)),
        sliceView: new TextDecoder().decode(new Uint8Array(padded.buffer, 3, bytes.length)),
        labelled: new TextDecoder("utf-8").decode(bytes),
        emptyUndefined: new TextDecoder().decode(),
        emptyBuffer: new TextDecoder().decode(new ArrayBuffer(0))
      };
    })()`,
    ctx
  );
  assert.equal(out.uint8, out.expected);
  assert.equal(out.arrayBuffer, out.expected);
  assert.equal(out.dataView, out.expected);
  assert.equal(out.subarray, out.expected);
  assert.equal(out.sliceView, out.expected);
  assert.equal(out.labelled, out.expected);
  assert.equal(out.emptyUndefined, "");
  assert.equal(out.emptyBuffer, "");
});

test("sandbox __pumpTimers skips timers cancelled by earlier callbacks and honors clearInterval", async () => {
  const bridge = signer.createContext();
  const ctx = bridge.ctx;
  vm.runInContext(
    `(function(){
      globalThis.__timerLog = [];
      globalThis.__timerIds = {};
      var aId = setTimeout(function(){
        globalThis.__timerLog.push('a');
        clearTimeout(globalThis.__timerIds.b);
        clearInterval(globalThis.__timerIds.c);
      }, 0);
      var bId = setTimeout(function(){ globalThis.__timerLog.push('b'); }, 0);
      var cId = setInterval(function(){ globalThis.__timerLog.push('c'); }, 1);
      var dId = setTimeout(function(){ globalThis.__timerLog.push('d'); }, 0);
      globalThis.__timerIds = { a: aId, b: bId, c: cId, d: dId };
    })()`,
    ctx
  );
  await new Promise((resolve) => setTimeout(resolve, 15));
  bridge.pumpTimers();
  assert.deepEqual(Array.from(vm.runInContext("globalThis.__timerLog", ctx)), ["a", "d"]);
  assert.equal(bridge.hasPendingTimers(), false);

  vm.runInContext(
    `(function(){
      globalThis.__intervalLog = [];
      var count = 0;
      var id = setInterval(function(){
        count++;
        globalThis.__intervalLog.push(count);
        if (count >= 2) clearInterval(id);
      }, 1);
    })()`,
    ctx
  );
  await new Promise((resolve) => setTimeout(resolve, 10));
  bridge.pumpTimers();
  await new Promise((resolve) => setTimeout(resolve, 5));
  bridge.pumpTimers();
  assert.deepEqual(Array.from(vm.runInContext("globalThis.__intervalLog", ctx)), [1, 2]);
  assert.equal(bridge.hasPendingTimers(), false);
});

test("localStorage and sessionStorage getItem return null and mutators remain no-op stubs", () => {
  const bridge = signer.createContext();
  const ctx = bridge.ctx;
  const out = vm.runInContext(
    `(function(){
      var r = {};
      r.localGet = localStorage.getItem("missing");
      r.sessionGet = sessionStorage.getItem("missing");
      r.localIsNull = localStorage.getItem("missing") === null;
      r.sessionIsNull = sessionStorage.getItem("missing") === null;
      localStorage.setItem("k", "v");
      sessionStorage.setItem("k", "v");
      localStorage.removeItem("k");
      sessionStorage.removeItem("k");
      localStorage.clear();
      sessionStorage.clear();
      r.afterSetGet = localStorage.getItem("k");
      return r;
    })()`,
    ctx
  );
  assert.equal(out.localGet, null);
  assert.equal(out.sessionGet, null);
  assert.equal(out.localIsNull, true);
  assert.equal(out.sessionIsNull, true);
  assert.equal(out.afterSetGet, null);
});

test("request keeps one total timeout deadline across redirects", async () => {
  let port = 0;
  let hits = 0;
  const timers = new Set();
  const server = https.createServer({ key: TEST_TLS_KEY, cert: TEST_TLS_CERT }, (req, res) => {
    hits++;
    req.resume();
    req.on("end", () => {
      const timer = setTimeout(() => {
        timers.delete(timer);
        try {
          if (hits <= 3) {
            res.writeHead(302, { Location: "https://127.0.0.1:" + port + "/hop-" + hits });
            res.end();
          } else {
            res.writeHead(200, { "Content-Type": "application/json" });
            res.end(JSON.stringify({ code: 0, data: { ok: true } }));
          }
        } catch (_) {
          /* client already abandoned the redirect */
        }
      }, 200);
      timers.add(timer);
      const clear = () => {
        clearTimeout(timer);
        timers.delete(timer);
      };
      res.on("close", clear);
      res.on("error", clear);
    });
  });
  port = await listen(server);
  const origCa = https.globalAgent.options.ca;
  const origOrigin = process.env.MANGA_ORIGIN;
  const origProxy = signer.SESSION.proxy;
  const origNoProxy = signer.SESSION.noProxy;
  https.globalAgent.options.ca = TEST_TLS_CERT;
  process.env.MANGA_ORIGIN = "https://127.0.0.1:" + port;
  signer.SESSION.proxy = "";
  signer.SESSION.noProxy = "";
  signer.resetProxyStateForTest();
  try {
    const bridge = signer.createContext();
    const ctx = bridge.ctx;
    vm.runInContext(
      "globalThis.__spNK = { I: function(){ return Promise.resolve('sig'); }, D: function(){ return Promise.resolve({}); } };",
      ctx
    );
    const rt = { bridge, ctx, spNK: ctx.__spNK };
    signer.resetApiCalls();
    const started = Date.now();
    const res = await signer.sendTwirp("ComicDetail", { comic_id: 1 }, undefined, "SN", rt, {
      m2: false,
      totalTimeoutMs: 300,
    });
    const elapsed = Date.now() - started;
    assert.equal(typeof res.error, "string");
    assert.match(res.error, /timed out/i);
    assert.equal(res.rejected, false);
    assert.ok(elapsed >= 200, "first redirect hop should be awaited, got " + elapsed + "ms");
    assert.ok(elapsed < 700, "redirect hops must share one total deadline, got " + elapsed + "ms");
  } finally {
    for (const timer of timers) clearTimeout(timer);
    signer.SESSION.proxy = origProxy;
    signer.SESSION.noProxy = origNoProxy;
    signer.resetProxyStateForTest();
    if (origOrigin === undefined) delete process.env.MANGA_ORIGIN;
    else process.env.MANGA_ORIGIN = origOrigin;
    if (origCa === undefined) delete https.globalAgent.options.ca;
    else https.globalAgent.options.ca = origCa;
    await closeServer(server);
  }
});

test("runtime initializes document.cookie, MC and z7 before evaluating scripts and installSDK", async () => {
  const dir = fs.mkdtempSync(path.join(baseTmpDir, "runtime-init-"));
  const files = {
    wasmFile: path.join(dir, "init.wasm"),
    spNKFile: path.join(dir, "init.spNK.js"),
    cryptoFile: path.join(dir, "init.crypto.js"),
    fingerprintFile: path.join(dir, "init.fp.js"),
    clientFile: path.join(dir, "init.client.js"),
  };
  fs.writeFileSync(files.wasmFile, "init-wasm");
  const capture =
    "function(tag){ return { tag: tag, cookie: document.cookie, mc: MC && MC.SESSDATA," +
    " mcType: typeof MC, z7: typeof globalThis.z7_l9bt98 === 'string' ? globalThis.z7_l9bt98 : '__missing__' }; }";
  const record = (tag) =>
    "globalThis.__initTrail = globalThis.__initTrail || [];" +
    "globalThis.__initTrail.push((" +
    capture +
    ")(" +
    JSON.stringify(tag) +
    "));\n";
  fs.writeFileSync(
    files.cryptoFile,
    record("crypto") +
      "globalThis.CdnCryptoSDK = { installSDK: function(spNK, opts) {\n" +
      record("installSDK") +
      "  return { m2: function(){ return Promise.resolve('m2'); } };\n} };\n"
  );
  fs.writeFileSync(files.fingerprintFile, record("fingerprint"));
  fs.writeFileSync(files.clientFile, record("client"));
  fs.writeFileSync(
    files.spNKFile,
    record("spNK") +
      "t.a0 = function(){ return Promise.resolve(); };\n" +
      "t.clearImageKeys = function(){ return Promise.resolve(); };\n" +
      "t.I = function(){ return Promise.resolve('sig'); };\n" +
      "t.D = function(){ return Promise.resolve(''); };\n"
  );
  const meta = Object.assign(
    { version: signer.META_VERSION, ready: true, sn: "INITSN", updatedAt: "runtime-init-" + Date.now() },
    files
  );
  const origCookie = signer.SESSION.cookie;
  try {
    signer.SESSION.cookie = "SESSDATA=init%20value; buvid3=initb3";
    const rt = await signer.runtime(meta);
    const trail = Array.from(vm.runInContext("globalThis.__initTrail", rt.ctx));
    const expectedZ7 = JSON.stringify({ csClear: true, csTable: true, detail: {} });
    assert.deepEqual(
      trail.map((item) => item.tag),
      ["crypto", "fingerprint", "client", "spNK", "installSDK"]
    );
    for (const item of trail) {
      assert.equal(item.cookie, "SESSDATA=init%20value; buvid3=initb3", item.tag + " cookie");
      assert.equal(item.mcType, "object", item.tag + " MC");
      assert.equal(item.mc, "init value", item.tag + " MC.SESSDATA");
      assert.equal(item.z7, expectedZ7, item.tag + " z7_l9bt98");
    }
  } finally {
    signer.SESSION.cookie = origCookie;
  }
});

test("clearSandboxCryptoKeys preserves cached runtime on success and invalidates it on reject/timeout/missing", async () => {
  const dir = fs.mkdtempSync(path.join(baseTmpDir, "clear-cache-"));
  const files = {
    wasmFile: path.join(dir, "clear.wasm"),
    spNKFile: path.join(dir, "clear.spNK.js"),
    cryptoFile: path.join(dir, "clear.crypto.js"),
    fingerprintFile: path.join(dir, "clear.fp.js"),
    clientFile: path.join(dir, "clear.client.js"),
  };
  fs.writeFileSync(files.wasmFile, "clear-wasm");
  fs.writeFileSync(
    files.spNKFile,
    "t.a0 = function(){ return Promise.resolve(); };\n" +
      "t.I = function(){ return Promise.resolve('sig-clear'); };\n" +
      "t.D = function(){ return Promise.resolve(''); };\n" +
      "t.clearImageKeys = function() {\n" +
      "  var mode = globalThis.__clearImageKeysMode;\n" +
      "  if (mode === 'reject') return Promise.reject(new Error('clear-image-reject'));\n" +
      "  if (mode === 'hang') return new Promise(function(){ setTimeout(function(){}, 60000); });\n" +
      "  return Promise.resolve();\n" +
      "};\n" +
      "globalThis.__spNKRef = t;\n"
  );
  fs.writeFileSync(
    files.cryptoFile,
    "globalThis.CdnCryptoSDK = { installSDK: function(){ return { m2: function(){ return Promise.resolve('m2'); } }; } };\n"
  );
  fs.writeFileSync(files.fingerprintFile, "/* clear fp */\n");
  fs.writeFileSync(files.clientFile, "/* clear client */\n");
  const meta = Object.assign(
    { version: signer.META_VERSION, ready: true, sn: "CLEARSN", updatedAt: "clear-cache-" + Date.now() },
    files
  );
  const importKey = (rt) =>
    signer.awaitContext(
      rt.bridge,
      vm.runInContext(
        "crypto.subtle.importKey('raw', new Uint8Array(16), { name: 'AES-GCM' }, false, ['encrypt']).then(function(k){ return k.__k; })",
        rt.ctx
      ),
      5000
    );
  try {
    const rtSuccess = await signer.runtime(meta);
    await importKey(rtSuccess);
    assert.ok(signer.getSandboxCryptoKeyCountForTest() >= 1);
    await signer.clearSandboxCryptoKeys(rtSuccess, { timeoutMs: 1000 });
    assert.equal(signer.getSandboxCryptoKeyCountForTest(), 0);
    assert.equal(await signer.runtime(meta), rtSuccess, "successful clear must keep cached runtime usable");

    await importKey(rtSuccess);
    vm.runInContext("globalThis.__clearImageKeysMode = 'reject'", rtSuccess.ctx);
    await assert.rejects(
      () => signer.clearSandboxCryptoKeys(rtSuccess, { timeoutMs: 500 }),
      /clear-image-reject/
    );
    assert.equal(signer.getSandboxCryptoKeyCountForTest(), 0);
    const rtAfterReject = await signer.runtime(meta);
    assert.notEqual(rtAfterReject, rtSuccess, "rejected clear must drop cached runtime");
    // The serialized decrypt queue must keep working after a rejected cleanup task.
    vm.runInContext("globalThis.__clearImageKeysMode = 'success'", rtSuccess.ctx);
    await signer.clearSandboxCryptoKeys(rtSuccess, { timeoutMs: 500 });

    await importKey(rtAfterReject);
    vm.runInContext("globalThis.__clearImageKeysMode = 'hang'", rtAfterReject.ctx);
    const started = Date.now();
    await assert.rejects(
      () => signer.clearSandboxCryptoKeys(rtAfterReject, { timeoutMs: 120 }),
      /超时|timeout/i
    );
    assert.ok(Date.now() - started < 2000);
    assert.equal(signer.getSandboxCryptoKeyCountForTest(), 0);
    const rtAfterTimeout = await signer.runtime(meta);
    assert.notEqual(rtAfterTimeout, rtAfterReject, "timed-out clear must drop cached runtime");

    await importKey(rtAfterTimeout);
    vm.runInContext("delete globalThis.__spNKRef.clearImageKeys", rtAfterTimeout.ctx);
    assert.equal(
      vm.runInContext("typeof globalThis.__spNKRef.clearImageKeys", rtAfterTimeout.ctx),
      "undefined"
    );
    await signer.clearSandboxCryptoKeys(rtAfterTimeout, { timeoutMs: 500 });
    assert.equal(signer.getSandboxCryptoKeyCountForTest(), 0);
    const rtAfterMissing = await signer.runtime(meta);
    assert.notEqual(rtAfterMissing, rtAfterTimeout, "missing clearImageKeys must drop cached runtime");
    assert.equal(await signer.runtime(meta), rtAfterMissing);
  } finally {
    await signer.clearSandboxCryptoKeys({ spNK: {} });
  }
});

test("callTwirp propagates forced-refresh risk-control errors and keeps non-risk refresh failure marking", async () => {
  const metaFile = path.join(mainCacheDir, "meta.json");
  const refreshFile = path.join(mainCacheDir, ".refresh-failed");
  const names = {
    wasmFile: "rccall.wasm",
    spNKFile: "rccall.spNK.js",
    cryptoFile: "rccall.crypto.js",
    fingerprintFile: "rccall.fp.js",
    clientFile: "rccall.client.js",
  };
  fs.writeFileSync(path.join(mainCacheDir, names.wasmFile), "rccall-wasm");
  fs.writeFileSync(
    path.join(mainCacheDir, names.spNKFile),
    "t.a0 = function(){ return Promise.resolve(); };\n" +
      "t.clearImageKeys = function(){ return Promise.resolve(); };\n" +
      "t.I = function(){ return Promise.resolve('sig-rc'); };\n" +
      "t.D = function(){ return Promise.resolve({}); };\n"
  );
  fs.writeFileSync(
    path.join(mainCacheDir, names.cryptoFile),
    "globalThis.CdnCryptoSDK = { installSDK: function(){ return { m2: function(){ return Promise.resolve('m2-rc'); } }; } };\n"
  );
  fs.writeFileSync(path.join(mainCacheDir, names.fingerprintFile), "/* rc fp */\n");
  fs.writeFileSync(path.join(mainCacheDir, names.clientFile), "/* rc client */\n");
  const meta = Object.assign(
    { version: signer.META_VERSION, ready: true, sn: "RCSN", updatedAt: "rccall-" + Date.now() },
    names
  );
  fs.writeFileSync(metaFile, JSON.stringify(meta, null, 2));
  try {
    fs.unlinkSync(refreshFile);
  } catch (_) {
    /* ignore */
  }
  let detailMode = "risk";
  let detailHits = 0;
  let twirpHits = 0;
  const server = https.createServer({ key: TEST_TLS_KEY, cert: TEST_TLS_CERT }, (req, res) => {
    const pathname = req.url.split("?")[0];
    req.resume();
    req.on("end", () => {
      if (pathname === "/detail/mc25969") {
        detailHits++;
        if (detailMode === "risk") {
          res.writeHead(412, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ code: -412, msg: "blocked" }));
        } else {
          res.writeHead(404, { "Content-Type": "text/plain" });
          res.end("nope");
        }
        return;
      }
      if (pathname.startsWith("/twirp/")) {
        twirpHits++;
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ code: 0 }));
        return;
      }
      res.writeHead(404);
      res.end("not found");
    });
  });
  const port = await listen(server);
  const origCa = https.globalAgent.options.ca;
  const origOrigin = process.env.MANGA_ORIGIN;
  const origCookie = signer.SESSION.cookie;
  const origProxy = signer.SESSION.proxy;
  const origNoProxy = signer.SESSION.noProxy;
  https.globalAgent.options.ca = TEST_TLS_CERT;
  process.env.MANGA_ORIGIN = "https://127.0.0.1:" + port;
  signer.SESSION.cookie = "SESSDATA=cookie-for-refresh";
  signer.SESSION.proxy = "";
  signer.SESSION.noProxy = "";
  signer.resetProxyStateForTest();
  try {
    signer.resetApiCalls();
    await assert.rejects(
      () => signer.COMMANDS["comic-detail"]({ comic_id: 25969 }),
      (err) => {
        assert.match(String(err && err.message), /^\[risk-control\]/);
        assert.equal(String(err && err.message).includes("Server returned no bytesData"), false);
        return true;
      }
    );
    assert.equal(twirpHits, 1);
    assert.equal(detailHits, 1);
    assert.equal(fs.existsSync(refreshFile), false, "risk-control must not write refresh-failed");

    detailMode = "notfound";
    await assert.rejects(
      () => signer.COMMANDS["comic-detail"]({ comic_id: 25969 }),
      /ComicDetail failed: Server returned no bytesData/
    );
    assert.equal(twirpHits, 2);
    assert.equal(detailHits, 2);
    assert.equal(fs.existsSync(refreshFile), true, "non-risk refresh failure must write refresh-failed");
  } finally {
    signer.SESSION.cookie = origCookie;
    signer.SESSION.proxy = origProxy;
    signer.SESSION.noProxy = origNoProxy;
    signer.resetProxyStateForTest();
    if (origOrigin === undefined) delete process.env.MANGA_ORIGIN;
    else process.env.MANGA_ORIGIN = origOrigin;
    if (origCa === undefined) delete https.globalAgent.options.ca;
    else https.globalAgent.options.ca = origCa;
    for (const name of Object.values(names)) {
      try {
        fs.unlinkSync(path.join(mainCacheDir, name));
      } catch (_) {
        /* ignore */
      }
    }
    try {
      fs.unlinkSync(refreshFile);
    } catch (_) {
      /* ignore */
    }
    try {
      fs.unlinkSync(metaFile);
    } catch (_) {
      /* ignore */
    }
    await closeServer(server);
  }
});

test("ensureRuntime does not mark refresh failure or enter cooldown on risk-control bootstrap error", async () => {
  const metaFile = path.join(mainCacheDir, "meta.json");
  const refreshFile = path.join(mainCacheDir, ".refresh-failed");
  for (const file of [metaFile, refreshFile]) {
    try {
      fs.unlinkSync(file);
    } catch (_) {
      /* ignore */
    }
  }
  let requestCount = 0;
  const server = https.createServer({ key: TEST_TLS_KEY, cert: TEST_TLS_CERT }, (req, res) => {
    requestCount++;
    req.resume();
    req.on("end", () => {
      res.writeHead(412, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ code: -412, msg: "risk-bootstrap" }));
    });
  });
  const port = await listen(server);
  const origCa = https.globalAgent.options.ca;
  const origOrigin = process.env.MANGA_ORIGIN;
  const origCookie = signer.SESSION.cookie;
  const origProxy = signer.SESSION.proxy;
  const origNoProxy = signer.SESSION.noProxy;
  https.globalAgent.options.ca = TEST_TLS_CERT;
  process.env.MANGA_ORIGIN = "https://127.0.0.1:" + port;
  signer.SESSION.cookie = "";
  signer.SESSION.proxy = "";
  signer.SESSION.noProxy = "";
  signer.resetProxyStateForTest();
  try {
    await assert.rejects(
      () => signer.ensureRuntime(),
      (err) => {
        assert.match(String(err && err.message), /^\[risk-control\]/);
        return true;
      }
    );
    assert.equal(requestCount, 1);
    assert.equal(fs.existsSync(refreshFile), false, "risk-control bootstrap must not write refresh-failed");
    await assert.rejects(() => signer.ensureRuntime(), /\[risk-control\]/);
    assert.equal(requestCount, 2, "risk-control failure must not enter refresh cooldown");
    assert.equal(fs.existsSync(refreshFile), false);
  } finally {
    signer.SESSION.cookie = origCookie;
    signer.SESSION.proxy = origProxy;
    signer.SESSION.noProxy = origNoProxy;
    signer.resetProxyStateForTest();
    if (origOrigin === undefined) delete process.env.MANGA_ORIGIN;
    else process.env.MANGA_ORIGIN = origOrigin;
    if (origCa === undefined) delete https.globalAgent.options.ca;
    else https.globalAgent.options.ca = origCa;
    try {
      fs.unlinkSync(refreshFile);
    } catch (_) {
      /* ignore */
    }
    try {
      fs.unlinkSync(metaFile);
    } catch (_) {
      /* ignore */
    }
    await closeServer(server);
  }
});

test("probeSnWithCookie stops immediately on risk-control instead of probing next SN candidate", async () => {
  const dir = fs.mkdtempSync(path.join(baseTmpDir, "probe-risk-"));
  const files = {
    wasmFile: path.join(dir, "probe.wasm"),
    spNKFile: path.join(dir, "probe.spNK.js"),
    cryptoFile: path.join(dir, "probe.crypto.js"),
    fingerprintFile: path.join(dir, "probe.fp.js"),
    clientFile: path.join(dir, "probe.client.js"),
  };
  fs.writeFileSync(files.wasmFile, "probe-wasm");
  fs.writeFileSync(
    files.spNKFile,
    "t.a0 = function(){ return Promise.resolve(); };\n" +
      "t.I = function(){ return Promise.resolve('sig-probe'); };\n" +
      "t.D = function(){ return Promise.resolve({}); };\n"
  );
  fs.writeFileSync(
    files.cryptoFile,
    "globalThis.CdnCryptoSDK = { installSDK: function(){ return { m2: function(){ return Promise.resolve('m2-probe'); } }; } };\n"
  );
  fs.writeFileSync(files.fingerprintFile, "/* probe fp */\n");
  fs.writeFileSync(files.clientFile, "/* probe client */\n");
  const meta = Object.assign(
    { version: signer.META_VERSION, ready: true, sn: "", updatedAt: "probe-risk-" + Date.now() },
    files
  );
  let hits = 0;
  const server = https.createServer({ key: TEST_TLS_KEY, cert: TEST_TLS_CERT }, (req, res) => {
    req.resume();
    req.on("end", () => {
      hits++;
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ code: -412, msg: "risk-probe" }));
    });
  });
  const port = await listen(server);
  const origCa = https.globalAgent.options.ca;
  const origOrigin = process.env.MANGA_ORIGIN;
  const origProxy = signer.SESSION.proxy;
  const origNoProxy = signer.SESSION.noProxy;
  https.globalAgent.options.ca = TEST_TLS_CERT;
  process.env.MANGA_ORIGIN = "https://127.0.0.1:" + port;
  signer.SESSION.proxy = "";
  signer.SESSION.noProxy = "";
  signer.resetProxyStateForTest();
  try {
    signer.resetApiCalls();
    await assert.rejects(
      () =>
        signer.probeSnWithCookie(["1E74C20E5720FBF3BB351965D7A9DFC1", "SECOND_SN"], meta),
      (err) => {
        assert.match(String(err && err.message), /^\[risk-control\]/);
        return true;
      }
    );
    assert.equal(hits, 1, "must not issue another candidate request after risk-control");
    assert.equal(signer.getApiCalls(), 1);
  } finally {
    signer.SESSION.proxy = origProxy;
    signer.SESSION.noProxy = origNoProxy;
    signer.resetProxyStateForTest();
    if (origOrigin === undefined) delete process.env.MANGA_ORIGIN;
    else process.env.MANGA_ORIGIN = origOrigin;
    if (origCa === undefined) delete https.globalAgent.options.ca;
    else https.globalAgent.options.ca = origCa;
    await closeServer(server);
  }
});

test.after(() => {
  for (const [name, value] of Object.entries(SAVED_HOST_ENV)) {
    process.env[name] = value;
  }
  try {
    fs.rmSync(baseTmpDir, { recursive: true, force: true });
  } catch (_) {
    /* ignore */
  }
});
