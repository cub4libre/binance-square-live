// 共享工具底座：URL/ID 规范化、超长 ID 保护、可选代理池与原生 HTTPS CONNECT 隧道、
// 全局有界并发错峰闸、Chrome 安全缓存瘦身。

const http = require('http');
const https = require('https');
const tls = require('tls');
const zlib = require('zlib');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const { resolveChrome, readChromeVersion } = require('./chrome_path');
const { pickUserAgent } = require('./ua_library');

const ROOT_DIR = __dirname;
const RUNTIME_DIR = path.join(ROOT_DIR, 'tmp');
const PROXIES_FILE = path.join(RUNTIME_DIR, 'proxies.txt');
const WAF_SEEDS_FILE = path.join(RUNTIME_DIR, 'waf-seeds.json');
const MOTHER_ROOT_DIR = path.resolve(ROOT_DIR, '..', 'AutoBinance');

function ensureRuntimeDir() {
  fs.mkdirSync(RUNTIME_DIR, { recursive: true });
}

/**
 * Windows 友好的无间隙原子写文件：
 * 优先直接 renameSync 原子覆盖（MoveFileExW MOVEFILE_REPLACE_EXISTING，无 ENOENT 空窗）；
 * 仅在目标句柄偶发冲突时退回 rmSync + renameSync，并在异常时清理残留 .tmp。
 */
function writeFileAtomicSync(targetPath, content) {
  const tmp = `${targetPath}.${process.pid}.${Math.random().toString(36).slice(2, 7)}.tmp`;
  fs.writeFileSync(tmp, content, 'utf8');
  try {
    fs.renameSync(tmp, targetPath);
    return;
  } catch (e) {}
  try {
    try { fs.rmSync(targetPath, { force: true }); } catch (e) {}
    fs.renameSync(tmp, targetPath);
  } catch (err) {
    try { fs.rmSync(tmp, { force: true }); } catch (e) {}
    throw err;
  }
}

/** 解压 HTTP 响应 Buffer（兼容代理网关无视 identity 强加 gzip/deflate/br 的场景） */
function decodeHttpBodyBuffer(buf, contentEncoding) {
  if (!buf || !buf.length) return '';
  const enc = String(contentEncoding || '').toLowerCase();
  try {
    if (enc.includes('gzip')) return zlib.gunzipSync(buf).toString('utf8');
    if (enc.includes('br')) return zlib.brotliDecompressSync(buf).toString('utf8');
    if (enc.includes('deflate')) return zlib.inflateSync(buf).toString('utf8');
  } catch (e) {}
  return buf.toString('utf8');
}

/**
 * 解析语音房输入：支持 6+ 位纯数字房间号、完整网页链接、分享链接与分享文案。
 * @returns {{ roomId: string, url: string } | null}
 */
function parseRoomInput(input, locale = 'zh-CN') {
  const raw = String(input || '').trim();
  if (!raw) return null;
  let id = '';
  if (/^\d{6,}$/.test(raw)) {
    id = raw;
  } else {
    const m =
      raw.match(/[?&]id=(\d{6,})/i) ||
      raw.match(/\/(?:audio|cspa|live|space)\/(\d{6,})/i);
    if (m) {
      id = m[1];
    } else {
      try {
        const q = new URL(raw).searchParams.get('id') || '';
        if (/^\d{6,}$/.test(q)) id = q;
      } catch (e) { /* 非纯 URL */ }
      if (!id && /(?:audio|cspa|live|space|直播)/i.test(raw)) {
        const loose = raw.match(/\b(\d{11,20})\b/);
        if (loose) id = loose[1];
      }
    }
  }
  if (!id) return null;
  const loc = String(locale || 'zh-CN').trim() || 'zh-CN';
  return {
    roomId: id,
    url: `https://www.binance.com/${loc}/square/audio?id=${id}`,
  };
}

/**
 * 解析广场帖子/内容链接（对齐母项目 resolvePostUrl.js）：
 * 支持短帖 /cpos/<id>、长文 /cart/<id>、视频帖 /cvid/<id>、直播回放帖 /cspr/<id> 或 /square/audio/replay?id=<id>、
 * 以及网页链 /square/post/<id>、/square/article/<id>、/square/video/<id>、/post/<id>、/posting/<id>。
 * 注意：故意不把裸数字直接当帖子（防止误填直播间房间号）。
 * @returns {{ id: string, url: string, kind: string } | null}
 */
const POST_PATH_RE = /(?:\/(?:cpos|cart|cvid|cspr)\/|\/square\/(?:post|article|video)\/|\/post\/|\/posting\/)(\d{6,})/i;
const REPLAY_QUERY_RE = /\/square\/audio\/replay\b[^#\s]*?[?&]id=(\d{6,})/i;

function detectPostKind(raw) {
  if (/\/cspr\/\d{6,}|\/square\/audio\/replay\b/i.test(raw)) return 'replay';
  if (/\/cart\/\d{6,}|\/square\/article\//i.test(raw)) return 'article';
  if (/\/cvid\/\d{6,}|\/square\/video\//i.test(raw)) return 'video';
  return 'post';
}

function parsePostInput(input, locale = 'zh-CN') {
  const raw = String(input || '').trim();
  if (!raw || /^\d+$/.test(raw)) return null;
  let id = '';
  const replayHit = raw.match(REPLAY_QUERY_RE);
  if (replayHit) {
    id = replayHit[1];
  }
  if (!id) {
    try {
      const u = new URL(raw);
      const hit = u.pathname.match(POST_PATH_RE);
      if (hit) {
        id = hit[1];
      } else if (/\/square\/audio\/replay\b/i.test(u.pathname)) {
        const qid = u.searchParams.get('id') || '';
        if (/^\d{6,}$/.test(qid)) id = qid;
      }
    } catch (e) { /* 非标准 URL 时走松散匹配 */ }
  }
  if (!id) {
    const hit = raw.match(POST_PATH_RE);
    if (hit) id = hit[1];
  }
  if (!id) return null;
  const loc = String(locale || 'zh-CN').trim() || 'zh-CN';
  const kind = detectPostKind(raw);
  const url = kind === 'replay'
    ? `https://www.binance.com/${loc}/square/audio/replay?id=${id}`
    : `https://www.binance.com/${loc}/square/post/${id}`;
  return { id, url, kind };
}

/** 安全整数用 Number，超长 ID 保持字符串，防止 JSON 序列化精度丢失。 */
function contentIdForApi(id) {
  const s = String(id || '').trim();
  if (!/^\d+$/.test(s)) return null;
  const n = Number(s);
  if (Number.isSafeInteger(n) && String(n) === s) return n;
  return s;
}

/** 基于本机真实 Chrome 版本返回合理的探测 UA（不硬编码不存在的超前版本）。 */
let cachedProbeUa = '';
function defaultProbeUa() {
  if (cachedProbeUa) return cachedProbeUa;
  const ver = readChromeVersion(resolveChrome()) || '145.0.7612.88';
  const picked = pickUserAgent(ver);
  cachedProbeUa = (picked && picked.userAgent)
    || 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36';
  return cachedProbeUa;
}

// ==================== 代理池解析、脱敏与原生 HTTPS CONNECT Agent ====================

/**
 * 解析单条代理配置，支持：
 * - http://user:pass@host:port / https://host:port
 * - host:port
 * - host:port:user:pass
 */
function parseProxyLine(line) {
  const raw = String(line || '').trim();
  if (!raw || raw.startsWith('#') || raw.startsWith('//')) return null;

  let candidate = raw;
  if (!/^[a-zA-Z][a-zA-Z0-9+.-]*:\/\//.test(candidate)) {
    const parts = candidate.split(':');
    if (parts.length >= 4 && /^\d+$/.test(parts[1])) {
      const h = parts[0];
      const p = parts[1];
      const u = parts[2];
      const pw = parts.slice(3).join(':');
      candidate = `http://${encodeURIComponent(u)}:${encodeURIComponent(pw)}@${h}:${p}`;
    } else {
      candidate = 'http://' + candidate;
    }
  }

  let parsed;
  try {
    parsed = new URL(candidate);
  } catch (e) {
    return null;
  }
  if (!/^https?:$/i.test(parsed.protocol)) return null;
  const host = parsed.hostname;
  const port = Number(parsed.port || (parsed.protocol === 'https:' ? 443 : 80));
  if (!host || !Number.isInteger(port) || port < 1 || port > 65535) return null;

  let username = '';
  let password = '';
  try {
    username = parsed.username ? decodeURIComponent(parsed.username) : '';
    password = parsed.password ? decodeURIComponent(parsed.password) : '';
  } catch (e) {
    username = parsed.username || '';
    password = parsed.password || '';
  }

  const protocol = parsed.protocol.toLowerCase();
  const serverOrigin = `${protocol}//${host}:${port}`;
  const maskAuth = username ? `${username}:***@` : '';
  return {
    protocol,
    host,
    port,
    username,
    password,
    /** 供 Puppeteer createBrowserContext({ proxyServer }) 使用（不含账密） */
    serverOrigin,
    /** 脱敏展示标识，绝不含密码明文 */
    masked: `${protocol}//${maskAuth}${host}:${port}`,
    key: `${protocol}//${username}:${password}@${host}:${port}`,
  };
}

function maskProxyText(line) {
  const p = parseProxyLine(line);
  return p ? p.masked : '';
}

class HttpsConnectAgent extends https.Agent {
  constructor(proxy, opts = {}) {
    super(Object.assign({ keepAlive: true, maxSockets: 64 }, opts));
    this.proxy = proxy;
  }

  createConnection(options, callback) {
    const targetHost = options.hostname || options.host;
    const targetPort = Number(options.port) || 443;
    const connectHeaders = {
      Host: `${targetHost}:${targetPort}`,
    };
    if (this.proxy.username || this.proxy.password) {
      const token = Buffer.from(`${this.proxy.username}:${this.proxy.password}`, 'utf8').toString('base64');
      connectHeaders['Proxy-Authorization'] = `Basic ${token}`;
    }

    const transport = this.proxy.protocol === 'https:' ? https : http;
    const req = transport.request({
      protocol: this.proxy.protocol,
      hostname: this.proxy.host,
      port: this.proxy.port,
      method: 'CONNECT',
      path: `${targetHost}:${targetPort}`,
      headers: connectHeaders,
      timeout: options.timeout || 15000,
    });

    let settled = false;
    const fail = (err, sock) => {
      if (sock) {
        try { sock.destroy(); } catch (e) {}
      }
      if (settled) return;
      settled = true;
      callback(err);
    };

    req.once('connect', (res, socket, head) => {
      if (settled) {
        try { socket.destroy(); } catch (e) {}
        return;
      }
      if (res.statusCode !== 200) {
        fail(new Error(`代理 CONNECT HTTP ${res.statusCode}`), socket);
        return;
      }
      if (head && head.length) socket.unshift(head);
      const tlsSocket = tls.connect({
        socket,
        servername: netIsIp(targetHost) ? undefined : (options.servername || targetHost),
        rejectUnauthorized: options.rejectUnauthorized !== false,
      });
      tlsSocket.once('error', (err) => fail(err, tlsSocket));
      tlsSocket.once('secureConnect', () => {
        if (settled) return;
        settled = true;
        callback(null, tlsSocket);
      });
    });

    req.once('timeout', () => {
      req.destroy(new Error('代理连接超时'));
    });
    req.once('error', (err) => fail(err));
    req.end();
  }
}

function netIsIp(host) {
  const s = String(host || '');
  return /^\d{1,3}(?:\.\d{1,3}){3}$/.test(s) || s.includes(':');
}

const agentCache = new Map();

function proxyAgentFor(proxy) {
  if (!proxy || !proxy.host || !proxy.port) return undefined;
  let agent = agentCache.get(proxy.key);
  if (!agent) {
    agent = new HttpsConnectAgent(proxy);
    if (agentCache.size > 512) {
      const oldest = agentCache.keys().next().value;
      const oldAgent = agentCache.get(oldest);
      agentCache.delete(oldest);
      try { if (oldAgent) oldAgent.destroy(); } catch (e) {}
    }
    agentCache.set(proxy.key, agent);
  }
  return agent;
}

let proxyPoolCache = { mtimeMs: -1, envRaw: '', list: [] };
let proxyCursor = 0;

function loadProxyPool() {
  const envRaw = String(process.env.SQUARE_PROXIES || '').trim();
  let mtimeMs = 0;
  let fileRaw = '';
  try {
    const st = fs.statSync(PROXIES_FILE);
    mtimeMs = st.mtimeMs;
    if (mtimeMs === proxyPoolCache.mtimeMs && envRaw === proxyPoolCache.envRaw) {
      return proxyPoolCache.list;
    }
    fileRaw = fs.readFileSync(PROXIES_FILE, 'utf8');
  } catch (e) {
    if (0 === proxyPoolCache.mtimeMs && envRaw === proxyPoolCache.envRaw) {
      return proxyPoolCache.list;
    }
  }
  const lines = (envRaw + '\n' + fileRaw).split(/\r?\n|[,;]+/);
  const seen = new Set();
  const list = [];
  for (const line of lines) {
    const parsed = parseProxyLine(line);
    if (!parsed || seen.has(parsed.key)) continue;
    seen.add(parsed.key);
    list.push(parsed);
  }
  proxyPoolCache = { mtimeMs, envRaw, list };
  return list;
}

function pickNextProxy() {
  const pool = loadProxyPool();
  if (!pool.length) return null;
  const picked = pool[proxyCursor % pool.length];
  proxyCursor = (proxyCursor + 1) >>> 0;
  return picked;
}

function saveProxyPoolText(rawText) {
  ensureRuntimeDir();
  const lines = String(rawText || '').split(/\r?\n/);
  const valid = [];
  const invalid = [];
  const seen = new Set();
  for (let i = 0; i < lines.length; i++) {
    const trimmed = lines[i].trim();
    if (!trimmed || trimmed.startsWith('#') || trimmed.startsWith('//')) continue;
    const parsed = parseProxyLine(trimmed);
    if (!parsed) {
      invalid.push(i + 1);
      continue;
    }
    if (seen.has(parsed.key)) continue;
    seen.add(parsed.key);
    valid.push(trimmed);
  }
  if (invalid.length) {
    const err = new Error(`第 ${invalid.slice(0, 5).join('、')} 行代理格式无效（支持 host:port 或 http://user:pass@host:port）`);
    err.statusCode = 400;
    throw err;
  }
  if (!valid.length) {
    try { fs.rmSync(PROXIES_FILE, { force: true }); } catch (e) {}
  } else {
    writeFileAtomicSync(PROXIES_FILE, valid.join('\n') + '\n');
  }
  proxyPoolCache = { mtimeMs: -1, envRaw: '', list: [] };
  const list = loadProxyPool();
  return {
    count: list.length,
    masked: list.slice(0, 20).map((p) => p.masked),
  };
}

function publicProxySummary() {
  const list = loadProxyPool();
  return {
    count: list.length,
    masked: list.slice(0, 20).map((p) => p.masked),
  };
}

// ==================== 有界并发 + 原子时间槽错峰闸（对齐母项目 acquireApiJoinThrottle） ====================

function sleepInterruptible(ms, shouldStop) {
  return new Promise((resolve) => {
    if (ms <= 0 || (typeof shouldStop === 'function' && shouldStop())) {
      resolve();
      return;
    }
    const started = Date.now();
    const tick = () => {
      if (typeof shouldStop === 'function' && shouldStop()) return resolve();
      const left = ms - (Date.now() - started);
      if (left <= 0) return resolve();
      setTimeout(tick, Math.min(200, left));
    };
    setTimeout(tick, Math.min(200, ms));
  });
}

function createSmoothThrottle({ concurrency = 8, gapMs = 120 } = {}) {
  const maxConc = Math.max(1, Math.floor(Number(concurrency) || 8));
  const stepMs = Math.max(0, Math.floor(Number(gapMs) || 0));
  let active = 0;
  let nextAt = 0;
  let penaltyUntil = 0;
  const waiters = [];

  function wake() {
    while (waiters.length && active < maxConc) {
      const next = waiters.shift();
      if (!next) continue;
      active += 1;
      next();
    }
  }

  return {
    penalize(ms) {
      const base = Math.max(penaltyUntil, Date.now());
      penaltyUntil = Math.min(base + Math.max(0, ms), Date.now() + 60000);
    },
    async wait(shouldStop) {
      if (typeof shouldStop === 'function' && shouldStop()) {
        return () => {};
      }
      if (active >= maxConc) {
        const acquired = await new Promise((resolve) => {
          let timer = null;
          const entry = () => {
            if (timer) {
              clearInterval(timer);
              timer = null;
            }
            resolve(true);
          };
          waiters.push(entry);
          if (typeof shouldStop === 'function') {
            timer = setInterval(() => {
              if (!shouldStop()) return;
              clearInterval(timer);
              timer = null;
              const idx = waiters.indexOf(entry);
              if (idx >= 0) {
                waiters.splice(idx, 1);
                resolve(false);
              }
            }, 50);
          }
        });
        if (!acquired) return () => {};
      } else {
        active += 1;
      }

      let released = false;
      const release = () => {
        if (released) return;
        released = true;
        active = Math.max(0, active - 1);
        wake();
      };

      try {
        if (typeof shouldStop === 'function' && shouldStop()) {
          release();
          return () => {};
        }
        const now = Date.now();
        const startAt = Math.max(now, nextAt, penaltyUntil);
        nextAt = startAt + stepMs;
        const delay = startAt - now;
        if (delay > 0) await sleepInterruptible(delay, shouldStop);
        return release;
      } catch (e) {
        release();
        throw e;
      }
    },
  };
}

// ==================== Chrome Profile 安全缓存瘦身（移植自母项目 diskCleanup.js） ====================

const SAFE_ROOT_CACHE_DIRS = [
  'BrowserMetrics', 'ShaderCache', 'GrShaderCache', 'Crashpad',
  'component_crx_cache', 'extensions_crx_cache',
  'OptimizationGuideModelsManifest', 'optimization_guide_model_store',
  'segmentation_platform', 'GraphiteDawnCache', 'GPUPersistentCache',
  'Safe Browsing', 'CertificateRevocation', 'Crowd Deny',
  'Subresource Filter', 'ZxcvbnData', 'WidevineCdm',
];

const SAFE_DEFAULT_CACHE_DIRS = [
  'Cache', 'Code Cache', 'GPUCache', 'DawnGraphiteCache', 'DawnWebGPUCache',
  'Shared Dictionary', 'Sessions', 'Sessions_Encrypted', 'blob_storage', 'VideoDecodeStats',
  'optimization_guide_hint_cache_store',
];

const SAFE_DEFAULT_CACHE_FILES = [
  'History', 'History-journal', 'Favicons', 'Favicons-journal',
  'Top Sites', 'Top Sites-journal', 'Visited Links',
  'Network Action Predictor', 'Network Action Predictor-journal',
];

/**
 * 清理指定 Chrome 用户目录中的可再生缓存，绝不触碰 Cookies / Local State / Storage。
 * @returns {number} 删除的目标项数量
 */
function pruneChromeCaches(profileDir) {
  if (!profileDir || !fs.existsSync(profileDir)) return 0;
  let count = 0;
  const rm = (target) => {
    if (!fs.existsSync(target)) return;
    try {
      fs.rmSync(target, { recursive: true, force: true, maxRetries: 3, retryDelay: 150 });
      if (!fs.existsSync(target)) count += 1;
    } catch (e) { /* 被占用时跳过 */ }
  };

  for (const name of SAFE_ROOT_CACHE_DIRS) rm(path.join(profileDir, name));
  try {
    for (const name of fs.readdirSync(profileDir)) {
      if (name.startsWith('CrashpadMetrics') || name.startsWith('BrowserMetrics-')) {
        rm(path.join(profileDir, name));
      }
    }
  } catch (e) {}

  const def = path.join(profileDir, 'Default');
  if (fs.existsSync(def)) {
    for (const name of SAFE_DEFAULT_CACHE_DIRS) rm(path.join(def, name));
    for (const name of SAFE_DEFAULT_CACHE_FILES) rm(path.join(def, name));
    rm(path.join(def, 'Service Worker', 'Cache Storage'));
  }
  return count;
}

// ==================== 全局共享 WAF 种子持久化 + 只读借用母项目鲜活 aws-waf-token ====================

const MAX_SHARED_WAF_SEEDS = 16;

function normalizeWafCookieOnly(raw) {
  if (!raw || raw.name !== 'aws-waf-token') return null;
  const value = String(raw.value || '').trim();
  if (value.length < 16) return null;
  const domain = String(raw.domain || '.binance.com').trim();
  if (!domain.toLowerCase().endsWith('binance.com')) return null;
  const nowSec = Math.floor(Date.now() / 1000);
  const exp = Number(raw.expires);
  if (Number.isFinite(exp) && exp > 0 && exp <= nowSec + 600) return null;
  const out = {
    name: 'aws-waf-token',
    value,
    domain: '.binance.com',
    path: '/',
    secure: true,
    httpOnly: false,
    sameSite: 'Lax',
  };
  if (Number.isFinite(exp) && exp > nowSec + 600) out.expires = Math.floor(exp);
  return out;
}

function dedupeAndSortWafSeeds(list, preserveOrder = false) {
  const byValue = new Map();
  for (const item of (list || [])) {
    const c = normalizeWafCookieOnly(item);
    if (!c) continue;
    const prev = byValue.get(c.value);
    if (!prev) {
      byValue.set(c.value, c);
    } else if ((Number(c.expires) || 0) > (Number(prev.expires) || 0)) {
      prev.expires = c.expires;
    }
  }
  const values = [...byValue.values()];
  if (!preserveOrder) {
    values.sort((a, b) => (Number(b.expires) || 0) - (Number(a.expires) || 0));
  }
  return values.slice(0, MAX_SHARED_WAF_SEEDS);
}

/**
 * 只读提取母项目 AutoBinance 的鲜活 aws-waf-token（严格只读这单枚反爬通行证，绝不触碰任何登录态或设备指纹 Cookie）。
 */
function readMotherWafSeeds() {
  const out = [];
  try {
    const relayFile = path.join(MOTHER_ROOT_DIR, 'data', 'waf-relay-pool.json');
    if (fs.existsSync(relayFile)) {
      const parsed = JSON.parse(fs.readFileSync(relayFile, 'utf8'));
      for (const t of (Array.isArray(parsed && parsed.tokens) ? parsed.tokens : [])) {
        const c = normalizeWafCookieOnly(Object.assign({ name: 'aws-waf-token' }, t));
        if (c) out.push(c);
      }
      if (out.length) return dedupeAndSortWafSeeds(out);
    }
  } catch (e) { /* ignore */ }

  try {
    const accDir = path.join(MOTHER_ROOT_DIR, 'accounts');
    if (!fs.existsSync(accDir)) return out;
    const candidates = [];
    for (const id of fs.readdirSync(accDir)) {
      const p = path.join(accDir, id, 'browser-data', 'ab-storage-state.json');
      try {
        const st = fs.statSync(p);
        if (st.size > 64) candidates.push({ p, mtimeMs: st.mtimeMs });
      } catch (e) { /* ignore */ }
    }
    candidates.sort((a, b) => b.mtimeMs - a.mtimeMs);
    for (const item of candidates.slice(0, 60)) {
      try {
        const st = JSON.parse(fs.readFileSync(item.p, 'utf8'));
        for (const raw of (Array.isArray(st && st.cookies) ? st.cookies : [])) {
          if (!raw || raw.name !== 'aws-waf-token') continue;
          const c = normalizeWafCookieOnly(raw);
          if (c) out.push(c);
        }
      } catch (e) { /* ignore */ }
    }
  } catch (e) { /* ignore */ }
  return dedupeAndSortWafSeeds(out);
}

function loadSharedWafSeeds({ allowMotherFallback = true } = {}) {
  const collected = [];
  try {
    if (fs.existsSync(WAF_SEEDS_FILE)) {
      const parsed = JSON.parse(fs.readFileSync(WAF_SEEDS_FILE, 'utf8'));
      const list = Array.isArray(parsed) ? parsed : (parsed && parsed.tokens) || [];
      for (const item of list) {
        const c = normalizeWafCookieOnly(item);
        if (c) collected.push(c);
      }
    }
  } catch (e) { /* ignore */ }

  let sorted = dedupeAndSortWafSeeds(collected, true);
  if (!sorted.length && allowMotherFallback) {
    const borrowed = readMotherWafSeeds();
    if (borrowed.length) {
      sorted = borrowed;
      saveSharedWafSeeds(borrowed);
    }
  }
  return sorted;
}

function saveSharedWafSeeds(rawCookies) {
  // 新收割/新通过人工验证的鲜活 token 必须排在首位，禁止被旧节点较大 expires 的残留 token 反超
  const fresh = dedupeAndSortWafSeeds(rawCookies, false);
  if (!fresh.length) return false;
  let existing = [];
  try {
    if (fs.existsSync(WAF_SEEDS_FILE)) {
      const parsed = JSON.parse(fs.readFileSync(WAF_SEEDS_FILE, 'utf8'));
      existing = Array.isArray(parsed) ? parsed : (parsed && parsed.tokens) || [];
    }
  } catch (e) { existing = []; }
  const merged = dedupeAndSortWafSeeds([...fresh, ...existing], true);
  if (!merged.length) return false;
  try {
    ensureRuntimeDir();
    writeFileAtomicSync(
      WAF_SEEDS_FILE,
      JSON.stringify({ updatedAt: new Date().toISOString(), tokens: merged }, null, 2),
    );
    return true;
  } catch (e) {
    return false;
  }
}

function dropSharedWafSeed(badValue) {
  const val = String(badValue || '').trim();
  if (!val || !fs.existsSync(WAF_SEEDS_FILE)) return false;
  try {
    const parsed = JSON.parse(fs.readFileSync(WAF_SEEDS_FILE, 'utf8'));
    const list = Array.isArray(parsed) ? parsed : (parsed && parsed.tokens) || [];
    const kept = dedupeAndSortWafSeeds(list.filter((item) => item && item.value !== val), true);
    if (!kept.length) {
      fs.rmSync(WAF_SEEDS_FILE, { force: true });
    } else {
      writeFileAtomicSync(
        WAF_SEEDS_FILE,
        JSON.stringify({ updatedAt: new Date().toISOString(), tokens: kept }, null, 2),
      );
    }
    return true;
  } catch (e) {
    return false;
  }
}

/**
 * 构造公开 BAPI 探测请求头（自动附带鲜活共享 aws-waf-token 与独立 bnc-uuid，降低 202 误拦）。
 */
function buildPublicBapiHeaders({ referer = 'https://www.binance.com/zh-CN/square', jsonContent = false } = {}) {
  const devId = crypto.randomUUID();
  const seeds = loadSharedWafSeeds({ allowMotherFallback: true });
  const wafVal = (seeds[0] && seeds[0].value) ? String(seeds[0].value).replace(/[\r\n]/g, '') : '';
  const cookieParts = [];
  if (wafVal) cookieParts.push('aws-waf-token=' + wafVal);
  cookieParts.push('bnc-uuid=' + devId);
  const headers = {
    accept: 'application/json, text/plain, */*',
    'accept-encoding': 'gzip, deflate, br',
    'accept-language': 'zh-CN,zh;q=0.9,en;q=0.8',
    clienttype: 'web',
    lang: 'zh-CN',
    'bnc-uuid': devId,
    'bnc-time-zone': 'Asia/Shanghai',
    'user-agent': defaultProbeUa(),
    referer,
    origin: 'https://www.binance.com',
    cookie: cookieParts.join('; '),
  };
  if (jsonContent) headers['content-type'] = 'application/json';
  return headers;
}

module.exports = {
  RUNTIME_DIR,
  PROXIES_FILE,
  WAF_SEEDS_FILE,
  ensureRuntimeDir,
  writeFileAtomicSync,
  decodeHttpBodyBuffer,
  buildPublicBapiHeaders,
  parseRoomInput,
  parsePostInput,
  contentIdForApi,
  defaultProbeUa,
  parseProxyLine,
  maskProxyText,
  proxyAgentFor,
  loadProxyPool,
  pickNextProxy,
  saveProxyPoolText,
  publicProxySummary,
  sleepInterruptible,
  createSmoothThrottle,
  pruneChromeCaches,
  loadSharedWafSeeds,
  saveSharedWafSeeds,
  dropSharedWafSeed,
};
