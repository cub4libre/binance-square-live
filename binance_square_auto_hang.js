// binance_square_auto_hang.js
// Binance Square 音频直播间游客自动挂机引擎
// ==========================================
// 核心机制（对齐母项目 AutoBinance 原版 4 步极速进房与双频焊死保活契约）：
//   1. 数据包模式（--packet）：
//      - 复用共享无头 Chrome + 多无痕 BrowserContext 并发领票（内存注入 aws-waf-token，独立桌面 UA 与硬件指纹熵）。
//      - 兼容 room-detail-with-token 与 live-token，拿到 moonToken + 反爬头立即关闭临时 Context；全员领完即彻底关闭全部 Chrome 释放内存。
//      - 原版 4 步直通（禁前置串行 GET /room-detail、禁外层分波爬坡锁）：单道平滑握手闸 -> ENTER_LIVE_V2 ->
//        square-im 常驻 WS（创建当帧同步挂 error 防崩）等 OPEN -> HTTP join_group(code=000000) -> 1001/4301/4303 首帧。
//      - 单连接双频焊死保活（零主动周期断线换血）：每 ~5s 发 101 ping 校验真回包（分离收发时间戳，>30s 无收包即 terminate 重连），
//        每 ~10s(±2s) 发 1001 + 4303（回传服务端 4304 真实麦位 hash），仅在真实断网或服务端 2002 挤线时退避重领。
//      - 退房/缩容百毫秒级并行中断：队列闸即时唤醒退出，全量 WS 并行摘除监听并断开。
//      - 无头遇到 WAF 人机验证时：单飞互斥仅弹出 1 个有头窗口，手动通过后自动刷新内存 WAF 种子并恢复并发。
//   2. 浏览器常驻模式（不传 --packet）：保留完整页面驻留与 WS 帧活动监控能力。

const puppeteer = require('puppeteer');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const https = require('https');
const { Worker, isMainThread, parentPort, workerData } = require('worker_threads');
const { resolveChrome, readChromeVersion } = require('./chrome_path');
const { librarySize, pickUserAgent, takeUserAgents } = require('./ua_library');
const {
  RUNTIME_DIR,
  ensureRuntimeDir,
  writeFileAtomicSync,
  decodeHttpBodyBuffer,
  buildPublicBapiHeaders,
  parseRoomInput,
  defaultProbeUa,
  parseProxyLine,
  maskProxyText,
  proxyAgentFor,
  loadProxyPool,
  pickNextProxy,
  sleepInterruptible,
  createSmoothThrottle,
  pruneChromeCaches,
  loadSharedWafSeeds,
  saveSharedWafSeeds,
  dropSharedWafSeed,
} = require('./square_common');
const {
  encodeVarint,
  encodeStringField,
  encodeVarintField,
  extractProtoStringField,
  makeResidentOp,
  buildResidentSender,
  isLiveTokenUrl,
  takeLiveIdentity,
  classifyRoomLive,
  ensureResidentBncUuid,
  buildLiveHttpHeaders,
  reportEnterLiveV2Http,
  postJoinGroupAfterWsOpen,
} = require('./square_im_protocol');

const DEFAULT_ROOM_ID = '47489811097497';
const SHARED_PROFILE_DIR = path.join(__dirname, '.chrome-profile');
const TASK_KEY = /^\d{6,}$/.test(String(process.env.HANG_TASK_KEY || ''))
  ? String(process.env.HANG_TASK_KEY)
  : '';
const BASE_PROFILE_DIR = TASK_KEY
  ? path.join(__dirname, '.chrome-profile-task-' + TASK_KEY)
  : SHARED_PROFILE_DIR;

const HUMAN_VERIFY_TIMEOUT_MS = 10 * 60 * 1000;
const TOKEN_WAIT_MS = 60 * 1000;
const FAST_TOKEN_WAIT_MS = 11 * 1000;
const FAST_PAGE_READY_MS = 15 * 1000;
const POOL_BROWSER_RECYCLE_USES = 90;
const WS_DEAD_THRESHOLD_MS = 30 * 1000;
const MONITOR_INTERVAL_MS = 10 * 1000;
const MAX_RECONNECT = 3;

// 看板的线程输入和上限都用正则读这四个行首常量，保持 `const NAME = 数字;` 写法勿改。
const DEFAULT_THREADS = 1;
const MAX_THREADS = 100000;
const MINT_CONCURRENCY = 6;
const MINT_CONCURRENCY_CAP = 24;

const PACKET_CAPTURE_MS = 8 * 1000;
const HEADED_JOIN_SETTLE_MS = 1200;
const HEADED_JOB_GAP_MS = 800;
const HEADED_AFTER_REVEAL_MS = 800;
const HEADED_RESIDENT_WAIT_MS = 8000;
const STOP_FALLBACK_MS = 20 * 1000;

// 全局单道 IM 握手平滑闸（严格对齐母项目 liveApiJoinConcurrency=8 / liveApiJoinGapMs=120，零外层爬坡锁，满编直通首分钟结算窗）；
// 启用代理池多 IP 分流时放宽到 16 并发 / 65ms。
const HANDSHAKE_CONCURRENCY = 8;
const HANDSHAKE_GAP_MS = 120;

// 仅拦截第三方广告/监控与错误日志，保留一阶 api.saasexch.com / sa.gif 曝光埋点以对齐真实观众画像
const TELEMETRY_URL = /google-analytics\.com|googletagmanager\.com|doubleclick\.net|hotjar\.com|sentry\.io|facebook\.net|bntrace|log-upload/i;
const STREAM_URL = /\.(?:flv|m3u8|mp4|webm|mp3|aac|m4a|m4s|ts)(?:\?|#|$)/i;

const SKIP_COPY_DIRS = new Set([
  'Cache', 'Code Cache', 'GPUCache', 'ShaderCache', 'GrShaderCache',
  'Crashpad', 'BrowserMetrics', 'Crash Reports',
]);
const SKIP_COPY_FILES = new Set([
  'SingletonLock', 'SingletonCookie', 'SingletonSocket', 'lockfile', 'LOCK',
]);

const LAUNCH_ARGS = [
  '--lang=zh-CN,zh',
  '--disable-blink-features=AutomationControlled',
  '--window-size=960,600',
  '--mute-audio',
  '--disable-extensions',
  '--disable-sync',
  '--disable-translate',
  '--disable-background-networking',
  '--disable-component-update',
  '--disable-default-apps',
  '--disable-notifications',
  '--disable-domain-reliability',
  '--no-first-run',
  '--metrics-recording-only',
  '--disable-features=AudioServiceOutOfProcess,Translate,BackForwardCache,MediaRouter,OptimizationHints',
  '--disk-cache-size=67108864',
  '--media-cache-size=1',
];

const KEEP_COOKIES = new Set([
  'aws-waf-token', 'theme', 'userPreferredCurrency',
  'OptanonAlertBoxClosed', 'OptanonConsent',
]);

function sleep(ms, shouldStop) {
  return sleepInterruptible(ms, shouldStop);
}

function watchStopFile(onStop) {
  const file = process.env.HANG_STOP_FILE;
  if (!file || typeof onStop !== 'function') return;
  let seen = false;
  const timer = setInterval(() => {
    if (seen) return;
    let exists = false;
    try { exists = fs.existsSync(file); } catch (e) { return; }
    if (!exists) return;
    seen = true;
    clearInterval(timer);
    onStop();
  }, 400);
  if (typeof timer.unref === 'function') timer.unref();
}

function readFlagInt(args, index, flag) {
  const raw = args[index + 1];
  if (raw == null || !/^\d+$/.test(raw)) {
    console.error(`${flag} 需要一个非负整数`);
    process.exit(1);
  }
  return { value: parseInt(raw, 10), next: index + 1 };
}

function parseArgs(argv) {
  const args = argv.slice(2);
  let roomId = DEFAULT_ROOM_ID;
  let headed = false;
  let durationS = 0;
  let logFrames = true;
  let threads = DEFAULT_THREADS;
  let packet = false;
  let mint = 0;
  let noRotate = false;
  for (let i = 0; i < args.length; i++) {
    const a = args[i];
    if (a === '--headed') headed = true;
    else if (a === '--packet') packet = true;
    else if (a === '--no-rotate') noRotate = true;
    else if (a === '--no-frames') logFrames = false;
    else if (a === '--duration') {
      const parsed = readFlagInt(args, i, '--duration');
      durationS = parsed.value;
      i = parsed.next;
    } else if (a === '--threads' || a === '--count') {
      const parsed = readFlagInt(args, i, a);
      threads = parsed.value;
      i = parsed.next;
    } else if (a === '--mint') {
      const parsed = readFlagInt(args, i, '--mint');
      mint = parsed.value;
      i = parsed.next;
    } else {
      const parsedRoom = parseRoomInput(a);
      if (parsedRoom) {
        roomId = parsedRoom.roomId;
      } else {
        console.error('无法识别的参数: ' + a);
        process.exit(1);
      }
    }
  }
  if (threads < 1) {
    console.error('--threads 最小为 1');
    process.exit(1);
  }
  if (threads > MAX_THREADS) {
    console.error(`--threads 最大为 ${MAX_THREADS}, 收到 ${threads}`);
    process.exit(1);
  }
  if (mint < 1) mint = MINT_CONCURRENCY;
  if (mint > MINT_CONCURRENCY_CAP) {
    console.error(`--mint 最大为 ${MINT_CONCURRENCY_CAP}, 收到 ${mint}`);
    process.exit(1);
  }
  return { roomId, headed, durationS, logFrames, threads, packet, mint, noRotate };
}

function scrubSecret(text) {
  return String(text || '')
    .replace(/wss?:\/\/\S+/gi, '[ws]')
    .replace(/https?:\/\/[^/\s:@]+:[^/\s:@]+@/gi, 'http://***:***@')
    .replace(/(token|moonToken|rtcToken|cookie|aws-waf-token)=([^\s&;]+)/gi, '$1=[已隐藏]')
    .slice(0, 180);
}

function packetHost(url) {
  try { return new URL(url).host; } catch (e) { return 'square-im'; }
}

function pickApiHeaders(headers) {
  const keep = [
    'clienttype', 'lang', 'bnc-uuid', 'device-info',
    'fvideo-id', 'csrftoken', 'fvideo-token', 'bnc-time-zone',
  ];
  const extra = {};
  if (!headers || typeof headers !== 'object') return extra;
  for (const [rawKey, rawVal] of Object.entries(headers)) {
    const name = String(rawKey).toLowerCase();
    if (keep.includes(name) && rawVal) extra[name] = String(rawVal);
  }
  return extra;
}

function withTimeout(promise, ms) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('页面操作超时')), ms);
    Promise.resolve(promise).then((value) => {
      clearTimeout(timer);
      resolve(value);
    }, (err) => {
      clearTimeout(timer);
      reject(err);
    });
  });
}

function decodeWsPayload(opcode, payloadData) {
  if (opcode === 1) {
    const text = String(payloadData || '');
    return { text, raw: Buffer.from(text) };
  }
  const raw = Buffer.from(String(payloadData || ''), 'base64');
  return { text: raw.toString('utf8'), raw };
}

function parsePacketJson(text) {
  const s = String(text || '').trim();
  if (!s.startsWith('{')) return null;
  try {
    const value = JSON.parse(s);
    return value && typeof value === 'object' && !Array.isArray(value) ? value : null;
  } catch (e) {
    return null;
  }
}

function refreshPacketBody(body) {
  const next = Object.assign({}, body);
  if (typeof next.operationID === 'string') next.operationID = crypto.randomBytes(16).toString('hex');
  if (typeof next.msgIncr === 'string' || typeof next.msgIncr === 'number') next.msgIncr = String(Date.now());
  if (typeof next.sendTime === 'number') next.sendTime = Date.now();
  return next;
}

function inferPacketInterval(frames) {
  const times = frames.map((frame) => frame.at).filter((t) => typeof t === 'number');
  if (times.length < 2) return 5000;
  const gaps = [];
  for (let i = 1; i < times.length; i++) gaps.push(times[i] - times[i - 1]);
  gaps.sort((a, b) => a - b);
  const mid = gaps[Math.floor(gaps.length / 2)];
  if (mid >= 1000 && mid <= 20000) return mid;
  return 5000;
}

function frameGroupKey(frame) {
  const json = parsePacketJson(frame.text);
  if (json && json.reqIdentifier != null) return 'id:' + json.reqIdentifier;
  if (frame.opcode === 1) return 'raw:' + frame.text;
  return 'raw:' + frame.raw.toString('base64');
}

function pickSteadyFrames(decoded) {
  const groups = new Map();
  for (const frame of decoded) {
    const key = frameGroupKey(frame);
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(frame);
  }
  let best = decoded.slice(-1);
  let bestCount = 0;
  for (const list of groups.values()) {
    if (list.length >= bestCount) {
      bestCount = list.length;
      best = list;
    }
  }
  return best;
}

function buildPacketSender(frames) {
  const usable = (frames || []).filter((frame) => frame && frame.payloadData != null && String(frame.payloadData).length <= 8000);
  if (!usable.length) return null;
  const decoded = usable.map((frame) => Object.assign(
    { opcode: frame.opcode, at: frame.at },
    decodeWsPayload(frame.opcode, frame.payloadData),
  ));
  const steady = pickSteadyFrames(decoded);
  const sample = steady[steady.length - 1];
  const json = parsePacketJson(sample.text);
  if (json) {
    return {
      kind: 'json',
      intervalMs: inferPacketInterval(steady),
      send(ws) {
        const text = JSON.stringify(refreshPacketBody(json));
        ws.send(sample.opcode === 2 ? Buffer.from(text) : text);
      },
    };
  }
  return {
    kind: 'raw',
    intervalMs: inferPacketInterval(steady),
    send(ws) {
      ws.send(sample.opcode === 1 ? sample.text : sample.raw);
    },
  };
}

function packetHeaders(headers) {
  const out = {};
  const protocols = [];
  for (const [key, value] of Object.entries(headers || {})) {
    const name = String(key).toLowerCase();
    if (name === 'cookie') out.Cookie = value;
    else if (name === 'user-agent') out['User-Agent'] = value;
    else if (name === 'origin') out.Origin = value;
    else if (name === 'accept-language') out['Accept-Language'] = value;
    else if (name === 'sec-websocket-protocol' && value) {
      for (const part of String(value).split(',')) {
        const item = part.trim();
        if (item) protocols.push(item);
      }
    }
  }
  if (!out.Origin) out.Origin = 'https://www.binance.com';
  if (!out.Cookie) delete out.Cookie;
  if (!out['User-Agent']) delete out['User-Agent'];
  return { headers: out, protocols };
}

function reconnectPlan(reason, rateLimited) {
  if (reason === 'stop' || reason === 'duration') return 'stop';
  if (rateLimited) return 'retry';
  return 'remint';
}

function identityFromWsUrl(url) {
  const text = String(url || '');
  if (text.indexOf('square-im') < 0) return null;
  let sendID = '';
  let token = '';
  let autoTranslateLang = '';
  try {
    const parsed = new URL(text);
    sendID = parsed.searchParams.get('sendID') || '';
    token = parsed.searchParams.get('token') || '';
    autoTranslateLang = parsed.searchParams.get('translateLang') || '';
  } catch (e) {
    const idMatch = text.match(/[?&]sendID=([^&]+)/i);
    const tokenMatch = text.match(/[?&]token=([^&]+)/i);
    sendID = idMatch ? decodeURIComponent(idMatch[1]) : '';
    token = tokenMatch ? decodeURIComponent(tokenMatch[1]) : '';
  }
  if (!sendID || !token) return null;
  return { visitorUid: sendID, squareUid: '', moonToken: token, autoTranslateLang };
}

async function readIdentityFromPageWs(page) {
  if (!page) return null;
  const urls = [];
  for (const frame of page.frames()) {
    try {
      const rows = await frame.evaluate(() => (window.__wsPackets || [])
        .filter((row) => row && row.dir === 'OPEN' && row.url)
        .map((row) => String(row.url)));
      if (Array.isArray(rows)) urls.push(...rows);
    } catch (e) { /* 跨域 frame 忽略 */ }
  }
  for (let i = urls.length - 1; i >= 0; i--) {
    const identity = identityFromWsUrl(urls[i]);
    if (identity) return identity;
  }
  return null;
}

function applyLiveIdentity(slot, identity) {
  if (!slot || !identity) return false;
  slot.visitorUid = identity.visitorUid;
  slot.squareUid = identity.squareUid || '';
  slot.moonToken = identity.moonToken;
  slot.autoTranslateLang = identity.autoTranslateLang || '';
  slot.roomEnded = !!identity.roomEnded;
  slot.gotToken = true;
  return true;
}

function disconnectAction(reason, rateLimited, live) {
  if (live === 'ended') return 'ended';
  return reconnectPlan(reason, rateLimited);
}

function transientNet(err) {
  const msg = String((err && err.message) || err || '');
  return /ERR_CONNECTION_|ERR_NETWORK|ERR_INTERNET|ERR_TIMED_OUT|ERR_PROXY_|ETIMEDOUT|ECONNRESET|ECONNREFUSED|ECONNABORTED|EPIPE|ENOTFOUND|EAI_AGAIN|ENETUNREACH|EHOSTUNREACH|socket hang up|idle timeout|HTTP 请求超时|代理连接超时|Navigation timeout|TimeoutError/i.test(msg);
}

function sameIdentityReplay(recentDrops, replays) {
  return recentDrops >= 3 && replays < 5;
}

function shouldKeepIdentity(sawOpen, netError, recentDrops, replays) {
  if (sawOpen) return false;
  return replays < 8;
}

function rememberDrop(times, now) {
  for (let i = times.length - 1; i >= 0; i--) {
    if (now - times[i] >= 15000) times.splice(i, 1);
  }
  times.push(now);
}

function recentDropCount(times, now) {
  let kept = 0;
  for (let i = 0; i < times.length; i++) {
    if (now - times[i] < 12000) kept++;
  }
  return kept;
}

function noteSeatDrop(stop, now) {
  if (!stop) return 0;
  if (!Array.isArray(stop.drops)) stop.drops = [];
  const quietFor = stop.dropAt ? now - stop.dropAt : Infinity;
  if (!stop.waveCount || quietFor >= 12000) stop.waveCount = 0;
  stop.waveCount += 1;
  stop.dropAt = now;
  rememberDrop(stop.drops, now);
  return stop.waveCount;
}

async function waitDropWave(stop, shouldStop) {
  const start = Date.now();
  while (!shouldStop() && Date.now() - start < 6000) {
    const mark = stop.dropAt || 0;
    await sleep(300, shouldStop);
    if (shouldStop()) return;
    if ((stop.dropAt || 0) === mark && Date.now() - mark >= 1200) return;
  }
}

function closeSeatsGently(stop) {
  if (!stop) return Promise.resolve();
  if (stop.closing) return stop.closing;
  stop.flag = true;
  stop.closing = (async () => {
    let idle = 0;
    while (idle < 2) {
      const closers = Array.isArray(stop.closers) ? stop.closers.splice(0) : [];
      const browsers = Array.isArray(stop.browsers) ? stop.browsers.splice(0) : [];
      if (stop.browser && browsers.indexOf(stop.browser) < 0) browsers.push(stop.browser);
      stop.browser = null;
      if (!closers.length && !browsers.length) {
        idle += 1;
        await sleep(40);
        continue;
      }
      idle = 0;
      for (let i = 0; i < closers.length; i++) {
        try { closers[i](); } catch (e) {}
      }
      if (browsers.length) {
        await Promise.all(browsers.map((b) => Promise.race([
          Promise.resolve(b.close()).catch(() => {}),
          sleep(3500),
        ]).catch(() => {})));
      }
    }
  })();
  return stop.closing;
}

function noteRoomEnded(stop) {
  if (!stop || stop.ended) return;
  stop.ended = true;
  console.log('直播已结束，停止这个房间的心跳');
  closeSeatsGently(stop);
}

const roomLiveCache = new Map();
function readRoomLive(roomId, fresh) {
  const id = String(roomId || '');
  if (!/^\d{6,}$/.test(id)) return Promise.resolve('unknown');
  const hit = roomLiveCache.get(id);
  if (hit && hit.job) return hit.job;
  if (!fresh && hit && Date.now() - hit.at < 8000) return Promise.resolve(hit.state);
  const job = requestRoomLive(id).then((state) => {
    roomLiveCache.set(id, { at: Date.now(), state, job: null });
    return state;
  });
  roomLiveCache.set(id, { at: 0, state: 'unknown', job });
  return job;
}

function requestRoomLive(roomId) {
  const url = 'https://www.binance.com/bapi/square/v2/friendly/square-live/space/room-detail?contentId=' + roomId;
  const proxy = pickNextProxy();
  const headers = buildPublicBapiHeaders({
    referer: 'https://www.binance.com/zh-CN/square/audio?id=' + roomId,
  });
  return new Promise((resolve) => {
    let settled = false;
    const finish = (state) => {
      if (settled) return;
      settled = true;
      resolve(state);
    };
    let req;
    try {
      req = https.get(url, {
        headers,
        agent: proxy ? proxyAgentFor(proxy) : undefined,
        timeout: 8000,
      }, (res) => {
        const chunks = [];
        let size = 0;
        res.on('data', (chunk) => {
          size += chunk.length;
          if (size > 1000000) {
            req.destroy();
            finish('unknown');
            return;
          }
          chunks.push(chunk);
        });
        res.on('error', () => finish('unknown'));
        res.on('end', () => {
          if (res.statusCode !== 200) {
            finish('unknown');
            return;
          }
          try {
            const text = decodeHttpBodyBuffer(
              Buffer.concat(chunks),
              res.headers && res.headers['content-encoding'],
            );
            finish(classifyRoomLive(JSON.parse(text)));
          } catch (e) {
            finish('unknown');
          }
        });
      });
    } catch (e) {
      finish('unknown');
      return;
    }
    req.on('error', () => finish('unknown'));
    req.on('timeout', () => {
      finish('unknown');
      req.destroy();
    });
  });
}

function watchRoomEnd(roomId, onEnded) {
  let timer = null;
  let first = null;
  let pending = null;
  const tick = () => {
    if (pending) return;
    pending = readRoomLive(roomId).then((state) => {
      if (state === 'ended') onEnded();
    }).catch(() => {}).finally(() => { pending = null; });
  };
  timer = setInterval(tick, 10000);
  if (typeof timer.unref === 'function') timer.unref();
  first = setTimeout(tick, 5000);
  if (typeof first.unref === 'function') first.unref();
  return () => {
    clearInterval(timer);
    clearTimeout(first);
  };
}

function parseThreadsSpec(text, fallback) {
  const parts = String(text == null ? '' : text).trim().split(/\s+/).filter(Boolean);
  const count = parseInt(parts[0], 10);
  const stamp = parts.length > 1 ? parts[1] : '';
  const rawMint = parts.length > 2 ? parseInt(parts[2], 10) : 0;
  const mint = Number.isInteger(rawMint) && rawMint >= 1 && rawMint <= MINT_CONCURRENCY_CAP ? rawMint : 0;
  if (!Number.isInteger(count) || count < 1 || count > MAX_THREADS) return { count: fallback, stamp, mint };
  return { count, stamp, mint };
}

// ==================== 断线重连指数退避（对齐母项目 liveRoomClient.js，防网络波动群发踩踏） ====================

function computeReconnectBackoffMs(attempt, rateLimited = false) {
  const step = Math.max(1, Math.floor(Number(attempt) || 1));
  if (rateLimited) {
    // 429 / 015002 频控退避：首轮 ~12-16s，最高退避至 60-75s（对齐母项目 rate-limit cooldown）
    return Math.min(60000, Math.round(12000 * Math.pow(1.7, Math.min(step - 1, 4))))
      + Math.floor(Math.random() * 4000);
  }
  return Math.min(60000, 1500 * Math.pow(2, Math.min(step - 1, 5)))
    + Math.floor(Math.random() * 800);
}

function sharedLaneShouldDefer(sharedLane, threadId) {
  return !!sharedLane && threadId !== 1;
}

function browserGone(err) {
  const msg = String((err && err.message) || err || '');
  return /Failed to open a new tab|Target closed|Connection closed|Browser has disconnected|Session closed|Protocol error.*closed/i.test(msg);
}

function poolWorkerProfileDir(index) {
  ensureRuntimeDir();
  if (TASK_KEY) return path.join(RUNTIME_DIR, '.chrome-profile-mint-' + TASK_KEY + '-' + index);
  return path.join(RUNTIME_DIR, '.chrome-profile-mint-' + index);
}

function isThreadProfileName(name) {
  if (TASK_KEY) {
    const prefix = '.chrome-profile-task-' + TASK_KEY + '-';
    return name.startsWith(prefix) && /^\d+$/.test(name.slice(prefix.length));
  }
  return /^\.chrome-profile-\d+$/.test(name);
}

function isMintProfileName(name) {
  if (TASK_KEY) {
    const base = '.chrome-profile-mint-' + TASK_KEY;
    if (name === base) return true;
    const prefix = base + '-';
    return name.startsWith(prefix) && /^\d+$/.test(name.slice(prefix.length));
  }
  return name === '.chrome-profile-mint' || /^\.chrome-profile-mint-\d+$/.test(name);
}

function isTokenFileName(name) {
  if (TASK_KEY) {
    const exact = 'live_token_response.task-' + TASK_KEY + '.json';
    if (name === exact) return true;
    const prefix = 'live_token_response.task-' + TASK_KEY + '.';
    return name.startsWith(prefix) && /^\d+\.json$/.test(name.slice(prefix.length));
  }
  return /^live_token_response\.\d+\.json$/.test(name);
}

const PROFILE_KEEP_ROOT = new Set(['Local State', 'Default']);
const PROFILE_KEEP_DEFAULT = new Set([
  'Network', 'Local Storage', 'IndexedDB', 'Preferences', 'Secure Preferences',
]);
const PROFILE_KEEP_NETWORK = new Set(['Cookies', 'Cookies-journal']);

function removeDir(dir) {
  try {
    fs.rmSync(dir, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 });
  } catch (e) {
    return false;
  }
  return !fs.existsSync(dir);
}

function removeChildren(dir, keep) {
  if (!fs.existsSync(dir)) return;
  let entries = [];
  try {
    entries = fs.readdirSync(dir, { withFileTypes: true });
  } catch (e) {
    return;
  }
  for (const ent of entries) {
    if (keep.has(ent.name)) continue;
    removeDir(path.join(dir, ent.name));
  }
}

function pruneProfile(dir) {
  if (!fs.existsSync(dir)) return;
  pruneChromeCaches(dir);
  removeChildren(dir, PROFILE_KEEP_ROOT);
  removeChildren(path.join(dir, 'Default'), PROFILE_KEEP_DEFAULT);
  removeChildren(path.join(dir, 'Default', 'Network'), PROFILE_KEEP_NETWORK);
}

function removeDirLater(dir) {
  return new Promise((resolve) => {
    fs.rm(dir, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 }, () => resolve());
  });
}

function removeDirsMatching(predicate) {
  ensureRuntimeDir();
  let names = [];
  try {
    names = fs.readdirSync(RUNTIME_DIR);
  } catch (e) {
    return true;
  }
  let ok = true;
  for (const name of names) {
    if (!predicate(name)) continue;
    if (!removeDir(path.join(RUNTIME_DIR, name))) {
      console.error('旧配置 ' + name + ' 仍被占用, 请先关掉残留的 Chrome。');
      ok = false;
    }
  }
  return ok;
}

const COPIED_IDENTITY_DIRS = [
  'Local Storage', 'Session Storage', 'IndexedDB', 'Service Worker',
  'SharedStorage', 'Shared Storage', 'WebStorage', 'Storage', 'File System', 'databases',
];

function stripCopiedIdentity(dir) {
  const root = path.join(dir, 'Default');
  for (const name of COPIED_IDENTITY_DIRS) removeDir(path.join(root, name));
}

function threadProfileDir(index) {
  ensureRuntimeDir();
  if (TASK_KEY) return path.join(RUNTIME_DIR, '.chrome-profile-task-' + TASK_KEY + '-' + index);
  return path.join(RUNTIME_DIR, '.chrome-profile-' + index);
}

function tokenPath(index, threads) {
  ensureRuntimeDir();
  if (TASK_KEY) {
    return threads === 1
      ? path.join(RUNTIME_DIR, 'live_token_response.task-' + TASK_KEY + '.json')
      : path.join(RUNTIME_DIR, 'live_token_response.task-' + TASK_KEY + '.' + index + '.json');
  }
  return threads === 1
    ? path.join(RUNTIME_DIR, 'live_token_response.json')
    : path.join(RUNTIME_DIR, 'live_token_response.' + index + '.json');
}

function seedProfile(src, dest) {
  if (fs.existsSync(path.join(dest, 'Local State'))) return;
  fs.mkdirSync(dest, { recursive: true });
  if (!fs.existsSync(src)) return;
  const copyDir = (from, to) => {
    fs.mkdirSync(to, { recursive: true });
    let entries = [];
    try {
      entries = fs.readdirSync(from, { withFileTypes: true });
    } catch (e) {
      return;
    }
    for (const ent of entries) {
      if (SKIP_COPY_DIRS.has(ent.name) || SKIP_COPY_FILES.has(ent.name)) continue;
      const s = path.join(from, ent.name);
      const d = path.join(to, ent.name);
      try {
        if (ent.isDirectory()) copyDir(s, d);
        else if (ent.isFile()) fs.copyFileSync(s, d);
      } catch (e) { /* ignore locked */ }
    }
  };
  copyDir(src, dest);
}

function ensureTaskProfile() {
  if (!TASK_KEY) return;
  if (fs.existsSync(path.join(BASE_PROFILE_DIR, 'Local State'))) return;
  seedProfile(SHARED_PROFILE_DIR, BASE_PROFILE_DIR);
}

let cleanedUp = false;
function cleanupAfterRun(opts) {
  if (cleanedUp) return;
  cleanedUp = true;
  removeDirsMatching((name) => isMintProfileName(name) || isThreadProfileName(name) || isTokenFileName(name));
  if (!TASK_KEY && (!opts || opts.threads === 1)) {
    removeDir(path.join(RUNTIME_DIR, 'live_token_response.json'));
  }
  pruneProfile(BASE_PROFILE_DIR);
  console.log(TASK_KEY
    ? '已清掉这个直播间的缓存和 token 文件, 只保留它自己的验证 cookie。'
    : '已清掉本次运行的缓存和 token 文件, 只保留验证 cookie。');
}

function installedChromeVersion() {
  return readChromeVersion(resolveChrome()) || '140.0.7339.185';
}

function randomUserAgents(count) {
  return takeUserAgents(count, installedChromeVersion());
}

const WS_HOOK = `
(() => {
  if (window.__wsHooked) return;
  window.__wsHooked = true;
  window.__wsLog = [];
  window.__wsPackets = [];
  const NativeWS = window.WebSocket;
  function push(rec) {
    try { window.__wsLog.push(rec); if (window.__wsLog.length > 5000) window.__wsLog.splice(0, 1000); } catch (e) {}
  }
  function describe(data) {
    if (typeof data === 'string') return data;
    if (data instanceof ArrayBuffer) return 'ArrayBuffer(' + data.byteLength + 'B)';
    if (data && data.byteLength != null) return 'Binary(' + data.byteLength + 'B)';
    return '';
  }
  function storeSend(url, data) {
    try {
      if (!url || String(url).indexOf('square-im') < 0) return;
      let opcode = 1;
      let payload = '';
      if (typeof data === 'string') {
        if (data.length > 8000) return;
        payload = data;
      } else {
        let bytes = null;
        if (data instanceof ArrayBuffer) bytes = new Uint8Array(data);
        else if (data && data.buffer && data.byteLength != null) {
          bytes = new Uint8Array(data.buffer, data.byteOffset || 0, data.byteLength);
        }
        if (!bytes || bytes.length > 8000) return;
        let bin = '';
        for (let i = 0; i < bytes.length; i++) bin += String.fromCharCode(bytes[i]);
        opcode = 2;
        payload = btoa(bin);
      }
      window.__wsPackets.push({ dir: 'SEND', url: String(url), opcode: opcode, payload: payload, t: Date.now() });
      if (window.__wsPackets.length > 12) window.__wsPackets.splice(0, window.__wsPackets.length - 12);
    } catch (e) {}
  }
  const origSend = NativeWS.prototype.send;
  NativeWS.prototype.send = function (data) {
    try {
      if (this.__url && this.__url.indexOf('square-im') >= 0) {
        storeSend(this.__url, data);
        push({ dir: 'SEND', url: this.__url, t: Date.now(), data: describe(data).slice(0, 300) });
      }
    } catch (e) {}
    return origSend.apply(this, arguments);
  };
  const WSMock = function (url, protocols) {
    const inst = protocols ? new NativeWS(url, protocols) : new NativeWS(url);
    inst.__url = String(url);
    if (String(url).indexOf('square-im') >= 0) {
      push({ dir: 'OPEN', url: String(url), t: Date.now() });
      window.__wsPackets.push({ dir: 'OPEN', url: String(url), protocols: protocols || '', t: Date.now() });
      inst.addEventListener('open', function () { push({ dir: 'WS_OPEN', url: inst.__url, t: Date.now() }); });
      inst.addEventListener('close', function (e) { push({ dir: 'WS_CLOSE', url: inst.__url, code: e.code, reason: e.reason, t: Date.now() }); });
      inst.addEventListener('error', function () { push({ dir: 'WS_ERROR', url: inst.__url, t: Date.now() }); });
      const origAdd = inst.addEventListener;
      inst.addEventListener = function (type, fn, opts) {
        if (type === 'message' && !inst.__msgHooked) {
          inst.__msgHooked = true;
          origAdd.call(inst, 'message', function (ev) {
            try {
              push({ dir: 'RECV', url: inst.__url, t: Date.now(), data: describe(ev && ev.data).slice(0, 300) });
            } catch (e) {}
          });
        }
        return origAdd.call(this, type, fn, opts);
      };
      try {
        const desc = Object.getOwnPropertyDescriptor(NativeWS.prototype, 'onmessage');
        if (desc && desc.set) {
          Object.defineProperty(inst, 'onmessage', {
            configurable: true,
            enumerable: desc.enumerable,
            get: function () { return inst.__onmessage || null; },
            set: function (fn) {
              inst.__onmessage = fn;
              desc.set.call(inst, fn ? function (ev) {
                try {
                  push({ dir: 'RECV', url: inst.__url, t: Date.now(), data: describe(ev && ev.data).slice(0, 300) });
                } catch (e) {}
                return fn.apply(this, arguments);
              } : fn);
            },
          });
        }
      } catch (e) {}
    }
    return inst;
  };
  WSMock.prototype = NativeWS.prototype;
  Object.setPrototypeOf(WSMock, NativeWS);
  WSMock.CONNECTING = 0; WSMock.OPEN = 1; WSMock.CLOSING = 2; WSMock.CLOSED = 3;
  window.WebSocket = WSMock;
})();
`;

const MEDIA_HOOK = `
(() => {
  if (window.__mediaSlim) return;
  window.__mediaSlim = true;
  function slimSdp(sdp) {
    return String(sdp)
      .replace(/a=sendrecv/g, 'a=inactive')
      .replace(/a=recvonly/g, 'a=inactive')
      .replace(/a=sendonly/g, 'a=inactive');
  }
  const Orig = window.RTCPeerConnection;
  if (Orig) {
    function SlimPC(config, constraints) {
      const pc = new Orig(config, constraints);
      const origSetRemote = pc.setRemoteDescription.bind(pc);
      const origSetLocal = pc.setLocalDescription.bind(pc);
      function wrap(orig, desc) {
        if (desc && desc.type && typeof desc.sdp === 'string') {
          return orig(new RTCSessionDescription({ type: desc.type, sdp: slimSdp(desc.sdp) }));
        }
        return orig(desc);
      }
      pc.setRemoteDescription = function (desc) { return wrap(origSetRemote, desc); };
      pc.setLocalDescription = function (desc) { return wrap(origSetLocal, desc); };
      return pc;
    }
    SlimPC.prototype = Orig.prototype;
    try { Object.setPrototypeOf(SlimPC, Orig); } catch (e) {}
    window.RTCPeerConnection = SlimPC;
  }
  try {
    if (navigator.mediaDevices) navigator.mediaDevices.getUserMedia = function () {
      return Promise.reject(new DOMException('blocked', 'NotAllowedError'));
    };
  } catch (e) {}
})();
`;

const AUTO_JOIN_HOOK = `
(() => {
  if (window.__autoJoinArmed) return;
  window.__autoJoinArmed = true;
  window.__autoJoinBootAt = Date.now();
  window.__autoJoinClickedAt = 0;
  function isHydrated(el) {
    try {
      const keys = Object.keys(el);
      for (let i = 0; i < keys.length; i++) {
        if (keys[i].indexOf('__react') === 0) return true;
      }
    } catch (e) {}
    return Date.now() - window.__autoJoinBootAt >= 1400;
  }
  function tryClick() {
    if (window.__wsPackets && window.__wsPackets.length > 0) return;
    if (window.__autoJoinClickedAt && Date.now() - window.__autoJoinClickedAt < 900) return;
    const btns = document.querySelectorAll('button');
    for (let i = 0; i < btns.length; i++) {
      const b = btns[i];
      if (b.disabled) continue;
      const t = (b.textContent || '').trim();
      if (t === '加入' || t === 'Join') {
        if (!isHydrated(b)) return;
        window.__autoJoinClickedAt = Date.now();
        try { b.click(); } catch (e) {}
        return;
      }
    }
  }
  const start = () => {
    tryClick();
    try {
      const obs = new MutationObserver(() => tryClick());
      obs.observe(document.documentElement || document, { childList: true, subtree: true });
    } catch (e) {}
    setInterval(tryClick, 220);
  };
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', start, { once: true });
  } else {
    start();
  }
})();
`;

// 进程内前端静态 JS 包内存缓存：首个无痕上下文下载后缓存在 Node 内存，后续 500+ 无痕上下文 0.1ms 直接秒回
const STATIC_JS_CACHE_MAX_BYTES = 128 * 1024 * 1024;
const STATIC_JS_ITEM_MAX_BYTES = 6 * 1024 * 1024;
const staticJsCache = new Map();
let staticJsCacheBytes = 0;

function isCacheableStaticJs(url) {
  const s = String(url || '');
  if (!s) return false;
  if (/awswaf|captcha|challenge|token\.awswaf|bntrace|sa\.gif/i.test(s)) return false;
  if (/^https:\/\/[a-z0-9.-]+\.bnbstatic\.com\/.*\.m?js(?:\?.*)?$/i.test(s)) return true;
  if (/^https:\/\/www\.binance\.com\/.*\/static\/(?:chunks|js)\/.*\.m?js(?:\?.*)?$/i.test(s)) return true;
  return false;
}

const DESKTOP_VIEWPORTS = [
  [1920, 1080], [2560, 1440], [1536, 864], [1440, 900], [1680, 1050],
  [1366, 768], [1600, 900], [1280, 720], [1920, 1200], [2048, 1152],
];
const DESKTOP_WEBGL_RENDERERS = [
  ['Google Inc. (NVIDIA)', 'ANGLE (NVIDIA, NVIDIA GeForce RTX 3060 Direct3D11 vs_5_0 ps_5_0, D3D11)'],
  ['Google Inc. (NVIDIA)', 'ANGLE (NVIDIA, NVIDIA GeForce RTX 4060 Direct3D11 vs_5_0 ps_5_0, D3D11)'],
  ['Google Inc. (NVIDIA)', 'ANGLE (NVIDIA, NVIDIA GeForce GTX 1660 SUPER Direct3D11 vs_5_0 ps_5_0, D3D11)'],
  ['Google Inc. (NVIDIA)', 'ANGLE (NVIDIA, NVIDIA GeForce RTX 3070 Direct3D11 vs_5_0 ps_5_0, D3D11)'],
  ['Google Inc. (Intel)', 'ANGLE (Intel, Intel(R) Iris(R) Xe Graphics Direct3D11 vs_5_0 ps_5_0, D3D11)'],
  ['Google Inc. (Intel)', 'ANGLE (Intel, Intel(R) UHD Graphics 770 Direct3D11 vs_5_0 ps_5_0, D3D11)'],
  ['Google Inc. (AMD)', 'ANGLE (AMD, AMD Radeon RX 6600 Direct3D11 vs_5_0 ps_5_0, D3D11)'],
  ['Google Inc. (AMD)', 'ANGLE (AMD, AMD Radeon(TM) Graphics Direct3D11 vs_5_0 ps_5_0, D3D11)'],
];
const DESKTOP_CORES = [4, 8, 8, 12, 16, 16, 24];
const DESKTOP_MEMORIES = [8, 8, 16, 16, 32];
const DESKTOP_DPRS = [1, 1.25, 1.5, 2];

function pickVisitorFingerprintProfile(seedHint = 0, rawRand = crypto.randomBytes(4).readUInt32LE(0)) {
  // JS 按位异或 ^ 会转为有符号 int32（约 50% 概率为负数），必须 >>> 0 转回无符号 uint32 再取模
  const rand = ((Number(rawRand) >>> 0) ^ ((Number(seedHint) || 0) >>> 0)) >>> 0;
  const [vw, vh] = DESKTOP_VIEWPORTS[rand % DESKTOP_VIEWPORTS.length];
  const [glVendor, glRenderer] = DESKTOP_WEBGL_RENDERERS[(rand >>> 4) % DESKTOP_WEBGL_RENDERERS.length];
  const cores = DESKTOP_CORES[(rand >>> 8) % DESKTOP_CORES.length];
  const mem = DESKTOP_MEMORIES[(rand >>> 12) % DESKTOP_MEMORIES.length];
  const dpr = DESKTOP_DPRS[(rand >>> 16) % DESKTOP_DPRS.length];
  return { rand, vw, vh, glVendor, glRenderer, cores, mem, dpr };
}

/**
 * 为每个无痕领票上下文注入独立桌面硬件指纹熵（分辨率、DPR、CPU/内存、Canvas 微噪点、WebGL 显卡型号），
 * 确保前端反作弊生成的 fvideo-id / device-info 各不相同，避免多游客因同质硬件哈希被榜单防刷折算。
 */
async function applyVisitorFingerprintEntropy(page, seedHint = 0) {
  const { rand, vw, vh, glVendor, glRenderer, cores, mem, dpr } = pickVisitorFingerprintProfile(seedHint);
  await page.setViewport({ width: vw, height: vh, deviceScaleFactor: dpr }).catch(() => {});
  await page.evaluateOnNewDocument((w, h, ratio, s, hc, dm, vendor, renderer) => {
    try {
      Object.defineProperty(window.screen, 'width', { get: () => w });
      Object.defineProperty(window.screen, 'height', { get: () => h });
      Object.defineProperty(window.screen, 'availWidth', { get: () => w });
      Object.defineProperty(window.screen, 'availHeight', { get: () => Math.max(400, h - 40) });
      Object.defineProperty(window, 'devicePixelRatio', { get: () => ratio });
      Object.defineProperty(navigator, 'hardwareConcurrency', { get: () => hc });
      Object.defineProperty(navigator, 'deviceMemory', { get: () => dm });
      const origToDataURL = HTMLCanvasElement.prototype.toDataURL;
      HTMLCanvasElement.prototype.toDataURL = function patchedToDataURL() {
        try {
          const ctx = this.getContext && this.getContext('2d');
          if (ctx) {
            ctx.save();
            ctx.fillStyle = 'rgba(' + (s & 255) + ',' + ((s >> 8) & 255) + ',' + ((s >> 16) & 255) + ',0.01)';
            ctx.fillRect(0, 0, 1, 1);
            ctx.restore();
          }
        } catch (e) {}
        return origToDataURL.apply(this, arguments);
      };
      const patchWebgl = (Proto) => {
        if (!Proto || !Proto.getParameter) return;
        const origGetParam = Proto.getParameter;
        Proto.getParameter = function patchedGetParameter(param) {
          if (param === 37445) return vendor;
          if (param === 37446) return renderer;
          return origGetParam.apply(this, arguments);
        };
      };
      if (typeof WebGLRenderingContext !== 'undefined') patchWebgl(WebGLRenderingContext.prototype);
      if (typeof WebGL2RenderingContext !== 'undefined') patchWebgl(WebGL2RenderingContext.prototype);
    } catch (e) {}
  }, vw, vh, dpr, rand, cores, mem, glVendor, glRenderer).catch(() => {});
}

function rememberStaticJs(url, contentType, buf) {
  if (!buf || !buf.length || buf.length > STATIC_JS_ITEM_MAX_BYTES) return;
  if (staticJsCache.has(url)) return;
  while (staticJsCacheBytes + buf.length > STATIC_JS_CACHE_MAX_BYTES && staticJsCache.size > 0) {
    const oldestKey = staticJsCache.keys().next().value;
    const oldest = staticJsCache.get(oldestKey);
    staticJsCache.delete(oldestKey);
    if (oldest) staticJsCacheBytes = Math.max(0, staticJsCacheBytes - oldest.body.length);
  }
  staticJsCache.set(url, {
    contentType: contentType || 'application/javascript; charset=utf-8',
    body: buf,
  });
  staticJsCacheBytes += buf.length;
}

function shouldBlockRequest(req, headed) {
  const type = req.resourceType();
  const url = req.url();
  if (type === 'media' || type === 'font' || type === 'texttrack') return true;
  if (!headed && (type === 'image' || type === 'imageset')) return true;
  if (type === 'websocket') return url.indexOf('square-im') < 0;
  if (TELEMETRY_URL.test(url)) return true;
  if (type === 'script' || type === 'document' || type === 'stylesheet') return false;
  return STREAM_URL.test(url);
}

async function limitTraffic(page, headed) {
  await page.setBypassServiceWorker(true);
  await page.setRequestInterception(true);
  page.on('request', (req) => {
    let block = false;
    try {
      block = shouldBlockRequest(req, headed);
    } catch (e) {
      block = false;
    }
    const done = block ? req.abort('blockedbyclient') : req.continue();
    done.catch(() => {});
  });
}

/**
 * 极速领票专用请求加速层：
 * 1) 静态 JS 命中 Node 内存缓存时 0.1ms 原地秒回（附带完整 CORS 头）
 * 2) 无头模式下对 CSS 返回 200 空样式（免下载与重排，且不触发 Webpack chunk link.onerror）
 * 3) 首次见到静态 JS 200 响应时自动收入内存缓存
 */
async function attachFastMintTraffic(page, headed) {
  await page.setBypassServiceWorker(true);
  await page.setRequestInterception(true);
  page.on('request', (req) => {
    try {
      if (typeof req.isInterceptResolutionHandled === 'function' && req.isInterceptResolutionHandled()) return;
      const type = req.resourceType();
      const url = req.url();
      const method = req.method();

      // 数据包模式领票页只需捕获 HTTP room-detail-with-token / live-token：
      // 必须拦截网页自身的 square-im WebSocket，避免有头或延迟关页时与 Node 常驻连接同身份双连互踢(2002)
      if (type === 'websocket') {
        req.abort('blockedbyclient').catch(() => {});
        return;
      }

      if (shouldBlockRequest(req, headed)) {
        req.abort('blockedbyclient').catch(() => {});
        return;
      }

      if (!headed && (type === 'stylesheet' || /\.css(?:\?|$)/i.test(url))) {
        req.respond({
          status: 200,
          contentType: 'text/css; charset=utf-8',
          headers: {
            'access-control-allow-origin': '*',
            'cache-control': 'public, max-age=86400',
          },
          body: '',
        }).catch(() => {});
        return;
      }

      if (method === 'GET' && (type === 'script' || isCacheableStaticJs(url))) {
        const hit = staticJsCache.get(url);
        if (hit) {
          const reqHeaders = (typeof req.headers === 'function' && req.headers()) || {};
          const reqOrigin = reqHeaders.origin || '';
          const respHeaders = reqOrigin
            ? {
                'access-control-allow-origin': reqOrigin,
                'access-control-allow-credentials': 'true',
                'timing-allow-origin': '*',
                'cache-control': 'public, max-age=86400',
              }
            : {
                'access-control-allow-origin': '*',
                'timing-allow-origin': '*',
                'cache-control': 'public, max-age=86400',
              };
          req.respond({
            status: 200,
            contentType: hit.contentType,
            headers: respHeaders,
            body: hit.body,
          }).catch(() => {});
          return;
        }
      }

      req.continue().catch(() => {});
    } catch (e) {
      try { req.continue().catch(() => {}); } catch (err) {}
    }
  });

  page.on('response', (resp) => {
    try {
      if (resp.status() !== 200) return;
      const req = resp.request();
      if (req.method() !== 'GET') return;
      const url = resp.url();
      if (!isCacheableStaticJs(url) || staticJsCache.has(url)) return;
      const headers = resp.headers() || {};
      const ct = headers['content-type'] || 'application/javascript; charset=utf-8';
      resp.buffer().then((buf) => {
        rememberStaticJs(url, ct, buf);
      }).catch(() => {});
    } catch (e) {}
  });
}

function inspectSquarePageDom() {
  const title = document.title || '';
  const bodyText = document.body ? (document.body.innerText || '') : '';
  const pathText = (typeof location !== 'undefined' && location.pathname) ? location.pathname : '';
  const hostText = (typeof location !== 'undefined' && location.hostname) ? location.hostname : '';
  const regionBlocked =
    hostText.endsWith('binance.us') ||
    /restrict-country|region-restrict/i.test(pathText) ||
    /service suspended for restricted countries|unable to provide services to users in|无法为您所在地区提供服务|您所在的国家或地区无法使用/i.test(bodyText);
  const hasAppRoot = !!document.getElementById('__APP') || !!document.getElementById('__next');
  const hasWafInterstitial =
    typeof window !== 'undefined' &&
    Boolean(window.gokuProps || window.awsWafCookieDomainList) &&
    !hasAppRoot;
  const hasChallenge =
    hasWafInterstitial ||
    !!document.getElementById('challenge-container') ||
    !!document.getElementById('captcha-container') ||
    !!document.getElementById('amzn-captcha-verify-button') ||
    !!document.querySelector('awswaf-captcha, [id*="amzn-captcha"], iframe[src*="captcha"]') ||
    /human verification|安全验证|verify you are human/i.test(title);
  const hasJoinBtn = Array.prototype.slice
    .call(document.querySelectorAll('button'))
    .some((b) => {
      if (b.disabled) return false;
      const t = (b.textContent || '').trim();
      return t === '加入' || t === 'Join';
    });
  return {
    regionBlocked,
    hasChallenge,
    hasApp: !regionBlocked && !hasChallenge && (
      hasJoinBtn ||
      /广场|square|audio live/i.test(title) ||
      bodyText.indexOf('次收听') >= 0 ||
      bodyText.indexOf('正在收听') >= 0 ||
      /\blistening\b/i.test(bodyText)
    ),
  };
}

async function findJoinButton(page) {
  const handle = await page.evaluateHandle(() => {
    const els = Array.prototype.slice.call(document.querySelectorAll('button'));
    return els.find((b) => {
      if (b.disabled) return false;
      const t = (b.textContent || '').trim();
      return t === '加入' || t === 'Join';
    }) || null;
  });
  const el = handle.asElement();
  if (!el) {
    try { await handle.dispose(); } catch (e) {}
    return null;
  }
  return el;
}

async function clickJoin(page, log) {
  const btn = await findJoinButton(page);
  if (!btn) return false;
  try {
    log('点击「加入」进入直播间');
    await btn.click();
    return true;
  } catch (e) {
    log('点击「加入」失败: ' + e.message);
    return false;
  } finally {
    try { await btn.dispose(); } catch (e) {}
  }
}

let onStatus = null;

function emitStatus(snap) {
  const msg = {
    type: 'status',
    at: Date.now(),
    threadId: snap.threadId,
    phase: snap.phase,
    visitorUid: snap.visitorUid || '',
    squareUid: snap.squareUid || '',
    joined: !!snap.joined,
    headed: !!snap.headed,
    ua: snap.ua || '',
    reconnects: snap.reconnects || 0,
    ws: snap.ws || null,
    message: String(snap.message || '').slice(0, 200),
  };
  if (parentPort) parentPort.postMessage(msg);
  else if (onStatus) onStatus(msg);
}

// ==================== 浏览器启动与 WAF 种子 Cookie 提取 ====================

let launchTail = Promise.resolve();
function launchBrowser(profileDir, headed, extraArgs = []) {
  const run = launchTail.then(() => openBrowser(profileDir, headed, extraArgs));
  launchTail = run.then(() => {}, () => {});
  return run;
}

function openBrowser(profileDir, headed, extraArgs = []) {
  const executablePath = resolveChrome();
  const childProcess = require('child_process');
  const originalSpawn = childProcess.spawn;
  if (headed && process.platform === 'win32') {
    childProcess.spawn = function spawnVisible(command, args, options) {
      const next = options && options.windowsHide
        ? Object.assign({}, options, { windowsHide: false })
        : options;
      return originalSpawn.call(this, command, args, next);
    };
  }
  try {
    return puppeteer.launch({
      headless: headed ? false : true,
      ...(executablePath ? { executablePath } : {}),
      defaultViewport: headed ? null : { width: 960, height: 600 },
      userDataDir: profileDir,
      args: [
        ...LAUNCH_ARGS,
        ...(Array.isArray(extraArgs) ? extraArgs : []),
        ...(headed ? ['--window-position=80,60', '--window-size=1100,760'] : [
          '--disable-gpu',
          '--disable-software-rasterizer',
          '--blink-settings=imagesEnabled=false',
        ]),
      ],
    }).finally(() => {
      childProcess.spawn = originalSpawn;
    });
  } catch (e) {
    childProcess.spawn = originalSpawn;
    throw e;
  }
}

async function launchBrowserWhenFree(profileDir, headed, wait, shouldStop, extraArgs = []) {
  let last = null;
  for (let attempt = 1; attempt <= 6; attempt++) {
    if (shouldStop && shouldStop()) return null;
    try {
      const browser = await launchBrowser(profileDir, headed, extraArgs);
      if (shouldStop && shouldStop()) {
        try {
          await Promise.race([
            Promise.resolve(browser.close()).catch(() => {}),
            sleep(4000),
          ]);
        } catch (err) {}
        return null;
      }
      return browser;
    } catch (e) {
      last = e;
      const msg = String((e && e.message) || e);
      const locked = /already running|Singleton|in use|Failed to launch|profile/i.test(msg);
      if (!locked || attempt === 6) throw e;
      if (wait) await wait(500 * attempt);
    }
  }
  throw last;
}

async function revealBrowserWindow(page) {
  if (!page) return;
  try {
    const client = await page.createCDPSession();
    try {
      const { windowId } = await client.send('Browser.getWindowForTarget');
      await client.send('Browser.setWindowBounds', {
        windowId,
        bounds: { windowState: 'normal', left: 80, top: 60, width: 1100, height: 760 },
      });
    } finally {
      try { await client.detach(); } catch (e) {}
    }
  } catch (e) { /* ignore */ }
  try { await page.bringToFront(); } catch (e) {}
}

function sanitizeKeepCookies(rawCookies) {
  const out = [];
  for (const c of (rawCookies || [])) {
    if (!c || !c.name || !c.value) continue;
    if (!KEEP_COOKIES.has(c.name)) continue;
    if (!String(c.domain || '').includes('binance.com')) continue;
    const item = {
      name: c.name,
      value: c.value,
      domain: c.domain || '.binance.com',
      path: c.path || '/',
      secure: c.secure !== false,
      httpOnly: !!c.httpOnly,
    };
    if (c.sameSite === 'None' || c.sameSite === 'Strict' || c.sameSite === 'Lax') {
      item.sameSite = c.sameSite;
    }
    if (Number.isFinite(c.expires) && c.expires > 0) item.expires = c.expires;
    out.push(item);
  }
  return out;
}

function sanitizeAllBinanceCookies(rawCookies) {
  const out = [];
  for (const c of (rawCookies || [])) {
    if (!c || !c.name || !c.value) continue;
    if (!String(c.domain || '').includes('binance.com')) continue;
    const item = {
      name: c.name,
      value: c.value,
      domain: c.domain || '.binance.com',
      path: c.path || '/',
      secure: c.secure !== false,
      httpOnly: !!c.httpOnly,
    };
    if (c.sameSite === 'None' || c.sameSite === 'Strict' || c.sameSite === 'Lax') {
      item.sameSite = c.sameSite;
    }
    if (Number.isFinite(c.expires) && c.expires > 0) item.expires = c.expires;
    out.push(item);
  }
  return out;
}

async function readProfileCookiesSnapshot(profileDir, stop) {
  if (!fs.existsSync(path.join(profileDir, 'Local State')) && !fs.existsSync(path.join(profileDir, 'Default'))) {
    return { keep: [], all: [] };
  }
  const browser = await launchBrowserWhenFree(
    profileDir,
    false,
    (ms) => sleep(ms, () => stop && stop.flag),
    () => !!(stop && stop.flag),
  );
  if (!browser) return { keep: [], all: [] };
  let client = null;
  try {
    const pages = await browser.pages();
    const page = pages[0] || await browser.newPage();
    client = await page.createCDPSession();
    const { cookies } = await client.send('Network.getAllCookies');
    return {
      keep: sanitizeKeepCookies(cookies),
      all: sanitizeAllBinanceCookies(cookies),
    };
  } catch (e) {
    return { keep: [], all: [] };
  } finally {
    if (client) {
      try { await client.detach(); } catch (e) {}
    }
    try { await browser.close(); } catch (e) {}
  }
}

async function injectCookiesViaCdp(page, cookies) {
  if (!page || !Array.isArray(cookies) || !cookies.length) return;
  let client = null;
  try {
    client = await page.createCDPSession();
    await client.send('Network.setCookies', { cookies });
  } catch (e) {
    try { await page.setCookie(...cookies); } catch (err) {}
  } finally {
    if (client) {
      try { await client.detach(); } catch (e) {}
    }
  }
}

async function readBinanceCookieHeader(page) {
  let client = null;
  try {
    client = await page.createCDPSession();
    const { cookies } = await client.send('Network.getAllCookies');
    return (cookies || [])
      .filter((c) => String(c.domain || '').includes('binance.com'))
      .map((c) => c.name + '=' + c.value)
      .join('; ');
  } catch (e) {
    try {
      const cookies = await page.cookies('https://www.binance.com');
      return cookies.map((c) => c.name + '=' + c.value).join('; ');
    } catch (err) {
      return '';
    }
  } finally {
    if (client) {
      try { await client.detach(); } catch (err) {}
    }
  }
}

// ==================== 传统浏览器常驻模式（--packet 未启用时兼容保留） ====================

async function runSession(opts) {
  const {
    threadId,
    pageUrl,
    profileDir,
    outFile,
    durationS,
    logFrames,
  } = opts;
  let headed = opts.headed;
  const tag = `[线程${threadId}]`;
  const log = (...a) => console.log(tag, ...a);
  const logErr = (...a) => console.error(tag, ...a);
  const wait = (ms) => sleep(ms, () => stop);

  let identity = null;
  let joinCaptured = false;
  let stop = false;
  let roomEnded = false;
  let reconnects = 0;
  const session = { browser: null };
  const snap = {
    threadId,
    phase: 'starting',
    visitorUid: '',
    squareUid: '',
    joined: false,
    headed: !!opts.headed,
    ua: opts.ua && opts.ua.full ? opts.ua.full : '',
    reconnects: 0,
    ws: null,
    message: '正在启动',
    _key: '',
  };
  function publish(patch) {
    if (patch) Object.assign(snap, patch);
    snap.headed = !!headed;
    snap.reconnects = reconnects;
    snap.joined = !!joinCaptured;
    const idle = snap.ws ? snap.ws.idleMs : '';
    const key = [snap.phase, snap.message, snap.visitorUid, snap.joined, snap.reconnects, idle, snap.headed].join('|');
    if (key === snap._key) return;
    snap._key = key;
    emitStatus(snap);
  }
  publish();

  function requestClose() {
    const b = session.browser;
    session.browser = null;
    if (!b) return Promise.resolve();
    return b.close().catch(() => {});
  }

  watchStopFile(() => {
    if (stop) return;
    stop = true;
    log('正在停止...');
    requestClose();
  });

  if (parentPort) {
    parentPort.on('message', (msg) => {
      if (!msg) return;
      if (msg.type === 'stop') {
        if (msg.ended) roomEnded = true;
        stop = true;
        requestClose();
      }
    });
  } else {
    let sigintCount = 0;
    process.on('SIGINT', () => {
      sigintCount += 1;
      stop = true;
      if (sigintCount > 1) {
        requestClose().finally(() => {
          cleanupAfterRun({ threads: 1 });
          process.exit(1);
        });
        return;
      }
      log('正在停止...');
      requestClose();
    });
  }

  const bindHandlers = (page) => {
    page.on('response', async (resp) => {
      try {
        const url = resp.url();
        const req = resp.request();
        if ((isLiveTokenUrl(url) || /\/bapi\/.*square/i.test(url)) && req.method() === 'POST') {
          const body = await resp.text();
          let parsed;
          try {
            parsed = JSON.parse(body);
          } catch (e) {
            if (isLiveTokenUrl(url)) logErr('[live-token] 响应不是 JSON');
            return;
          }
          const taken = takeLiveIdentity(parsed);
          if (!taken) {
            if (isLiveTokenUrl(url)) logErr(`[live-token] 响应无效 code=${parsed.code || '?'}`);
            return;
          }
          identity = body;
          fs.writeFileSync(outFile, body, 'utf-8');
          log(`[live-token] visitorUid=${taken.visitorUid} squareUid=${taken.squareUid || '(空)'} file=${path.basename(outFile)}`);
          publish({ visitorUid: taken.visitorUid, squareUid: taken.squareUid || '', message: '已拿到 live-token' });
          if (parentPort) {
            parentPort.postMessage({
              type: 'token',
              threadId,
              visitorUid: taken.visitorUid,
              outFile: path.basename(outFile),
            });
          }
        }
        if (url.includes('square-im/group/join_group') && req.method() === 'POST') {
          const body = await resp.text();
          let j;
          try { j = JSON.parse(body); } catch (e) {
            logErr('[join_group] 响应不是 JSON');
            return;
          }
          if (String(j.code) === '000000') {
            joinCaptured = true;
            log(`[join_group] code=${j.code} (已加入房间聊天组)`);
            publish({ message: '已加入房间' });
          } else {
            logErr(`[join_group] 失败 code=${j.code}`);
          }
        }
      } catch (e) { /* ignore */ }
    });
  };

  const readFrameWs = () => {
    const logEntries = window.__wsLog || [];
    const last = logEntries.length ? logEntries[logEntries.length - 1] : null;
    return {
      count: logEntries.length,
      opened: logEntries.filter((r) => r.dir === 'WS_OPEN').length,
      closed: logEntries.filter((r) => r.dir === 'WS_CLOSE').length,
      sent: logEntries.filter((r) => r.dir === 'SEND').length,
      recv: logEntries.filter((r) => r.dir === 'RECV').length,
      frameIdle: last ? Date.now() - last.t : null,
    };
  };

  const frameWs = (frame) => new Promise((resolve) => {
    const timer = setTimeout(() => resolve(null), 3000);
    frame.evaluate(readFrameWs).then(
      (st) => { clearTimeout(timer); resolve(st); },
      () => { clearTimeout(timer); resolve(null); },
    );
  });

  const wsState = async (page) => {
    const acc = { count: 0, opened: 0, closed: 0, sent: 0, recv: 0, frameIdle: null };
    const parts = await Promise.all(page.frames().map((frame) => frameWs(frame)));
    for (const st of parts) {
      if (!st) continue;
      acc.count += st.count;
      acc.opened += st.opened;
      acc.closed += st.closed;
      acc.sent += st.sent;
      acc.recv += st.recv;
      if (st.frameIdle != null && (acc.frameIdle == null || st.frameIdle < acc.frameIdle)) {
        acc.frameIdle = st.frameIdle;
      }
    }
    return acc;
  };

  async function isolateIdentity(page) {
    const client = await page.createCDPSession();
    try {
      await client.send('Network.enable');
      const { cookies } = await client.send('Network.getAllCookies');
      let removed = 0;
      for (const c of cookies) {
        if (KEEP_COOKIES.has(c.name)) continue;
        if (!String(c.domain || '').includes('binance.com')) continue;
        try {
          await client.send('Network.deleteCookies', {
            name: c.name,
            domain: c.domain,
            path: c.path || '/',
          });
          removed++;
        } catch (e) {}
      }
      try {
        await client.send('Storage.clearDataForOrigin', {
          origin: 'https://www.binance.com',
          storageTypes: 'local_storage,indexeddb,cache_storage,service_workers',
        });
      } catch (e) {}
      log(`已清除本线程设备指纹(${removed} 个 cookie, 保留 WAF), 将申请新的 live-token`);
    } finally {
      try { await client.detach(); } catch (e) {}
    }
  }

  function markBrowserEnded() {
    if (roomEnded) return;
    roomEnded = true;
    stop = true;
    log('直播已结束，停止这个房间的心跳');
    publish({ phase: 'stopped', message: '直播已结束' });
    requestClose();
  }

  async function launchAndOpen(useHeaded) {
    if (opts.roomId) {
      const live = await readRoomLive(opts.roomId, true);
      if (live === 'ended' || roomEnded) {
        markBrowserEnded();
        return null;
      }
    }
    const browser = await launchBrowserWhenFree(profileDir, useHeaded, (ms) => sleep(ms, () => stop), () => stop);
    if (!browser) return null;
    session.browser = browser;
    const page = await browser.newPage();
    await page.setExtraHTTPHeaders({ 'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8' });
    const effectiveUa = opts.ua || (!useHeaded ? pickUserAgent(installedChromeVersion()) : null);
    if (effectiveUa) {
      await page.setUserAgent({
        userAgent: effectiveUa.userAgent,
        userAgentMetadata: effectiveUa.userAgentMetadata,
        platform: effectiveUa.platform,
      });
      log('UA Chrome/' + effectiveUa.full);
    }
    await page.evaluateOnNewDocument(WS_HOOK);
    await page.evaluateOnNewDocument(MEDIA_HOOK);
    if (opts.freshIdentity) await isolateIdentity(page);
    const sharedWaf = loadSharedWafSeeds({ allowMotherFallback: true });
    if (sharedWaf.length) {
      await injectCookiesViaCdp(page, [sharedWaf[0]]);
    }
    await limitTraffic(page, useHeaded);
    log('[' + (useHeaded ? '有头' : '无头') + '] 打开页面(不拉直播流):', pageUrl);
    await page.goto(pageUrl, { waitUntil: 'domcontentloaded', timeout: 90000 });
    if (useHeaded) await revealBrowserWindow(page);
    return page;
  }

  async function recover(reason) {
    if (stop || roomEnded) return false;
    if (opts.roomId) {
      const live = await readRoomLive(opts.roomId, true);
      if (live === 'ended' || roomEnded) {
        markBrowserEnded();
        return false;
      }
    }
    if (reconnects >= MAX_RECONNECT) {
      logErr(`连续 ${MAX_RECONNECT} 次重连后仍无帧, 退出。`);
      process.exitCode = 1;
      return false;
    }
    reconnects++;
    joinCaptured = false;
    log(`  [恢复] ${reason}, 第 ${reconnects}/${MAX_RECONNECT} 次自动重连...`);
    publish({ phase: 'reconnecting', message: reason });
    try {
      try {
        await page.reload({ waitUntil: 'domcontentloaded', timeout: 60000 });
      } catch (e) {
        if (stop) return false;
        await page.goto(pageUrl, { waitUntil: 'domcontentloaded', timeout: 60000 });
      }
      await wait(3000);
      let joined = false;
      for (let i = 0; i < 6 && !stop && !joined; i++) {
        joined = await clickJoin(page, log);
        if (!joined) await wait(2500);
      }
      const t2 = Date.now();
      let wsBack = false;
      while (!joinCaptured && !wsBack && !stop && Date.now() - t2 < 20000) {
        await wait(1500);
        try {
          const st = await wsState(page);
          wsBack = !!(st.frameIdle != null && st.frameIdle < 5000 && (st.sent || st.recv));
        } catch (e) {}
      }
      if (stop) return false;
      log('  重连完成, join_group ' + (joinCaptured ? '已确认' : '未确认') +
        (wsBack ? ', WS 已恢复' : '') + ', 继续挂机。');
      publish({ phase: 'hanging', message: '已重连' });
      return true;
    } catch (e) {
      if (!stop) logErr('  重连失败:', scrubSecret(e && e.message ? e.message : e));
      return !stop;
    }
  }

  let page = null;
  let stopRoomWatch = null;
  if (!parentPort && opts.roomId) {
    stopRoomWatch = watchRoomEnd(opts.roomId, () => markBrowserEnded());
  }
  try {
    if (stop) return;
    page = await launchAndOpen(headed);
    if (!page) return;
    bindHandlers(page);
    publish({ phase: 'loading', message: '页面加载中' });

    let t0 = Date.now();
    let appLoaded = false;
    let lastNotice = '';
    const notice = (msg) => {
      if (msg === lastNotice) return;
      lastNotice = msg;
      log(msg);
    };
    while (!stop && Date.now() - t0 < HUMAN_VERIFY_TIMEOUT_MS) {
      let state = null;
      try {
        state = await page.evaluate(inspectSquarePageDom);
      } catch (e) {
        await wait(2000);
        continue;
      }

      if (state.regionBlocked) {
        logErr('当前 IP 所在地区受限（如美国节点被币安国际站限制），请切换香港/新加坡/日本等节点后重试。');
        process.exitCode = 1;
        publish({ phase: 'error', message: '当前 IP 地区受限，请切换非美节点' });
        return;
      }
      if (state.hasChallenge) {
        publish({
          phase: 'challenge',
          message: headed ? '请在窗口里完成人机验证' : '等待自动通过验证',
        });
        if (headed) {
          notice('  [验证] 检测到人机验证, 请在浏览器窗口手动完成(最多等 10 分钟)...');
        } else {
          log('  [验证] 检测到人机验证, 正在打开浏览器窗口, 请在窗口里完成...');
          publish({ phase: 'challenge', message: '正在打开验证窗口' });
          await requestClose();
          if (stop) break;
          headed = true;
          page = await launchAndOpen(headed);
          if (!page) break;
          bindHandlers(page);
          t0 = Date.now();
          lastNotice = '';
        }
      } else if (state.hasApp) {
        appLoaded = true;
        try {
          const cdp = await page.createCDPSession();
          try {
            const { cookies } = await cdp.send('Network.getAllCookies');
            saveSharedWafSeeds(cookies);
          } finally {
            await cdp.detach().catch(() => {});
          }
        } catch (e) {}
        log('页面已就绪。');
        publish({ phase: 'joining', message: '页面已就绪，正在加入' });
        break;
      }
      await wait(3000);
    }
    if (stop) {
      publish({ phase: 'stopped', message: '已停止' });
      return;
    }
    if (!appLoaded) {
      logErr('超时: 页面未就绪(人机验证未在时限内通过)。');
      process.exitCode = 1;
      publish({ phase: 'error', message: '页面未就绪' });
      return;
    }

    let joined = false;
    for (let i = 0; i < 10 && !stop && !identity; i++) {
      joined = await clickJoin(page, log);
      if (joined) break;
      await wait(3000);
    }

    const t1 = Date.now();
    while ((!identity || !joinCaptured) && !stop && Date.now() - t1 < TOKEN_WAIT_MS) {
      await wait(1500);
    }
    if (stop) return;
    if (!identity) {
      logErr('失败: 未捕获到 live-token。');
      process.exitCode = 1;
      publish({ phase: 'error', message: '未捕获到 live-token' });
      return;
    }
    publish({ phase: 'hanging', message: '挂机中' });

    const started = Date.now();
    let baseline = started;

    while (!stop) {
      if (durationS > 0 && Date.now() - started > durationS * 1000) break;
      await wait(MONITOR_INTERVAL_MS);
      if (stop) break;

      let st;
      try {
        st = await wsState(page);
      } catch (e) {
        const keepGoing = await recover('页面上下文失效');
        baseline = Date.now();
        if (!keepGoing) break;
        continue;
      }

      const now = Date.now();
      const frameIdle = st.frameIdle;
      const idleMs = frameIdle == null ? now - baseline : frameIdle;
      const elapsed = Math.round((now - started) / 1000);

      if (logFrames && (st.sent || st.recv)) {
        log(
          `[${elapsed}s] WS: 打开=${st.opened} 关闭=${st.closed} 发送=${st.sent} 接收=${st.recv} ` +
          `空闲=${(idleMs / 1000).toFixed(1)}s`
        );
      }
      publish({
        phase: 'hanging',
        message: '挂机中',
        ws: {
          opened: st.opened,
          closed: st.closed,
          sent: st.sent,
          recv: st.recv,
          idleMs: Math.round(idleMs),
        },
      });

      if (frameIdle != null && frameIdle <= WS_DEAD_THRESHOLD_MS) reconnects = 0;
      if (idleMs <= WS_DEAD_THRESHOLD_MS) continue;

      const keepGoing = await recover(`WS 超过 ${(idleMs / 1000).toFixed(0)}s 无帧`);
      baseline = Date.now();
      if (!keepGoing) break;
    }
  } catch (e) {
    if (!stop) {
      logErr('运行出错:', scrubSecret(e && e.message ? e.message : e));
      process.exitCode = 1;
      publish({ phase: 'error', message: scrubSecret(e && e.message ? e.message : String(e)) });
    }
  } finally {
    if (stopRoomWatch) stopRoomWatch();
    await requestClose();
    publish({ phase: 'stopped', message: snap.phase === 'error' ? snap.message : (roomEnded ? '直播已结束' : (stop ? '已停止' : '已结束')) });
    log('结束。');
  }
}

// ==================== 数据包常驻模式（2026-12 现版协议 + 无痕 BrowserContext 领票池） ====================

async function captureSquareIm(page, shouldStop, wait) {
  const deadline = Date.now() + PACKET_CAPTURE_MS;
  let sends = [];
  let opens = [];
  while (!shouldStop() && Date.now() < deadline) {
    const packets = [];
    for (const frame of page.frames()) {
      try {
        const rows = await frame.evaluate(() => (window.__wsPackets || []).slice());
        if (Array.isArray(rows)) packets.push(...rows);
      } catch (e) {}
    }
    sends = packets.filter((row) => row && row.dir === 'SEND' && row.payload);
    opens = packets.filter((row) => row && row.dir === 'OPEN' && row.url);
    const decoded = sends.map((row) => Object.assign(
      { opcode: row.opcode, at: row.t },
      decodeWsPayload(row.opcode, row.payload),
    ));
    if (sends.length && pickSteadyFrames(decoded).length >= 2) break;
    await wait(400);
  }
  if (!sends.length) return null;
  const url = sends[sends.length - 1].url || (opens.length ? opens[opens.length - 1].url : '');
  if (!url || String(url).indexOf('square-im') < 0) return null;
  const open = [...opens].reverse().find((row) => row.url === url) || null;
  let protocols = '';
  if (open && open.protocols) {
    protocols = Array.isArray(open.protocols) ? open.protocols.join(', ') : String(open.protocols);
  }
  let ua = '';
  try { ua = await page.evaluate(() => navigator.userAgent); } catch (e) { ua = ''; }
  const cookie = await readBinanceCookieHeader(page);
  return {
    url,
    headers: {
      Cookie: cookie,
      'User-Agent': ua,
      Origin: 'https://www.binance.com',
      'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8',
      'Sec-WebSocket-Protocol': protocols,
    },
    frames: sends.filter((row) => row.url === url).map((row) => ({
      opcode: row.opcode,
      payloadData: row.payload,
      at: row.t,
    })),
  };
}

function makeThreadPub(threadId, uaText) {
  let reconnects = 0;
  let joined = false;
  let headed = false;
  const snap = {
    threadId,
    phase: 'starting',
    visitorUid: '',
    squareUid: '',
    joined: false,
    headed: false,
    ua: uaText || '',
    reconnects: 0,
    ws: null,
    message: '正在启动',
    _key: '',
  };
  return {
    setReconnects(n) { reconnects = n; },
    incReconnects() { reconnects += 1; return reconnects; },
    getReconnects() { return reconnects; },
    setJoined(v) { joined = !!v; },
    setHeaded(v) { headed = !!v; },
    resetIdentity() {
      joined = false;
      snap.visitorUid = '';
      snap.squareUid = '';
      snap.joined = false;
      snap.ws = null;
    },
    publish(patch) {
      if (patch) Object.assign(snap, patch);
      snap.headed = headed;
      snap.reconnects = reconnects;
      snap.joined = joined;
      const idle = snap.ws ? snap.ws.idleMs : '';
      const key = [snap.phase, snap.message, snap.visitorUid, snap.joined, snap.reconnects, idle, snap.headed].join('|');
      if (key === snap._key) return;
      snap._key = key;
      emitStatus(snap);
    },
    phase() { return snap.phase; },
    residentLive() {
      if (snap.phase !== 'packet') return false;
      const msg = String(snap.message || '');
      if (msg === '常驻心跳' || msg === '数据包心跳') return true;
      if (msg.indexOf('已连接') >= 0) return true;
      return !!(snap.ws && Number(snap.ws.opened) > 0);
    },
  };
}

let onKeepaliveMeta = null;

/**
 * 安全摘除并关闭 WebSocket（严格对齐母项目 ws@8 崩溃防护红线）：
 * removeAllListeners() 之后必须立即重新挂上空 error 监听，再调 terminate() / close(1000)，
 * 防止 CONNECTING 阶段中断或握手超时在异步回调里抛出未捕获 error 事件击穿 Node 主进程。
 */
function detachSocket(ws, WebSocket, { immediate = false } = {}) {
  if (!ws) return;
  try { ws.removeAllListeners(); } catch (e) {}
  try { ws.on('error', () => {}); } catch (e) {}
  try {
    const connecting = WebSocket && ws.readyState === WebSocket.CONNECTING;
    if (immediate || connecting) {
      if (typeof ws.terminate === 'function') ws.terminate();
      else if (typeof ws.close === 'function') ws.close();
      return;
    }
    if (!WebSocket || ws.readyState === WebSocket.OPEN) {
      ws.close(1000);
      const t = setTimeout(() => {
        try {
          if ((!WebSocket || ws.readyState !== WebSocket.CLOSED) && typeof ws.terminate === 'function') {
            ws.terminate();
          }
        } catch (err) {}
      }, 400);
      if (typeof t.unref === 'function') t.unref();
    }
  } catch (e) {
    try {
      if (typeof ws.terminate === 'function') ws.terminate();
    } catch (err) {}
  }
}

/**
 * 维持单个席位常驻（严格对齐母项目 AutoBinance 原版 4 步极速进房 + 单连接双频焊死保活）：
 * 1) 零前置串行 GET /room-detail、零外层分波爬坡锁：直过单道平滑握手闸（单 IP 8并发/120ms，代理池 16并发/65ms）。
 * 2) 严格 4 步顺序：(领票页已调 room-detail-with-token) -> ENTER_LIVE_V2 -> square-im WS（创建当帧同步挂 error 防崩）
 *    严格等 OPEN -> HTTP join_group(code=000000) -> 1001 + 4301 + 4303 首帧。
 * 3) 一条 WS 焊死到底（零主动周期断线换血，死守单次连续观看留存权重）：
 *    ~5s 发 101 ping 校验真回包（>30s 无任何服务端回包立即 terminate 重连）+ ~10s(±2s) 发 1001 + 4303(真实 4304 hash)；
 *    仅在真实网络断开或服务端 2002 挤线时走指数退避重连/重领。
 */
async function holdOneSeat(WebSocket, seat, opts, stop, startedAt, gate) {
  const durationOver = () => opts.durationS > 0 && Date.now() - startedAt > opts.durationS * 1000;
  if (stop.flag) {
    seat.pub.publish({ phase: 'stopped', message: stop.ended ? '直播已结束' : '已停止' });
    return false;
  }
  if (durationOver()) {
    seat.pub.publish({ phase: 'stopped', message: '已到时长' });
    return false;
  }
  if (seat.resident) ensureResidentBncUuid(seat.resident);
  const sender = seat.resident
    ? buildResidentSender(seat.resident)
    : buildPacketSender(seat.captured && seat.captured.frames);
  if (!sender) {
    seat.pub.publish({ phase: 'error', message: '没有心跳帧' });
    return true;
  }
  const socketUrl = sender.url || (seat.captured && seat.captured.url) || '';
  if (!socketUrl) {
    seat.pub.publish({ phase: 'error', message: '没有心跳地址' });
    return true;
  }
  const packed = sender.url
    ? { headers: sender.headers, protocols: [] }
    : packetHeaders(seat.captured.headers);
  const headers = packed.headers;
  const protocols = packed.protocols;
  const wsAgent = seat.resident && seat.resident.proxy ? proxyAgentFor(seat.resident.proxy) : undefined;
  const proxyHint = seat.resident && seat.resident.proxy ? ` (${seat.resident.proxy.masked})` : '';
  seat.log(`开始${sender.kind === 'resident' ? '常驻' : sender.kind}连接, ${packetHost(socketUrl)}${proxyHint}`);

  let sent = 0;
  let recv = 0;
  let opened = 0;
  let closed = 0;
  let activeWs = null;
  let abortInflight = null;
  let reportedEnterV2 = Boolean(seat.resident && seat.resident.sawEnterLiveV2);

  const closeActive = (immediate = false) => {
    const fn = abortInflight;
    abortInflight = null;
    if (fn) fn();
    const ws = activeWs;
    activeWs = null;
    if (!ws) return;
    detachSocket(ws, WebSocket, { immediate });
  };
  const teardownNow = () => closeActive(true);
  stop.closers.push(teardownNow);

  try {
    seat.pub.publish({
      phase: 'packet',
      message: sender.kind === 'resident' ? '正在连接常驻' : '正在连接数据包',
    });

    while (!stop.flag && !durationOver() && !seat.retire) {
      const release = await gate.wait(() => stop.flag || seat.retire);
      let released = false;
      let gateTimer = null;
      const unlock = () => {
        if (gateTimer) clearTimeout(gateTimer);
        gateTimer = null;
        if (released) return;
        released = true;
        release();
      };

      let sawOpen = false;
      let sawJoined = false;
      seat.kicked = false;
      seat.lastNetError = '';
      let reason;

      try {
        if (stop.flag || durationOver() || seat.retire) break;

        // 第 2 步：若领票页尚未触发 ENTER_LIVE_V2，在发起 WS 握手时非阻塞补发一次（对齐母项目 4 步顺序）
        if (seat.resident && !reportedEnterV2) {
          reportedEnterV2 = true;
          seat.resident.sawEnterLiveV2 = true;
          reportEnterLiveV2Http(seat.resident);
        }

        if (typeof sender.resetHash === 'function') sender.resetHash();

        let handoffWs = null;
        reason = await new Promise((resolve) => {
          let settled = false;
          let quiet = false;
          let beatTimer = null;
          let watchTimer = null;
          let healthyTimer = null;
          let connectTimer = null;

          const clearBeat = () => {
            if (beatTimer) {
              clearTimeout(beatTimer);
              beatTimer = null;
            }
          };
          const finish = (why) => {
            if (settled) return;
            settled = true;
            quiet = true;
            abortInflight = null;
            seat.isLive = false;
            clearBeat();
            if (connectTimer) {
              clearTimeout(connectTimer);
              connectTimer = null;
            }
            if (watchTimer) {
              clearInterval(watchTimer);
              watchTimer = null;
            }
            if (healthyTimer) {
              clearTimeout(healthyTimer);
              healthyTimer = null;
            }
            resolve(why);
          };

          abortInflight = () => finish(stop.flag ? 'stop' : 'close');

          const wsOpts = Object.assign(
            { headers, perMessageDeflate: false, handshakeTimeout: 20000 },
            wsAgent ? { agent: wsAgent } : {},
          );
          let ws;
          try {
            ws = protocols.length
              ? new WebSocket(socketUrl, protocols, wsOpts)
              : new WebSocket(socketUrl, wsOpts);
            // ws@8 崩溃防护铁律：创建当帧必须同步挂载 error 空监听，杜绝握手超时或退房 abort 抛出未捕获 error 击穿主进程
            ws.on('error', () => {});
          } catch (e) {
            unlock();
            seat.logErr('数据包连接失败:', scrubSecret(e.message));
            finish('fail');
            return;
          }
          gateTimer = setTimeout(unlock, 20000);
          connectTimer = setTimeout(() => {
            if (!sawOpen && !settled) {
              seat.lastNetError = 'WS 握手超时(20s)';
              unlock();
              detachSocket(ws, WebSocket, { immediate: true });
              finish('fail');
            }
          }, 20000);

          handoffWs = ws;
          activeWs = ws;
          seat.drop = teardownNow;

          // lastRecvAt 严格只在真实收到服务端 WS 消息（及初始握手 OPEN）时刷新，本地发包绝不自刷
          let lastRecvAt = Date.now();
          let lastSeqSyncAt = Date.now();
          let nextSeqGapMs = 10000;
          let up = false;

          const nextJitteredSeqGap = () => 8000 + Math.floor(Math.random() * 4001); // 10s ± 2s（下限 >= 5s）

          const triggerDeadTimeout = (nowMs) => {
            const silentSec = Math.round((nowMs - lastRecvAt) / 1000);
            seat.lastNetError = 'idle timeout';
            seat.log(`心跳超时(${silentSec}s未收包)，主动断开触发重连`);
            detachSocket(ws, WebSocket, { immediate: true });
            finish('idle');
          };

          const scheduleHeartbeat = () => {
            clearBeat();
            if (settled || stop.flag || seat.retire) return;
            const delay = sender.kind === 'resident'
              ? (4600 + Math.floor(Math.random() * 800))
              : sender.intervalMs;
            beatTimer = setTimeout(() => {
              if (settled || stop.flag || seat.retire) return;
              if (ws.readyState !== WebSocket.OPEN) return;
              const now = Date.now();
              if (now - lastRecvAt > WS_DEAD_THRESHOLD_MS) {
                triggerDeadTimeout(now);
                return;
              }
              try {
                if (sender.kind === 'resident') {
                  if (now - lastRecvAt >= 4000) {
                    sender.ping(ws);
                    sent += 1;
                  }
                  if (now - lastSeqSyncAt >= nextSeqGapMs) {
                    lastSeqSyncAt = now;
                    nextSeqGapMs = nextJitteredSeqGap();
                    sender.sendSeqAndStatus(ws);
                    sent += 2;
                  }
                } else {
                  sender.send(ws);
                  sent += 1;
                }
              } catch (e) {
                seat.lastNetError = scrubSecret(e && e.message);
                finish('fail');
                return;
              }
              scheduleHeartbeat();
            }, delay);
          };

          const activateLiveSession = (enteredTimestamp) => {
            up = true;
            lastRecvAt = Date.now();
            lastSeqSyncAt = lastRecvAt;
            nextSeqGapMs = nextJitteredSeqGap();
            seat.enteredAt = enteredTimestamp || lastRecvAt;
            seat.isLive = true;

            // 稳定在线满 10s 仅清零连续失败退避计数，绝不抹零历史累计重连次数（reconnects）
            healthyTimer = setTimeout(() => {
              if (ws.readyState === WebSocket.OPEN) {
                seat.blips = 0;
                seat.rateLimits = 0;
                seat.failStreak = 0;
              }
            }, sender.intervalMs);

            scheduleHeartbeat();
            seat.pub.setJoined(true);
            seat.pub.publish({
              phase: 'packet',
              message: sender.kind === 'resident' ? '常驻心跳' : '数据包心跳',
              ws: { opened, closed, sent, recv, idleMs: 0 },
            });
          };

          watchTimer = setInterval(() => {
            if (stop.flag) finish('stop');
            else if (seat.retire) finish('close');
            else if (durationOver()) finish('duration');
            else if (up) {
              const now = Date.now();
              const idleMs = Math.round(now - lastRecvAt);
              if (idleMs > WS_DEAD_THRESHOLD_MS) {
                triggerDeadTimeout(now);
                return;
              }
              seat.pub.publish({
                phase: 'packet',
                message: sender.kind === 'resident' ? '常驻心跳' : '数据包心跳',
                ws: { opened, closed, sent, recv, idleMs },
              });
            }
          }, 2000);

          // 在 join_group 前挂载 message 监听，确保 join_group RTT 期间下推的 4304 麦位快照 hash 第一时间被捕获
          ws.on('message', (raw) => {
            recv += 1;
            lastRecvAt = Date.now();
            if (typeof sender.inspectIncoming === 'function') {
              const evt = sender.inspectIncoming(raw);
              if (evt && evt.type === 'kicked') {
                seat.kicked = true;
                seat.log(`收到服务端下线通知(2002${evt.errCode ? ' code=' + evt.errCode : ''})，作废旧票重领`);
                finish('kicked');
              }
            }
          });

          ws.on('close', () => {
            closed += 1;
            finish('close');
          });

          ws.on('error', (err) => {
            const text = scrubSecret(err && err.message);
            seat.lastNetError = text;
            if (/429/.test(text)) {
              seat.slowRetry = true;
              gate.penalize(15000);
            }
            unlock();
            if (stop.flag || quiet) {
              finish('stop');
              return;
            }
            seat.logErr('数据包错误:', text);
            finish('fail');
          });

          ws.on('open', async () => {
            sawOpen = true;
            if (connectTimer) {
              clearTimeout(connectTimer);
              connectTimer = null;
            }
            if (stop.flag || seat.retire) {
              unlock();
              finish(stop.flag ? 'stop' : 'close');
              return;
            }
            opened += 1;
            lastRecvAt = Date.now();

            // 第 4 步：必须在常驻 WS OPEN 之后调用 HTTP join_group 且严格校验 code=000000，杜绝未入组假在线
            if (seat.resident) {
              try {
                const joinRes = await postJoinGroupAfterWsOpen(seat.resident);
                if (stop.flag || seat.retire) {
                  unlock();
                  finish(stop.flag ? 'stop' : 'close');
                  return;
                }
                if (ws.readyState !== WebSocket.OPEN) {
                  unlock();
                  finish('close');
                  return;
                }
                if (joinRes.rateLimited) {
                  seat.slowRetry = true;
                  gate.penalize(15000);
                  unlock();
                  finish('fail');
                  return;
                }
                if (joinRes.ok) {
                  sawJoined = true;
                  seat.pub.setJoined(true);
                  seat.log('[join_group] code=000000 (常驻 WS OPEN 后入组确认)');
                } else {
                  seat.logErr(`[join_group] 入组未通过 (${joinRes.message})，丢弃无效连接重新领票`);
                  seat.kicked = true;
                  unlock();
                  finish('kicked');
                  return;
                }
              } catch (e) {
                seat.lastNetError = scrubSecret(e && e.message);
                seat.logErr('[join_group] 请求异常:', seat.lastNetError);
                unlock();
                finish('fail');
                return;
              }
            } else {
              sawJoined = true;
            }

            unlock();
            if (stop.flag || seat.retire || ws.readyState !== WebSocket.OPEN) {
              finish(stop.flag ? 'stop' : 'close');
              return;
            }

            try {
              if (typeof sender.open === 'function') {
                sender.open(ws);
                sent += 2;
              }
              sender.send(ws);
              sent += 1;
            } catch (e) {
              seat.lastNetError = scrubSecret(e && e.message);
              finish('fail');
              return;
            }

            activateLiveSession(Date.now());
            seat.log((sender.kind === 'resident' ? '常驻已连接（双频焊死保活） ' : '数据包已连接 ') + packetHost(socketUrl));
          });
        }).finally(() => {
          if (activeWs === handoffWs) activeWs = null;
          detachSocket(handoffWs, WebSocket, { immediate: !!(stop.flag || seat.retire) });
        });
      } finally {
        unlock();
      }

      if (seat.retire) {
        seat.pub.publish({ phase: 'stopped', message: '已减少' });
        return false;
      }
      if (stop.flag || reason === 'stop' || reason === 'duration') break;

      noteSeatDrop(stop, Date.now());
      const live = await readRoomLive(opts.roomId);
      if (stop.flag) break;

      const plan = disconnectAction(reason, !!seat.slowRetry, live);
      if (plan === 'ended') {
        noteRoomEnded(stop);
        break;
      }
      if (plan === 'retry') {
        seat.rateLimits = (seat.rateLimits || 0) + 1;
        seat.slowRetry = false;
        seat.pub.incReconnects();
        if (seat.rateLimits >= 6) {
          seat.logErr('连续多次被服务器限流 429');
          seat.pub.publish({ phase: 'error', message: '服务器限流，常驻失败' });
          return true;
        }
        const coolMs = computeReconnectBackoffMs(seat.rateLimits, true);
        seat.pub.publish({ phase: 'reconnecting', message: `服务器限流，退避 ${Math.round(coolMs / 1000)}s 重连` });
        seat.log(`服务器限流 429, 第 ${seat.rateLimits} 次退避 ${Math.round(coolMs / 1000)}s 后重连`);
        await sleep(coolMs, () => stop.flag || seat.retire);
        continue;
      }

      await waitDropWave(stop, () => stop.flag || seat.retire);
      if (stop.flag || seat.retire) break;
      if (reason === 'idle') seat.lastNetError = seat.lastNetError || 'idle timeout';
      const fullyConnectedBefore = sawOpen && sawJoined;
      const netWave = !fullyConnectedBefore || transientNet(seat.lastNetError);

      if (!seat.kicked && shouldKeepIdentity(fullyConnectedBefore, seat.lastNetError, stop.waveCount || 0, seat.blips || 0)) {
        seat.blips = (seat.blips || 0) + 1;
        seat.pub.incReconnects();
        const retryWait = computeReconnectBackoffMs(seat.blips, false);
        seat.log(netWave ? '握手/入组波动，用原身份退避重试' : '多条连接同时断开，用原身份退避重试');
        seat.pub.publish({ phase: 'reconnecting', message: netWave ? '网络波动，原身份重连' : '连接波动，原身份重连' });
        await sleep(retryWait, () => stop.flag || seat.retire);
        if (stop.flag || seat.retire) break;
        continue;
      }

      const again = await readRoomLive(opts.roomId, true);
      if (stop.flag || seat.retire) break;
      if (again === 'ended') {
        noteRoomEnded(stop);
        break;
      }
      seat.failStreak = (seat.failStreak || 0) + 1;
      seat.pub.incReconnects();
      const remintBackoff = computeReconnectBackoffMs(seat.failStreak, false);
      seat.pub.resetIdentity();
      seat.log(`连接已断开，退避 ${(remintBackoff / 1000).toFixed(1)}s 后重领新身份`);
      seat.pub.publish({ phase: 'reconnecting', message: '旧身份失效，退避重领中' });
      await sleep(remintBackoff, () => stop.flag || seat.retire);
      if (stop.flag || seat.retire) break;
      return 'remint';
    }

    if (seat.retire) {
      seat.pub.publish({ phase: 'stopped', message: '已减少' });
      return false;
    }
    seat.pub.publish({
      phase: 'stopped',
      message: stop.ended ? '直播已结束' : (stop.flag ? '已停止' : (durationOver() ? '已到时长' : '已结束')),
    });
    return false;
  } finally {
    seat.isLive = false;
    const closerAt = stop.closers.indexOf(teardownNow);
    if (closerAt >= 0) stop.closers.splice(closerAt, 1);
  }
}

async function runPacketBatch(opts, stop) {
  const openedLive = await readRoomLive(opts.roomId, true);
  if (openedLive === 'ended') {
    noteRoomEnded(stop);
    return;
  }
  const startedAt = Date.now();
  const pageUrl = `https://www.binance.com/zh-CN/square/audio?id=${opts.roomId}`;
  const uas = randomUserAgents(opts.threads);
  // 数据包极速抢榜模式下，席位 1 也分配独立桌面 Chrome UA，确保全员身份与硬件指纹 100% 独立不重叠
  if (!uas[0]) uas[0] = pickUserAgent(installedChromeVersion());
  const pubs = [];
  for (let i = 1; i <= opts.threads; i++) {
    if (!uas[i - 1]) uas[i - 1] = pickUserAgent(installedChromeVersion());
    const ua = uas[i - 1];
    pubs[i] = makeThreadPub(i, ua && ua.full ? ua.full : '');
    pubs[i].publish({
      phase: 'starting',
      message: i === 1 ? '准备浏览器' : '等待领取',
    });
  }

  let WebSocket;
  try {
    WebSocket = require('ws');
  } catch (e) {
    for (let n = 1; n <= opts.threads; n++) {
      if (pubs[n]) pubs[n].publish({ phase: 'error', message: '缺少 ws 模块' });
    }
    process.exitCode = 1;
    return;
  }

  // 1. 预读一次持久化配置里的 WAF 验证 Cookie 到内存，并在后续每次领票成功时实时滚动续新
  const seedBag = { keep: [], all: [] };
  const mergeFreshKeepCookies = (rawCookies) => {
    const fresh = sanitizeKeepCookies(rawCookies);
    if (!fresh.length) return false;
    const byKey = new Map();
    for (const c of (seedBag.keep || [])) byKey.set(c.name + '|' + c.domain, c);
    let updatedWaf = false;
    for (const c of fresh) {
      if (c.name === 'aws-waf-token' && c.value) {
        for (const k of [...byKey.keys()]) {
          if (k.startsWith('aws-waf-token|')) byKey.delete(k);
        }
        updatedWaf = true;
      }
      byKey.set(c.name + '|' + c.domain, c);
    }
    seedBag.keep = [...byKey.values()];
    if (seedBag.all && seedBag.all.length) {
      const allMap = new Map();
      for (const c of seedBag.all) {
        if (updatedWaf && c.name === 'aws-waf-token') continue;
        allMap.set(c.name + '|' + c.domain, c);
      }
      for (const c of fresh) allMap.set(c.name + '|' + c.domain, c);
      seedBag.all = [...allMap.values()];
    }
    if (updatedWaf) {
      saveSharedWafSeeds(fresh);
    }
    return updatedWaf;
  };
  const readCookieHeaderAndSyncSeed = async (page) => {
    let client = null;
    try {
      client = await page.createCDPSession();
      const { cookies } = await client.send('Network.getAllCookies');
      mergeFreshKeepCookies(cookies);
      return (cookies || [])
        .filter((c) => String(c.domain || '').includes('binance.com'))
        .map((c) => c.name + '=' + c.value)
        .join('; ');
    } catch (e) {
      return readBinanceCookieHeader(page);
    } finally {
      if (client) {
        try { await client.detach(); } catch (err) {}
      }
    }
  };

  // 优先加载全局共享 WAF 种子（含自动只读复用母项目 AutoBinance 的鲜活 aws-waf-token），免冷启 Chrome 读库、跨新房间永久共享
  try {
    const sharedSeeds = loadSharedWafSeeds({ allowMotherFallback: true });
    if (sharedSeeds.length) {
      seedBag.keep = [sharedSeeds[0]];
      seedBag.pool = sharedSeeds;
    } else {
      const snap = await readProfileCookiesSnapshot(SHARED_PROFILE_DIR, stop);
      seedBag.keep = snap.keep;
      seedBag.all = snap.all;
      if (snap.keep && snap.keep.length) saveSharedWafSeeds(snap.keep);
    }
  } catch (e) { /* 首次运行尚无验证 Cookie */ }

  // 2. 多浏览器分片池（按每 4 路并发分配 1 个 Chrome 进程，满 90 次空闲自动轮换释放内存）
  const poolSizeFor = (lanes) => (opts.headed ? 1 : Math.min(4, Math.max(1, Math.ceil(lanes / 4))));
  const poolSlots = [];

  const ensurePoolBrowser = async (slotIdx) => {
    if (stop.flag) return null;
    let entry = poolSlots[slotIdx];
    if (
      entry &&
      entry.browser &&
      !entry.disconnected &&
      entry.browser.connected !== false &&
      !(entry.totalUsed >= POOL_BROWSER_RECYCLE_USES && entry.activeContexts <= 0)
    ) {
      return entry;
    }
    if (entry && entry.opening) return entry.opening;
    const profileDir = poolWorkerProfileDir(slotIdx + 1);
    const opening = (async () => {
      if (entry && entry.browser) {
        const at = Array.isArray(stop.browsers) ? stop.browsers.indexOf(entry.browser) : -1;
        if (at >= 0) stop.browsers.splice(at, 1);
        try { await entry.browser.close(); } catch (e) {}
      }
      removeDir(profileDir);
      fs.mkdirSync(profileDir, { recursive: true });
      const browser = await launchBrowserWhenFree(
        profileDir,
        !!opts.headed,
        (ms) => sleep(ms, () => stop.flag),
        () => stop.flag,
      );
      if (!browser) return null;
      const nextEntry = {
        browser,
        profileDir,
        disconnected: false,
        opening: null,
        activeContexts: 0,
        totalUsed: 0,
      };
      poolSlots[slotIdx] = nextEntry;
      if (!Array.isArray(stop.browsers)) stop.browsers = [];
      if (!stop.browsers.includes(browser)) stop.browsers.push(browser);
      browser.on('disconnected', () => {
        nextEntry.disconnected = true;
        const at = stop.browsers.indexOf(browser);
        if (at >= 0) stop.browsers.splice(at, 1);
      });
      return nextEntry;
    })();
    poolSlots[slotIdx] = Object.assign(entry || { profileDir, activeContexts: 0, totalUsed: 0 }, { opening });
    try {
      return await opening;
    } finally {
      if (poolSlots[slotIdx]) poolSlots[slotIdx].opening = null;
    }
  };

  const closeAllPoolBrowsers = async () => {
    const items = poolSlots.splice(0);
    for (const item of items) {
      if (!item) continue;
      if (item.browser) {
        const at = Array.isArray(stop.browsers) ? stop.browsers.indexOf(item.browser) : -1;
        if (at >= 0) stop.browsers.splice(at, 1);
        try {
          await Promise.race([
            Promise.resolve(item.browser.close()).catch(() => {}),
            sleep(5000),
          ]);
        } catch (e) {}
      }
      if (item.profileDir) {
        try { await removeDirLater(item.profileDir); } catch (e) {}
      }
    }
  };

  // 3. 单飞人工验证窗口：一旦检测到 AWS WAF 202 / 验证码挑战，立即单飞弹出 1 个有头窗口交由用户完成，严禁靠中间态 cookie 假放行
  let wafFlight = null;
  let batchAbortError = '';

  const runHumanVerifyWindow = async (log, publish) => {
    const verifyProxy = pickNextProxy();
    log('  [验证] 检测到 AWS WAF 人机验证，正在弹出验证窗口（手动完成后跨房间永久共享新 Cookie）...');
    publish({ phase: 'challenge', message: '请在弹出窗口完成人机验证' });
    const verifyProfileDir = SHARED_PROFILE_DIR;
    fs.mkdirSync(verifyProfileDir, { recursive: true });
    const browser = await launchBrowserWhenFree(
      verifyProfileDir,
      true,
      (ms) => sleep(ms, () => stop.flag),
      () => stop.flag,
      verifyProxy ? ['--proxy-server=' + verifyProxy.serverOrigin] : [],
    );
    if (!browser) return { ok: false };
    if (!Array.isArray(stop.browsers)) stop.browsers = [];
    stop.browsers.push(browser);
    try {
      const pages = await browser.pages();
      const page = pages[0] || await browser.newPage();
      if (verifyProxy && (verifyProxy.username || verifyProxy.password)) {
        await page.authenticate({ username: verifyProxy.username, password: verifyProxy.password });
      }
      // 先清掉旧 IP 残留的失效 aws-waf-token，避免验证窗首屏携带旧票据反复冲突
      let cleanClient = null;
      try {
        cleanClient = await page.createCDPSession();
        const { cookies } = await cleanClient.send('Network.getAllCookies');
        for (const c of (cookies || [])) {
          if (c && c.name === 'aws-waf-token') {
            await cleanClient.send('Network.deleteCookies', {
              name: c.name,
              domain: c.domain,
              path: c.path || '/',
            }).catch(() => {});
          }
        }
      } catch (e) {} finally {
        if (cleanClient) {
          try { await cleanClient.detach(); } catch (err) {}
        }
      }

      await page.setExtraHTTPHeaders({ 'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8' });
      await page.evaluateOnNewDocument(MEDIA_HOOK);
      await limitTraffic(page, true);
      let mainDoc451 = false;
      page.on('response', (resp) => {
        try {
          const req = resp.request();
          if (req.resourceType() === 'document' && resp.frame() === page.mainFrame()) {
            if (resp.status() === 451 || /restrict-country/i.test(resp.url())) {
              mainDoc451 = true;
            }
          }
        } catch (e) {}
      });
      try {
        await page.goto(pageUrl, { waitUntil: 'domcontentloaded', timeout: 90000 });
      } catch (e) {
        if (!browser.connected || page.isClosed() || browserGone(e)) {
          log('  [验证] 验证窗口已关闭，停止本轮验证。');
          return { ok: false, closedByUser: true };
        }
      }
      await revealBrowserWindow(page);
      await sleep(HEADED_AFTER_REVEAL_MS, () => stop.flag);

      const t0 = Date.now();
      while (!stop.flag && Date.now() - t0 < HUMAN_VERIFY_TIMEOUT_MS) {
        if (!browser.connected || page.isClosed()) {
          log('  [验证] 验证窗口已手动关闭，停止后续弹窗。');
          return { ok: false, closedByUser: true };
        }
        if (mainDoc451) {
          log('  [受限] 当前 IP 所在地区被币安国际站限制（HTTP 451 / 受限地区），请切换香港/新加坡/日本等节点后重试。');
          return { ok: false, regionBlocked: true };
        }
        let view = null;
        try {
          view = await page.evaluate(inspectSquarePageDom);
        } catch (e) {
          if (!browser.connected || page.isClosed() || browserGone(e)) {
            log('  [验证] 验证窗口已手动关闭，停止后续弹窗。');
            return { ok: false, closedByUser: true };
          }
          await sleep(1000, () => stop.flag);
          continue;
        }
        if (view && view.regionBlocked) {
          log('  [受限] 当前 IP 所在地区被币安国际站限制（如美国节点），请切换香港/新加坡/日本等节点后重试。');
          return { ok: false, regionBlocked: true };
        }
        // 必须等到真实广场直播页面渲染就绪（view.hasApp 为真），绝不凭中间态 cookie 提前判过
        if (view && view.hasApp) {
          await sleep(1000, () => stop.flag);
          let client = null;
          try {
            client = await page.createCDPSession();
            const { cookies } = await client.send('Network.getAllCookies');
            mergeFreshKeepCookies(cookies);
            saveSharedWafSeeds(cookies);
            const freshAll = sanitizeAllBinanceCookies(cookies);
            if (freshAll.length) seedBag.all = freshAll;
          } catch (e) {} finally {
            if (client) {
              try { await client.detach(); } catch (err) {}
            }
          }
          log('  [验证] 人机验证已通过且广场页面已就绪，已刷新全局共享验证 Cookie。');
          return { ok: true };
        }
        await sleep(1000, () => stop.flag);
      }
      return { ok: false };
    } finally {
      const at = stop.browsers.indexOf(browser);
      if (at >= 0) stop.browsers.splice(at, 1);
      try { await browser.close(); } catch (e) {}
      try { pruneProfile(verifyProfileDir); } catch (e) {}
    }
  };

  const dropRejectedWafFromMemory = (badWaf) => {
    const val = String(badWaf || '').trim();
    if (!val) return;
    dropSharedWafSeed(val);
    if (Array.isArray(seedBag.keep)) {
      seedBag.keep = seedBag.keep.filter((c) => !(c && c.name === 'aws-waf-token' && c.value === val));
    }
    if (Array.isArray(seedBag.all)) {
      seedBag.all = seedBag.all.filter((c) => !(c && c.name === 'aws-waf-token' && c.value === val));
    }
  };

  const refreshWafOnce = async (log, publish, rejectedWaf) => {
    if (batchAbortError) return { ok: false, aborted: true };
    if (wafFlight) {
      publish({ phase: 'challenge', message: '等待在弹出窗口完成人机验证' });
      return wafFlight;
    }
    wafFlight = (async () => {
      if (stop.flag || batchAbortError) return { ok: false, aborted: true };
      if (rejectedWaf) dropRejectedWafFromMemory(rejectedWaf);
      const res = await runHumanVerifyWindow(log, publish);
      if (!res.ok && !stop.flag) {
        if (res.regionBlocked && !hasProxies) {
          batchAbortError = '当前 IP 地区受限，请切换非美节点';
          queue.length = 0;
        } else if (res.closedByUser || !res.regionBlocked) {
          batchAbortError = res.closedByUser ? '验证窗口已关闭，验证未完成' : '人机验证超时未通过';
          queue.length = 0;
        }
      }
      return res;
    })().finally(() => {
      wafFlight = null;
    });
    return wafFlight;
  };

  let laneCap = opts.mint > 0 ? opts.mint : MINT_CONCURRENCY;
  let targetThreads = opts.threads;
  const queue = [];
  // 全席位强制 clear: true（只注入 aws-waf-token，绝不跨席位共享 bnc-uuid / BNC_FV_KEY 设备指纹 Cookie）
  for (let i = 1; i <= opts.threads; i++) queue.push({ i, clear: true, tries: 0 });
  let inflight = 0;
  let lanesAlive = 0;
  const mintingIds = new Set();

  const takeJob = () => {
    if (stop.flag) return null;
    while (queue.length && queue[0].i > targetThreads) queue.shift();
    if (!queue.length) return null;
    const job = queue.shift();
    inflight += 1;
    mintingIds.add(job.i);
    return job;
  };

  const finishJob = (job, retry) => {
    if (!job) return;
    inflight = Math.max(0, inflight - 1);
    mintingIds.delete(job.i);
    if (!retry || stop.flag || job.i > targetThreads) return;
    job.tries += 1;
    // 允许最多 6 次重排补领，避免偶发 WAF 轮换或 429 限流直接造成永久 error 缺席
    const cap = job.rateLimited ? 8 : 6;
    if (job.tries < cap) {
      queue.push(job);
    } else if (pubs[job.i]) {
      pubs[job.i].publish({ phase: 'error', message: job.lastReason || '多次重试未拿到票据' });
    }
  };

  const seats = [];
  const holdJobs = new Set();
  let anyHoldFailed = false;
  let activeHolds = 0;
  const hasProxies = loadProxyPool().length > 0;
  const gateConcurrency = hasProxies ? 16 : HANDSHAKE_CONCURRENCY;
  const gateGapMs = hasProxies ? 65 : HANDSHAKE_GAP_MS;
  const handshakeGate = createSmoothThrottle({
    concurrency: gateConcurrency,
    gapMs: gateGapMs,
  });

  const liveInRoomCount = () => seats.reduce((acc, s) => acc + (s && s.isLive && !s.retire ? 1 : 0), 0);
  const pendingJoinCount = () => seats.reduce((acc, s) => acc + (s && !s.isLive && !s.retire ? 1 : 0), 0);

  const keepaliveMeta = {
    mode: 'welded',
    stage: 'joining',
    gateConcurrency,
    gateGapMs,
    heartbeatSec: 5,
    statusSyncSec: 10,
    deadTimeoutSec: Math.round(WS_DEAD_THRESHOLD_MS / 1000),
    chromeClosed: false,
  };
  const syncKeepaliveMeta = (patch) => {
    if (patch) Object.assign(keepaliveMeta, patch);
    const inRoom = liveInRoomCount();
    const joining = queue.length > 0 || inflight > 0 || pendingJoinCount() > 0;
    keepaliveMeta.stage = (joining && inRoom < targetThreads) ? 'joining' : 'welded';
    keepaliveMeta.chromeClosed = !poolSlots.some((item) => item && (item.browser || item.opening));
    if (onKeepaliveMeta) onKeepaliveMeta(Object.assign({}, keepaliveMeta));
  };
  syncKeepaliveMeta();

  const armedIds = new Set();
  const durationOver = () => opts.durationS > 0 && Date.now() - startedAt >= opts.durationS * 1000;
  const threadsFile = process.env.HANG_THREADS_FILE || '';
  const holdingIds = new Set();
  let seenStamp = '';

  const readTarget = () => {
    if (!threadsFile) return { count: targetThreads, stamp: seenStamp, mint: 0 };
    try {
      return parseThreadsSpec(fs.readFileSync(threadsFile, 'utf8'), targetThreads);
    } catch (e) {
      return { count: targetThreads, stamp: seenStamp, mint: 0 };
    }
  };

  const ensurePub = (i) => {
    if (pubs[i]) return;
    if (!uas[i - 1]) uas[i - 1] = pickUserAgent(installedChromeVersion());
    const ua = uas[i - 1];
    pubs[i] = makeThreadPub(i, ua && ua.full ? ua.full : '');
  };

  const retireSeat = (seat) => {
    if (!seat || seat.retire) return;
    seat.retire = true;
    if (holdingIds.has(seat.threadId)) {
      if (typeof seat.drop === 'function') seat.drop();
      return;
    }
    armedIds.delete(seat.threadId);
    const at = seats.indexOf(seat);
    if (at >= 0) seats.splice(at, 1);
    seat.pub.resetIdentity();
    seat.pub.publish({ phase: 'stopped', message: '已减少' });
  };

  const sweepAbove = (count) => {
    for (let i = queue.length - 1; i >= 0; i--) {
      if (queue[i].i > count) queue.splice(i, 1);
    }
    for (const seat of seats.slice()) {
      if (seat.threadId > count) retireSeat(seat);
    }
    const top = Math.max(targetThreads, pubs.length - 1);
    for (let i = count + 1; i <= top; i++) {
      if (!pubs[i]) continue;
      if (mintingIds.has(i) || holdingIds.has(i) || queue.some((job) => job.i === i) || seats.some((seat) => seat.threadId === i)) continue;
      pubs[i].resetIdentity();
      pubs[i].publish({ phase: 'stopped', message: '已减少' });
    }
  };

  const ensureSlot = (i) => {
    ensurePub(i);
    const seat = seats.find((item) => item.threadId === i);
    if (seat && holdingIds.has(i)) {
      if (seat.retire) seat.retire = false;
      return false;
    }
    if (seat && !mintingIds.has(i)) {
      armedIds.delete(i);
      const at = seats.indexOf(seat);
      if (at >= 0) seats.splice(at, 1);
    }
    if (queue.some((job) => job.i === i) || mintingIds.has(i) || holdingIds.has(i) || seats.some((item) => item.threadId === i) || armedIds.has(i)) {
      return false;
    }
    pubs[i].resetIdentity();
    pubs[i].publish({ phase: 'starting', message: '等待领取' });
    queue.push({ i, clear: true, tries: 0 });
    return true;
  };

  const applyTarget = () => {
    if (stop.flag) return;
    const spec = readTarget();
    const clicked = spec.stamp !== seenStamp;
    if (clicked) {
      seenStamp = spec.stamp;
      if (batchAbortError) batchAbortError = '';
    }
    if (spec.mint > 0 && spec.mint !== laneCap) {
      laneCap = spec.mint;
      opts.mint = spec.mint;
    }
    if (spec.count !== targetThreads) {
      const previous = targetThreads;
      targetThreads = spec.count;
      opts.threads = spec.count;
      console.log('人数调整为 ' + spec.count);
      if (spec.count > previous) {
        for (let i = previous + 1; i <= spec.count; i++) ensureSlot(i);
      }
      syncKeepaliveMeta();
    }
    sweepAbove(spec.count);
    if (clicked) {
      let added = 0;
      for (let i = 1; i <= spec.count; i++) if (ensureSlot(i)) added += 1;
      if (added) console.log('按当前人数补领 ' + added + ' 个');
      syncKeepaliveMeta();
    }
  };

  seenStamp = readTarget().stamp;
  const targetTimer = setInterval(applyTarget, 1000);

  const watchSeat = (seat) => {
    holdingIds.add(seat.threadId);
    activeHolds += 1;
    let jobPromise = null;
    jobPromise = holdOneSeat(WebSocket, seat, opts, stop, startedAt, handshakeGate).then((result) => {
      const keep = result === 'remint' && !stop.flag && !seat.retire && seat.threadId <= targetThreads;
      if (keep) {
        armedIds.delete(seat.threadId);
        const at = seats.indexOf(seat);
        if (at >= 0) seats.splice(at, 1);
        // 断线重领走新鲜随机桌面指纹
        uas[seat.threadId - 1] = pickUserAgent(installedChromeVersion());
        if (!queue.some((job) => job.i === seat.threadId)) {
          queue.push({ i: seat.threadId, clear: true, tries: 0 });
        }
        return false;
      }
      if (seat.retire || (result === 'remint' && seat.threadId > targetThreads)) {
        armedIds.delete(seat.threadId);
        const at = seats.indexOf(seat);
        if (at >= 0) seats.splice(at, 1);
        seat.pub.resetIdentity();
        seat.pub.publish({ phase: 'stopped', message: '已减少' });
        return false;
      }
      if (result === true) anyHoldFailed = true;
      return result === true;
    }).catch((e) => {
      seat.logErr('常驻中断:', scrubSecret(e && e.message ? e.message : e));
      seat.pub.publish({ phase: 'error', message: '常驻中断' });
      anyHoldFailed = true;
      return true;
    }).finally(() => {
      if (jobPromise) holdJobs.delete(jobPromise);
      holdingIds.delete(seat.threadId);
      activeHolds -= 1;
      syncKeepaliveMeta();
    });
    holdJobs.add(jobPromise);
  };

  const armReadySeats = () => {
    for (let idx = seats.length - 1; idx >= 0; idx--) {
      const seat = seats[idx];
      if (seat.threadId > targetThreads) {
        armedIds.delete(seat.threadId);
        seats.splice(idx, 1);
        seat.pub.resetIdentity();
        seat.pub.publish({ phase: 'stopped', message: '已减少' });
      }
    }
    for (const seat of seats) {
      if (armedIds.has(seat.threadId)) continue;
      armedIds.add(seat.threadId);
      if (stop.flag) {
        seat.pub.publish({ phase: 'stopped', message: stop.ended ? '直播已结束' : '已停止' });
        continue;
      }
      if (durationOver()) {
        seat.pub.publish({ phase: 'stopped', message: '已到时长' });
        continue;
      }
      watchSeat(seat);
    }
  };

  const waitSeatResident = async (threadId) => {
    const pub = pubs[threadId];
    if (!pub) return false;
    const deadline = Date.now() + HEADED_RESIDENT_WAIT_MS;
    while (!stop.flag && Date.now() < deadline) {
      if (typeof pub.residentLive === 'function' && pub.residentLive()) return true;
      await sleep(200, () => stop.flag);
    }
    return !!(typeof pub.residentLive === 'function' && pub.residentLive());
  };

  /**
   * 在独立无痕 BrowserContext 中极速领取 1 个游客身份：
   * - 静态 JS 包由 Node 内存 0.1ms 秒回，CSS 免排版空回
   * - MutationObserver 毫秒级自动点「加入」，拿到 live-token 事件直接唤醒关页
   * - 注入独立硬件指纹熵与独立桌面 UA，杜绝多游客指纹同质化
   */
  const claimOneInContext = async (slotIdx, i, clearIdentity) => {
    const pub = pubs[i];
    const tag = `[线程${i}]`;
    const log = (...a) => console.log(tag, ...a);
    const logErr = (...a) => console.error(tag, ...a);
    const wait = (ms) => sleep(ms, () => stop.flag);
    const ua = uas[i - 1] || (uas[i - 1] = pickUserAgent(installedChromeVersion()));
    const proxy = pickNextProxy();

    pub.setHeaded(!!opts.headed);
    pub.publish({ phase: 'loading', message: '打开页面' });

    let revived = false;
    let verifyRetried = false;

    while (!stop.flag && !batchAbortError) {
      const slot = {
        visitorUid: '',
        squareUid: '',
        moonToken: '',
        autoTranslateLang: '',
        roomEnded: false,
        joined: false,
        sawRoomDetail: false,
        sawEnterLiveV2: false,
        gotToken: false,
        wafChallenge: false,
        regionBlocked: false,
        rateLimited: false,
        bizError: '',
        apiHeaders: null,
        cookieHeader: '',
        userAgent: (ua && ua.userAgent) || '',
      };

      let signalResolve = null;
      const wakeSignal = () => {
        const fn = signalResolve;
        signalResolve = null;
        if (fn) fn();
      };
      const waitSignal = (ms) => new Promise((resolve) => {
        if (stop.flag || batchAbortError || slot.gotToken || slot.roomEnded || slot.wafChallenge || slot.regionBlocked || slot.rateLimited) {
          resolve();
          return;
        }
        let settled = false;
        const done = () => {
          if (settled) return;
          settled = true;
          clearTimeout(t);
          if (signalResolve === done) signalResolve = null;
          resolve();
        };
        signalResolve = done;
        const t = setTimeout(done, ms);
      });

      let entry = null;
      let context = null;
      let page = null;
      let deferClose = false;
      try {
        entry = await ensurePoolBrowser(slotIdx);
        if (!entry || !entry.browser || stop.flag) return { got: false, context: null, page: null };
        entry.activeContexts += 1;
        entry.totalUsed += 1;

        context = await entry.browser.createBrowserContext(
          proxy ? { proxyServer: proxy.serverOrigin } : {},
        );
        page = await context.newPage();

        if (proxy && (proxy.username || proxy.password)) {
          await page.authenticate({ username: proxy.username, password: proxy.password });
        }
        const injectList = !clearIdentity && seedBag.all.length ? seedBag.all : seedBag.keep;
        const usedWafCookie = injectList.find((c) => c && c.name === 'aws-waf-token' && c.value);
        const usedWafValue = usedWafCookie ? usedWafCookie.value : '';
        await Promise.all([
          page.setExtraHTTPHeaders({ 'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8' }),
          ua
            ? page.setUserAgent({
                userAgent: ua.userAgent,
                userAgentMetadata: ua.userAgentMetadata,
                platform: ua.platform,
              })
            : Promise.resolve(),
          applyVisitorFingerprintEntropy(page, i * 2654435761),
          injectList.length ? injectCookiesViaCdp(page, injectList) : Promise.resolve(),
          page.evaluateOnNewDocument(WS_HOOK),
          page.evaluateOnNewDocument(MEDIA_HOOK),
          page.evaluateOnNewDocument(AUTO_JOIN_HOOK),
        ]);
        await attachFastMintTraffic(page, !!opts.headed);

        page.on('response', async (resp) => {
          try {
            const url = resp.url();
            const req = resp.request();
            const status = resp.status();
            const headers = resp.headers() || {};
            const isTokenApi = isLiveTokenUrl(url);
            const wafAction = String(headers['x-amzn-waf-action'] || '').toLowerCase();
            const isMainDoc = req.resourceType() === 'document' && resp.frame() === page.mainFrame();

            if (isMainDoc) {
              if (status === 451 || /restrict-country/i.test(url)) {
                slot.regionBlocked = true;
                wakeSignal();
                return;
              }
              if (status === 202 || status === 405 || Boolean(wafAction)) {
                slot.wafChallenge = true;
                wakeSignal();
                return;
              }
            }

            if (/\/bapi\/.*square/i.test(url)) {
              try {
                const extra = pickApiHeaders(req.headers());
                if (Object.keys(extra).length) {
                  slot.apiHeaders = Object.assign({}, slot.apiHeaders || {}, extra);
                }
              } catch (e) {}
            }

            if (url.includes('/square-live/space/room-detail?') && req.method() === 'GET' && status === 200) {
              slot.sawRoomDetail = true;
              try {
                const detailJson = JSON.parse(await resp.text());
                if (classifyRoomLive(detailJson) === 'ended') {
                  slot.roomEnded = true;
                  wakeSignal();
                  return;
                }
              } catch (e) {}
            }

            if (url.includes('/square-live/user-action') && req.method() === 'POST' && status === 200) {
              try {
                if (String(req.postData() || '').includes('ENTER_LIVE_V2')) {
                  slot.sawEnterLiveV2 = true;
                }
              } catch (e) {}
            }

            if (isTokenApi || (/\/bapi\/.*square/i.test(url) && req.method() === 'POST')) {
              try {
                const extra = pickApiHeaders(req.headers());
                if (Object.keys(extra).length) {
                  slot.apiHeaders = Object.assign({}, slot.apiHeaders || {}, extra);
                }
              } catch (e) {}

              if (isTokenApi && status === 429) {
                slot.rateLimited = true;
                wakeSignal();
                return;
              }
              if (
                wafAction === 'captcha' ||
                (isTokenApi && (status === 202 || status === 405 || Boolean(wafAction)))
              ) {
                slot.wafChallenge = true;
                wakeSignal();
                return;
              }

              const body = await resp.text();
              if (isTokenApi && /captcha\.awswaf|human verification|challenge-container/i.test(body)) {
                slot.wafChallenge = true;
                wakeSignal();
                return;
              }

              let parsed;
              try { parsed = JSON.parse(body); } catch (e) {
                if (isTokenApi && (status === 403 || status >= 500)) {
                  slot.bizError = 'HTTP ' + status;
                  wakeSignal();
                }
                return;
              }

              const taken = takeLiveIdentity(parsed);
              if (taken) {
                applyLiveIdentity(slot, taken);
                log(`[live-token] visitorUid=${slot.visitorUid}${proxy ? ' ' + proxy.masked : ''}`);
                pub.publish({
                  visitorUid: slot.visitorUid,
                  squareUid: slot.squareUid,
                  message: '已拿到 live-token',
                });
                wakeSignal();
                return;
              }

              if (isTokenApi && parsed && parsed.code != null && String(parsed.code) !== '000000') {
                const code = String(parsed.code);
                const msg = String(parsed.message || parsed.msg || '');
                if (code === '015002' || code === '000002' || /too many|rate.?limit|限流|请求过多/i.test(msg)) {
                  slot.rateLimited = true;
                } else {
                  slot.bizError = `code=${code}${msg ? ' ' + msg.slice(0, 40) : ''}`;
                }
                wakeSignal();
              }
            }

            if (url.includes('square-im/group/join_group') && req.method() === 'POST') {
              try {
                const extra = pickApiHeaders(req.headers());
                if (Object.keys(extra).length) {
                  slot.apiHeaders = Object.assign({}, slot.apiHeaders || {}, extra);
                }
              } catch (e) {}
              const body = await resp.text();
              try {
                const parsed = JSON.parse(body);
                if (String(parsed.code) === '000000') slot.joined = true;
              } catch (e) {}
            }
          } catch (e) {}
        });

        await page.goto(pageUrl, { waitUntil: 'domcontentloaded', timeout: 45000 });
        if (opts.headed) await revealBrowserWindow(page);

        // 事件驱动快速检测页面就绪 / 票据到达 / WAF 挑战 / 地域限制
        let ready = false;
        let hitChallenge = false;
        let hitRegionBlock = false;
        const readyLimit = opts.headed ? HUMAN_VERIFY_TIMEOUT_MS : FAST_PAGE_READY_MS;
        const waitStart = Date.now();
        while (!stop.flag && !batchAbortError && Date.now() - waitStart < readyLimit) {
          if (slot.gotToken) {
            ready = true;
            break;
          }
          if (slot.regionBlocked) {
            hitRegionBlock = true;
            break;
          }
          if (slot.wafChallenge) {
            hitChallenge = true;
            break;
          }
          if (slot.rateLimited) break;
          let view = null;
          try {
            view = await page.evaluate(inspectSquarePageDom);
          } catch (e) {
            await waitSignal(250);
            continue;
          }
          if (view.regionBlocked) {
            hitRegionBlock = true;
            break;
          }
          if (view.hasChallenge) {
            if (opts.headed) {
              pub.publish({ phase: 'challenge', message: '请在窗口里完成人机验证' });
            } else {
              hitChallenge = true;
              break;
            }
          } else if (view.hasApp) {
            ready = true;
            pub.publish({ phase: 'joining', message: '页面已就绪，正在领票' });
            break;
          }
          await waitSignal(250);
        }

        if (stop.flag) return { got: false, context: null, page: null };

        // 页面已就绪但尚未拿到 token：由 AUTO_JOIN_HOOK + 主动兜底点击双驱动，事件秒级唤醒
        if (ready && !slot.gotToken && !hitChallenge && !hitRegionBlock && !slot.rateLimited) {
          const tokenLimit = opts.headed ? TOKEN_WAIT_MS : FAST_TOKEN_WAIT_MS;
          const t1 = Date.now();
          let manualClicks = 0;
          let bizFailAt = 0;
          while (!slot.gotToken && !stop.flag && !batchAbortError && Date.now() - t1 < tokenLimit) {
            if (slot.regionBlocked) {
              hitRegionBlock = true;
              break;
            }
            if (slot.wafChallenge) {
              hitChallenge = true;
              break;
            }
            if (slot.rateLimited) break;
            if (slot.bizError) {
              if (!bizFailAt) bizFailAt = Date.now();
              else if (Date.now() - bizFailAt >= 1500) break;
            }
            const fromWs = await readIdentityFromPageWs(page);
            if (fromWs && applyLiveIdentity(slot, fromWs)) {
              log('[live-token] 从进房连接提取到票据, visitorUid=' + slot.visitorUid);
              pub.publish({ visitorUid: slot.visitorUid, squareUid: slot.squareUid, message: '已拿到 live-token' });
              break;
            }
            if (manualClicks < 3 && Date.now() - t1 >= 350 + manualClicks * 1200) {
              manualClicks += 1;
              await clickJoin(page, () => {}).catch(() => false);
            }
            await waitSignal(220);
          }
        }

        if (stop.flag) return { got: false, context: null, page: null };

        if (hitRegionBlock || slot.regionBlocked) {
          if (hasProxies) {
            log('当前代理节点地区受限，换下一个代理重试');
            pub.publish({ phase: 'reconnecting', message: '代理地区受限，换节点补领' });
            return { got: 'retry', reason: '代理 IP 地区受限' };
          }
          batchAbortError = '当前 IP 地区受限，请切换非美节点';
          queue.length = 0;
          logErr('当前 IP 所在地区受限（如美国节点被币安国际站限制），停止进房，请切换香港/新加坡/日本等节点后重试。');
          pub.publish({ phase: 'error', message: batchAbortError });
          return { got: false, context: null, page: null };
        }

        if (hitChallenge || slot.wafChallenge) {
          try { await context.close(); } catch (e) {}
          context = null;
          page = null;
          if (entry) {
            entry.activeContexts = Math.max(0, entry.activeContexts - 1);
            entry = null;
          }
          if (verifyRetried) {
            log('验证刷新后仍触发拦截，放回队列稍后再领');
            pub.publish({ phase: 'reconnecting', message: '仍触发验证拦截，稍后重试' });
            return { got: 'retry', reason: '仍触发验证拦截' };
          }
          verifyRetried = true;
          const verifyRes = await refreshWafOnce(log, (patch) => pub.publish(patch), usedWafValue);
          if (!verifyRes || !verifyRes.ok || stop.flag) {
            if (!stop.flag) {
              pub.publish({ phase: 'error', message: batchAbortError || '人机验证未通过' });
            }
            return { got: false, context: null, page: null };
          }
          continue;
        }

        if (slot.rateLimited) {
          log('领票接口触发频控(429)，退避后自动补领');
          pub.publish({ phase: 'reconnecting', message: '接口频控，退避后自动补领' });
          return { got: 'retry', rateLimited: true, reason: '领票接口限流 429' };
        }

        if (slot.roomEnded) {
          noteRoomEnded(stop);
          pub.publish({ phase: 'stopped', message: '直播已结束' });
          return { got: false, context: null, page: null };
        }

        if (slot.gotToken && slot.moonToken && (slot.visitorUid || slot.squareUid)) {
          if (i > targetThreads) {
            pub.resetIdentity();
            pub.publish({ phase: 'stopped', message: '已减少' });
            return { got: false, context: null, page: null };
          }
          if (!slot.userAgent) {
            try {
              const navUa = await page.evaluate(() => navigator.userAgent);
              if (navUa) slot.userAgent = navUa.replace(/HeadlessChrome\//g, 'Chrome/');
            } catch (e) {}
          }
          // 一次性读取 Cookie Header 并实时把最新的 aws-waf-token 滚动写回内存 seedBag！
          slot.cookieHeader = await readCookieHeaderAndSyncSeed(page);

          const builtResident = {
            roomId: opts.roomId,
            sendID: slot.visitorUid || slot.squareUid,
            token: slot.moonToken,
            autoTranslateLang: slot.autoTranslateLang || '',
            userAgent: slot.userAgent || (ua && ua.userAgent) || defaultProbeUa(),
            cookieHeader: slot.cookieHeader,
            apiHeaders: slot.apiHeaders,
            sawRoomDetail: !!slot.sawRoomDetail,
            sawEnterLiveV2: !!slot.sawEnterLiveV2,
            proxy: proxy || null,
          };
          ensureResidentBncUuid(builtResident);

          seats.push({
            threadId: i,
            pageJoined: slot.joined,
            resident: builtResident,
            pub,
            log,
            logErr,
          });
          pub.publish({ phase: 'starting', message: '正在连接常驻' });

          if (opts.headed) {
            await wait(HEADED_JOIN_SETTLE_MS);
            deferClose = true;
            return { got: true, context, page, entry };
          }
          return { got: true, context: null, page: null };
        }

        // 仅当页面已经打开了 square-im WS 连接时才尝试短捕获，否则 0 秒跳过（不再白等 16 秒！）
        const hasOpenWs = page ? await page.evaluate(() => (
          Array.isArray(window.__wsPackets) && window.__wsPackets.length > 0
        )).catch(() => false) : false;

        if (hasOpenWs) {
          const captured = await captureSquareIm(page, () => stop.flag, wait);
          if (stop.flag) return { got: false, context: null, page: null };
          if (captured) {
            const fromUrl = identityFromWsUrl(captured.url);
            if (fromUrl) applyLiveIdentity(slot, fromUrl);
            slot.cookieHeader = await readCookieHeaderAndSyncSeed(page);
            if (fromUrl || buildPacketSender(captured.frames)) {
              const fallbackResident = fromUrl ? {
                roomId: opts.roomId,
                sendID: fromUrl.visitorUid,
                token: fromUrl.moonToken,
                autoTranslateLang: fromUrl.autoTranslateLang || '',
                userAgent: slot.userAgent || (ua && ua.userAgent) || defaultProbeUa(),
                cookieHeader: slot.cookieHeader,
                apiHeaders: slot.apiHeaders,
                sawRoomDetail: !!slot.sawRoomDetail,
                sawEnterLiveV2: !!slot.sawEnterLiveV2,
                proxy: proxy || null,
              } : null;
              if (fallbackResident) ensureResidentBncUuid(fallbackResident);
              seats.push({
                threadId: i,
                pageJoined: slot.joined,
                url: captured.url,
                captured,
                resident: fallbackResident,
                pub,
                log,
                logErr,
              });
              pub.publish({ phase: 'starting', message: '正在连接常驻' });
              if (opts.headed) {
                await wait(HEADED_JOIN_SETTLE_MS);
                deferClose = true;
                return { got: true, context, page, entry };
              }
              return { got: true, context: null, page: null };
            }
          }
        }

        const failReason = slot.bizError
          ? ('领票返回 ' + slot.bizError)
          : (!ready ? '页面加载超时' : '本轮未拿到 live-token');
        log(failReason + '，放回队列自动补领');
        pub.publish({ phase: 'reconnecting', message: failReason + '，等待补领' });
        return { got: 'retry', reason: failReason };
      } catch (e) {
        if (stop.flag) return { got: false, context: null, page: null };
        if (!revived && browserGone(e)) {
          revived = true;
          if (poolSlots[slotIdx]) poolSlots[slotIdx].disconnected = true;
          log('共享领票浏览器重连，重试本席位领取');
          continue;
        }
        const live = await readRoomLive(opts.roomId, true);
        if (live === 'ended' || stop.ended) {
          noteRoomEnded(stop);
          pub.publish({ phase: 'stopped', message: '直播已结束' });
          return { got: false, context: null, page: null };
        }
        const errText = scrubSecret(e && e.message ? e.message : e);
        log('领票异常（' + errText + '），放回队列稍后补领');
        pub.publish({ phase: 'reconnecting', message: '领票重试中' });
        return { got: 'retry', reason: errText };
      } finally {
        if (!deferClose) {
          if (context) {
            try { await context.close(); } catch (e) {}
          }
          if (entry) {
            entry.activeContexts = Math.max(0, entry.activeContexts - 1);
          }
        }
      }
    }
    return { got: false, context: null, page: null };
  };

  const mintLane = async (lane, totalPoolSlots) => {
    lanesAlive += 1;
    const slotIdx = (lane - 1) % totalPoolSlots;
    let held = null;
    if (lane === 1) {
      const at = queue.findIndex((job) => job.i === 1);
      if (at >= 0) {
        inflight += 1;
        held = queue.splice(at, 1)[0];
        mintingIds.add(held.i);
      }
    }
    try {
      if (lane > 1) {
        // 冷启动预热闸：第 1 路首次加载时先用最多 2.6s 把前端 JS 包灌入 Node 内存，避免多路同时重复拉取几十 MB 静态包
        const warmStart = Date.now();
        while (!stop.flag && staticJsCache.size < 6 && Date.now() - warmStart < 2600) {
          await sleep(120, () => stop.flag);
        }
        await sleep(Math.min(1200, (lane - 1) * 90), () => stop.flag);
      }
      while (!stop.flag && !batchAbortError) {
        if (!held) {
          // 领票与单道握手平滑闸反压：排队等入组握手的票据达阈值时微停领新票，确保每张 moonToken 现领现连不过期
          while (!stop.flag && !batchAbortError && pendingJoinCount() >= Math.max(16, laneCap * 3)) {
            await sleep(100, () => stop.flag || Boolean(batchAbortError));
          }
          held = takeJob();
          if (!held) {
            if (inflight === 0 && !queue.length) break;
            await sleep(80, () => stop.flag || Boolean(batchAbortError));
            continue;
          }
        }
        const job = held;
        const result = await claimOneInContext(slotIdx, job.i, job.clear);
        const got = result && result.got;
        const holdCtx = result && result.context;
        const holdEntry = result && result.entry;
        armReadySeats();
        syncKeepaliveMeta();

        if (holdCtx) {
          const live = await waitSeatResident(job.i);
          const tag = '[线程' + job.i + ']';
          if (live) console.log(tag, '常驻已连上, 关闭有头领取上下文');
          else console.log(tag, '等待常驻超时, 关闭有头领取上下文');
          try { await holdCtx.close(); } catch (e) {}
          if (holdEntry) holdEntry.activeContexts = Math.max(0, holdEntry.activeContexts - 1);
          if (!stop.flag) await sleep(HEADED_JOB_GAP_MS, () => stop.flag);
        }

        let retry = false;
        let backoffMs = 0;
        if (got === 'retry') {
          retry = true;
          job.rateLimited = !!(result && result.rateLimited);
          job.lastReason = (result && result.reason) || '';
          backoffMs = job.rateLimited
            ? (4000 + Math.floor(Math.random() * 2500))
            : (600 + Math.floor(Math.random() * 600));
        } else if (got) {
          job.rateLimited = false;
          job.lastReason = '';
        }
        finishJob(job, retry);
        held = null;
        if (backoffMs > 0) await sleep(backoffMs, () => stop.flag);
      }
    } catch (e) {
      console.error('领取通道 ' + lane + ' 出错:', scrubSecret(e && e.message ? e.message : e));
    } finally {
      if (held) finishJob(held, !stop.flag);
      lanesAlive -= 1;
    }
  };

  const runMintWave = async () => {
    const needed = queue.length;
    if (!needed || stop.flag) return;
    const lanes = Math.max(1, Math.min(needed, laneCap));
    const poolCount = poolSizeFor(lanes);
    await Promise.all(Array.from({ length: lanes }, (_, index) => mintLane(index + 1, poolCount)));
    await closeAllPoolBrowsers();
  };

  const initialLanes = Math.max(1, Math.min(opts.threads, laneCap));
  console.log(initialLanes <= 1
    ? '数据包模式: 串行无痕领取, 领完一个即常驻一个, 共 ' + opts.threads + ' 个身份'
    : '数据包模式: 最多 ' + initialLanes + ' 路无痕上下文并发领取, 领到一个即常驻一个, 共 ' + opts.threads + ' 个身份');

  try {
    await runMintWave();
    syncKeepaliveMeta();
    console.log(stop.flag
      ? '领取用的浏览器已关闭。'
      : (holdJobs.size || activeHolds > 0
        ? '领取用的浏览器已全部关闭（0 Chrome 内存驻留）, 已入组席位进入单连接双频焊死保活。'
        : '浏览器已关闭。'));

    const publishBatchAbort = () => {
      if (!batchAbortError || stop.flag) return;
      for (let i = 1; i <= targetThreads; i++) {
        if (!pubs[i]) continue;
        if (holdingIds.has(i) || armedIds.has(i) || seats.some((seat) => seat.threadId === i)) continue;
        pubs[i].publish({ phase: 'error', message: batchAbortError });
      }
    };
    publishBatchAbort();

    // 稳态焊死保活主循环（零主动周期断线换血；仅在动态上调人数或真实断线/2002挤线触发补领时才按需拉起领票池并在领完后立即关净 Chrome）
    while (!stop.flag && !durationOver()) {
      applyTarget();

      if (!batchAbortError && queue.length && lanesAlive === 0) {
        if (stop.flag) break;
        syncKeepaliveMeta();
        await runMintWave();
        publishBatchAbort();
        syncKeepaliveMeta();
        if (queue.length && !batchAbortError) await sleep(1500, () => stop.flag);
        continue;
      }
      if ((batchAbortError || !queue.length) && lanesAlive === 0 && activeHolds === 0) {
        break;
      }
      syncKeepaliveMeta();
      await sleep(200, () => stop.flag);
    }
  } finally {
    clearInterval(targetTimer);
    await closeAllPoolBrowsers();
  }

  for (let i = 1; i <= opts.threads; i++) {
    if (!pubs[i]) continue;
    const held = seats.some((seat) => seat.threadId === i);
    const waiting = queue.some((job) => job.i === i);
    if (stop.flag) {
      if (!armedIds.has(i)) pubs[i].publish({ phase: 'stopped', message: stop.ended ? '直播已结束' : '已停止' });
      continue;
    }
    if (batchAbortError && !held && !armedIds.has(i)) {
      pubs[i].publish({ phase: 'error', message: batchAbortError });
      continue;
    }
    if (!held && !waiting && pubs[i].phase() === 'starting') {
      pubs[i].publish({ phase: 'stopped', message: '未领取' });
    }
  }
  if (!stop.flag && (batchAbortError || (!seats.length && activeHolds === 0))) process.exitCode = 1;
  const remainingFailed = (await Promise.all([...holdJobs])).some(Boolean);
  if ((anyHoldFailed || remainingFailed) && !stop.flag) process.exitCode = 1;
}

// ==================== 自检套件（--self-test） ====================

function runPacketSelfTest() {
  const login = JSON.stringify({ reqIdentifier: 1003, token: 'secret-token', operationID: 'login' });
  const ping = (id) => JSON.stringify({
    reqIdentifier: 101,
    token: 'secret-token',
    sendID: 'visitor',
    operationID: id,
    msgIncr: '1',
  });
  const sender = buildPacketSender([
    { opcode: 1, payloadData: login, at: 1000 },
    { opcode: 1, payloadData: ping('a'), at: 6000 },
    { opcode: 1, payloadData: ping('b'), at: 11000 },
  ]);
  if (!sender || sender.kind !== 'json' || sender.intervalMs !== 5000) {
    console.error('json 心跳选择失败');
    process.exitCode = 1;
    return;
  }
  const fake = { last: '', send(data) { this.last = data; } };
  sender.send(fake);
  const sent = JSON.parse(fake.last);
  if (sent.reqIdentifier !== 101 || sent.token !== 'secret-token' || sent.operationID === 'b') {
    console.error('json 心跳刷新失败');
    process.exitCode = 1;
    return;
  }
  const raw = Buffer.from([1, 2, 3, 4]).toString('base64');
  const rawSender = buildPacketSender([
    { opcode: 2, payloadData: raw, at: 1000 },
    { opcode: 2, payloadData: raw, at: 6000 },
  ]);
  const bin = { last: null, send(data) { this.last = data; } };
  rawSender.send(bin);
  if (rawSender.kind !== 'raw' || !Buffer.isBuffer(bin.last) || !bin.last.equals(Buffer.from([1, 2, 3, 4]))) {
    console.error('二进制心跳回放失败');
    process.exitCode = 1;
    return;
  }
  const picked = packetHeaders({
    cookie: 'aws-waf-token=abc',
    'user-agent': 'Chrome',
    'sec-websocket-protocol': 'chat, json',
  });
  if (picked.headers.Cookie !== 'aws-waf-token=abc' || picked.protocols.join(',') !== 'chat,json') {
    console.error('握手头整理失败');
    process.exitCode = 1;
    return;
  }
  const resident = buildResidentSender({
    roomId: '47488774149969',
    sendID: 'visitor',
    token: 'secret-token',
    userAgent: '138.0.7204.183',
  });
  if (!/Mozilla\/5\.0.*Chrome\/138\.0\.7204\.183/.test(resident.headers['User-Agent'])) {
    console.error('裸版本号没有规范化为完整 User-Agent');
    process.exitCode = 1;
    return;
  }
  const opened = [];
  const sock = { send(data) { opened.push(JSON.parse(data)); } };
  resident.open(sock);
  resident.send(sock);
  resident.send(sock);
  if (resident.kind !== 'resident' || resident.intervalMs !== 10000 || opened.length !== 4) {
    console.error('常驻心跳帧数量不对');
    process.exitCode = 1;
    return;
  }
  if (opened[0].reqIdentifier !== 1001 || opened[1].reqIdentifier !== 4301 || opened[2].reqIdentifier !== 4303) {
    console.error('常驻心跳类型不对');
    process.exitCode = 1;
    return;
  }
  if (!opened[0].data || opened[2].operationID === opened[3].operationID || opened[2].token !== 'secret-token') {
    console.error('常驻心跳没有刷新操作号');
    process.exitCode = 1;
    return;
  }
  // 验证未收到 4304 前不塞随机假 hash，收到 4304 后原样回传 field 3 hash
  if (extractProtoStringField(opened[2].data, 2) !== '') {
    console.error('未收到 4304 前 4303 不应伪造随机 hash');
    process.exitCode = 1;
    return;
  }
  const push4304Payload = Buffer.concat([
    encodeVarintField(1, '47488774149969'),
    encodeStringField(3, 'real-hash-xyz'),
  ]).toString('base64');
  const pushEvt = resident.inspectIncoming(JSON.stringify({ reqIdentifier: 4304, data: push4304Payload }));
  if (!pushEvt || pushEvt.type !== 'status_push' || pushEvt.hash !== 'real-hash-xyz') {
    console.error('4304 麦位快照 hash 提取失败');
    process.exitCode = 1;
    return;
  }
  resident.send(sock);
  if (extractProtoStringField(opened[4].data, 2) !== 'real-hash-xyz') {
    console.error('4303 未原样回传服务端 4304 hash');
    process.exitCode = 1;
    return;
  }
  resident.ping(sock);
  if (opened[5].reqIdentifier !== 101 || opened[5].data !== '') {
    console.error('101 双频保活 ping 帧异常');
    process.exitCode = 1;
    return;
  }
  const kickedEvt = resident.inspectIncoming(JSON.stringify({ reqIdentifier: 2002, errCode: 1005 }));
  if (!kickedEvt || kickedEvt.type !== 'kicked' || kickedEvt.errCode !== '1005') {
    console.error('2002 OnKickedOffline 识别失败');
    process.exitCode = 1;
    return;
  }

  if (reconnectPlan('close', false) !== 'remint' || reconnectPlan('fail', true) !== 'retry' || reconnectPlan('stop', false) !== 'stop' || reconnectPlan('duration', false) !== 'stop') {
    console.error('断线后应放弃旧身份并重新领取');
    process.exitCode = 1;
    return;
  }
  const spec = parseThreadsSpec('8\n171000-ab', 1);
  const specWithMint = parseThreadsSpec('120\n171000-cd\n10', 1);
  if (
    spec.count !== 8 || spec.stamp !== '171000-ab' || spec.mint !== 0 ||
    specWithMint.count !== 120 || specWithMint.stamp !== '171000-cd' || specWithMint.mint !== 10 ||
    parseThreadsSpec('0', 3).count !== 3 || parseThreadsSpec('', 4).count !== 4
  ) {
    console.error('人数调整解析失败');
    process.exitCode = 1;
    return;
  }
  const bo1 = computeReconnectBackoffMs(1, false);
  const bo4 = computeReconnectBackoffMs(4, false);
  const boRl = computeReconnectBackoffMs(2, true);
  if (
    WS_DEAD_THRESHOLD_MS !== 30000 ||
    bo1 < 1500 || bo1 > 2500 ||
    bo4 < 12000 || bo4 > 13000 ||
    boRl < 20000 || boRl > 75000
  ) {
    console.error('30s 假死阈值或指数退避重连参数异常');
    process.exitCode = 1;
    return;
  }
  const pubTest = makeThreadPub(1, '145.0.0.0');
  if (pubTest.getReconnects() !== 0 || pubTest.incReconnects() !== 1 || pubTest.incReconnects() !== 2) {
    console.error('历史累计重连计数自检失败');
    process.exitCode = 1;
    return;
  }
  // 验证 ws@8 在 CONNECTING 阶段调用 detachSocket 不会触发未捕获 error 崩溃
  const EventEmitter = require('events');
  const fakeConnectingWs = Object.assign(new EventEmitter(), {
    readyState: 0,
    terminated: false,
    terminate() {
      this.terminated = true;
      this.emit('error', new Error('WebSocket was closed before the connection was established'));
    },
  });
  fakeConnectingWs.on('message', () => { throw new Error('摘除后不应再触发业务监听'); });
  detachSocket(fakeConnectingWs, { CONNECTING: 0, OPEN: 1, CLOSED: 3 }, { immediate: true });
  fakeConnectingWs.emit('message', '{}');
  if (!fakeConnectingWs.terminated) {
    console.error('CONNECTING 态 WebSocket 安全摘除失败');
    process.exitCode = 1;
    return;
  }
  const resUuidObj = {
    roomId: '47488774149969',
    sendID: 'v1',
    token: 't1',
    cookieHeader: 'aws-waf-token=w1',
  };
  const uFirst = ensureResidentBncUuid(resUuidObj);
  const uSecond = ensureResidentBncUuid(resUuidObj);
  const builtHdrs = buildLiveHttpHeaders(resUuidObj);
  if (!uFirst || uFirst !== uSecond || builtHdrs['bnc-uuid'] !== uFirst || !String(builtHdrs.cookie || '').includes('bnc-uuid=' + uFirst)) {
    console.error('游客席位全链路 bnc-uuid 一致性校验失败');
    process.exitCode = 1;
    return;
  }
  for (const [seed, raw] of [[0, 0xffffffff], [37 * 2654435761, 0x80000001], [-12345, 0xdeadbeef], [300 * 2654435761, 0]]) {
    const fp = pickVisitorFingerprintProfile(seed, raw);
    if (!fp || fp.rand < 0 || !fp.vw || !fp.vh || !fp.glVendor || !fp.glRenderer || !fp.cores || !fp.mem || !fp.dpr) {
      console.error('硬件指纹无符号取模校验失败');
      process.exitCode = 1;
      return;
    }
  }
  if (!sharedLaneShouldDefer(true, 2) || sharedLaneShouldDefer(true, 1) || sharedLaneShouldDefer(false, 2)) {
    console.error('单线程补人不应改到原浏览器配置');
    process.exitCode = 1;
    return;
  }
  const enter = Buffer.from(opened[0].data, 'base64');
  if (enter[0] !== 10 || enter[1] !== 14 || !enter.toString('utf8').includes(opened[0].operationID)) {
    console.error('常驻进房数据没有带上同一操作号');
    process.exitCode = 1;
    return;
  }
  if (opened[0].operationID === opened[1].operationID) {
    console.error('常驻进房和订阅用了同一个操作号');
    process.exitCode = 1;
    return;
  }
  if (scrubSecret(resident.url).includes('secret-token')) {
    console.error('常驻地址没有脱敏');
    process.exitCode = 1;
    return;
  }
  const apiHeaders = pickApiHeaders({
    ClientType: 'web',
    'device-info': 'device',
    cookie: 'aws-waf-token=secret',
    token: 'secret-token',
  });
  if (apiHeaders.clienttype !== 'web' || apiHeaders['device-info'] !== 'device' || apiHeaders.cookie || apiHeaders.token) {
    console.error('接口头筛选失败');
    process.exitCode = 1;
    return;
  }
  const hidden = scrubSecret('dial wss://square-im.example/ws?token=secret failed via http://u:myPass@1.2.3.4:8080');
  if (hidden.includes('wss://') || hidden.includes('secret') || hidden.includes('myPass')) {
    console.error('日志脱敏失败');
    process.exitCode = 1;
    return;
  }
  if (isThreadProfileName('.chrome-profile') || !isThreadProfileName('.chrome-profile-2')) {
    console.error('线程配置目录匹配错误');
    process.exitCode = 1;
    return;
  }
  if (!isMintProfileName('.chrome-profile-mint') || !isMintProfileName('.chrome-profile-mint-4') || isMintProfileName('.chrome-profile-mint-4-9')) {
    console.error('领取配置目录匹配错误');
    process.exitCode = 1;
    return;
  }
  if (!isTokenFileName('live_token_response.3.json') || isTokenFileName('live_token_response.json')) {
    console.error('token 文件匹配错误');
    process.exitCode = 1;
    return;
  }
  const agents = randomUserAgents(4);
  if (agents.length !== 4 || agents[0] !== null || !agents[1] || !agents[1].full || agents[1].full === agents[2].full) {
    console.error('线程 1 应沿用浏览器自己的 UA');
    process.exitCode = 1;
    return;
  }
  if (librarySize(installedChromeVersion()) < 500) {
    console.error('UA 库太小');
    process.exitCode = 1;
    return;
  }
  const wide = randomUserAgents(40);
  const versions = new Set(wide.slice(1).map((agent) => agent.full));
  if (versions.size < 39 || wide.slice(1).some((agent) => !/Windows NT 10\.0/.test(agent.userAgent) || /Edg\/|OPR\/|Firefox/.test(agent.userAgent))) {
    console.error('UA 库没有给出足够多的 Windows Chrome');
    process.exitCode = 1;
    return;
  }
  const req = (type, url) => ({ resourceType: () => type, url: () => url });
  if (!shouldBlockRequest(req('websocket', 'wss://fstream.binance.com/ws/btcusdt'), true)) {
    console.error('行情 WebSocket 未被拦截');
    process.exitCode = 1;
    return;
  }
  if (shouldBlockRequest(req('websocket', 'wss://im.binance.com/square-im?sendID=1'), true)) {
    console.error('square-im 被误拦');
    process.exitCode = 1;
    return;
  }
  if (shouldBlockRequest(req('script', 'https://www.binance.com/static/square/app.js'), true)) {
    console.error('页面脚本被误拦');
    process.exitCode = 1;
    return;
  }
  if (!shouldBlockRequest(req('xhr', 'https://www.binance.com/bntrace?token=abc'), false)) {
    console.error('第三方追踪请求未被拦截');
    process.exitCode = 1;
    return;
  }
  if (shouldBlockRequest(req('xhr', 'https://api.saasexch.com/bapi/fe/usd/sa.gif?project=binance'), false)) {
    console.error('一阶曝光信标 sa.gif 被误拦');
    process.exitCode = 1;
    return;
  }
  if (!shouldBlockRequest(req('image', 'https://www.binance.com/a.png'), false)) {
    console.error('无头图片未被拦截');
    process.exitCode = 1;
    return;
  }
  if (
    classifyRoomLive({ code: '000000', data: { liveStatus: 2 } }) !== 'ended' ||
    classifyRoomLive({ code: '000000', data: { status: 5, liveStatus: 1 } }) !== 'ended' ||
    classifyRoomLive({ code: '000000', data: { liveStatus: 1, status: 2 } }) !== 'live' ||
    classifyRoomLive({ code: '000000', data: {} }) !== 'unknown' ||
    classifyRoomLive({ code: '100001', data: { liveStatus: 2 } }) !== 'unknown' ||
    classifyRoomLive(null) !== 'unknown'
  ) {
    console.error('直播状态判断失败');
    process.exitCode = 1;
    return;
  }
  if (disconnectAction('close', false, 'ended') !== 'ended' || disconnectAction('close', false, 'live') !== 'remint' || disconnectAction('close', false, 'unknown') !== 'remint' || disconnectAction('fail', true, 'ended') !== 'ended') {
    console.error('关播后不应重新领取');
    process.exitCode = 1;
    return;
  }
  if (!sameIdentityReplay(3, 0) || !sameIdentityReplay(10, 4) || sameIdentityReplay(2, 0) || sameIdentityReplay(8, 5)) {
    console.error('一起断开时应先用原身份重连');
    process.exitCode = 1;
    return;
  }
  if (!shouldKeepIdentity(false, '', 1, 0) || shouldKeepIdentity(true, 'connect ETIMEDOUT', 1, 0) || shouldKeepIdentity(true, '', 1, 0) || shouldKeepIdentity(true, '', 3, 0) || shouldKeepIdentity(false, 'connect ETIMEDOUT', 1, 8)) {
    console.error('已经进过房的断线要重新领取');
    process.exitCode = 1;
    return;
  }
  const wave = [];
  rememberDrop(wave, 10000);
  rememberDrop(wave, 20000);
  if (recentDropCount(wave, 21000) !== 2 || recentDropCount(wave, 33000) !== 0) {
    console.error('断开计数窗口错误');
    process.exitCode = 1;
    return;
  }
  const waveStop = {};
  if (noteSeatDrop(waveStop, 1000) !== 1 || noteSeatDrop(waveStop, 2000) !== 2 || noteSeatDrop(waveStop, 15000) !== 1) {
    console.error('同一小波的断开没有累加');
    process.exitCode = 1;
    return;
  }
  if (!transientNet('net::ERR_CONNECTION_CLOSED') || !transientNet({ message: 'Navigation timeout of 90000 ms exceeded' }) || !transientNet('getaddrinfo ENOTFOUND') || !transientNet('idle timeout') || transientNet('未捕获到 live-token')) {
    console.error('网络中断判断失败');
    process.exitCode = 1;
    return;
  }
  if (
    !isLiveTokenUrl('https://www.binance.com/bapi/square/v1/private/square-live/live-token') ||
    !isLiveTokenUrl('https://www.binance.com/bapi/square/v2/friendly/square-live/space/room-detail-with-token') ||
    isLiveTokenUrl('https://www.binance.com/bapi/square/v1/public/square-im/group/join_group')
  ) {
    console.error('live-token 地址识别失败');
    process.exitCode = 1;
    return;
  }
  const sampleId = takeLiveIdentity({ code: '000000', data: { visitorUid: 'u1', squareUid: 's1', moonToken: 'm1' } });
  const nestedId = takeLiveIdentity({
    code: '000000',
    data: {
      roomDetail: { liveStatus: 1, status: 1 },
      liveToken: { visitorUid: 'u_dwt', moonToken: 'm_dwt', autoTranslateLang: 'zh-CN' },
    },
  });
  const canceledId = takeLiveIdentity({
    code: '000000',
    data: {
      roomDetail: { liveStatus: 1, status: 5 },
      liveToken: { visitorUid: 'u_end', moonToken: 'm_end' },
    },
  });
  const badId = takeLiveIdentity({ code: '100001', data: { visitorUid: 'u1', moonToken: 'm1' } });
  const fromWs = identityFromWsUrl('wss://nbstream.binance.com/square-im/msg/stream?sendID=u2&token=m2&platformID=5');
  if (
    !sampleId || sampleId.visitorUid !== 'u1' || sampleId.moonToken !== 'm1' ||
    !nestedId || nestedId.visitorUid !== 'u_dwt' || nestedId.moonToken !== 'm_dwt' || nestedId.roomEnded ||
    !canceledId || !canceledId.roomEnded ||
    badId || !fromWs || fromWs.visitorUid !== 'u2' || fromWs.moonToken !== 'm2'
  ) {
    console.error('live-token / room-detail-with-token 身份解析失败');
    process.exitCode = 1;
    return;
  }
  const roomParsed = parseRoomInput('https://www.binance.com/zh-CN/square/audio?id=47497147302282');
  const roomCspa = parseRoomInput('正在收听币安广场语音直播 https://app.binance.com/uni-qr/cspa/50111081675625?r=abc 速进');
  const roomLivePath = parseRoomInput('https://www.binance.com/zh-CN/square/live/50111081675625');
  if (
    !roomParsed || roomParsed.roomId !== '47497147302282' ||
    !roomCspa || roomCspa.roomId !== '50111081675625' ||
    !roomLivePath || roomLivePath.roomId !== '50111081675625'
  ) {
    console.error('房间链接或分享文案解析失败');
    process.exitCode = 1;
    return;
  }
  const proxyObj = parseProxyLine('192.168.1.10:8080:alice:top:Secret:123');
  if (
    !proxyObj ||
    proxyObj.serverOrigin !== 'http://192.168.1.10:8080' ||
    proxyObj.password !== 'top:Secret:123' ||
    proxyObj.masked.includes('top:Secret') ||
    maskProxyText('http://bob:pw999@10.0.0.2:3128').includes('pw999')
  ) {
    console.error('代理池解析或脱敏失败');
    process.exitCode = 1;
    return;
  }
  const zlib = require('zlib');
  const gzSample = zlib.gzipSync(Buffer.from('{"code":"000000","ok":1}', 'utf8'));
  const brSample = zlib.brotliCompressSync(Buffer.from('{"code":"000000","ok":2}', 'utf8'));
  if (
    decodeHttpBodyBuffer(gzSample, 'gzip') !== '{"code":"000000","ok":1}' ||
    decodeHttpBodyBuffer(brSample, 'br') !== '{"code":"000000","ok":2}'
  ) {
    console.error('HTTP 压缩响应解码自检失败');
    process.exitCode = 1;
    return;
  }
  if (
    !isCacheableStaticJs('https://bin.bnbstatic.com/static/chunks/main-abc123.js') ||
    !isCacheableStaticJs('https://unpkg.bnbstatic.com/react/react.production.min.js') ||
    isCacheableStaticJs('https://edge.sdk.awswaf.com/challenge.js') ||
    isCacheableStaticJs('https://www.binance.com/bapi/square/v2/friendly/square-live/space/room-detail-with-token')
  ) {
    console.error('静态 JS 缓存白名单判断错误');
    process.exitCode = 1;
    return;
  }
  rememberStaticJs('https://bin.bnbstatic.com/static/chunks/test-unit.js', 'application/javascript', Buffer.from('console.log(1);'));
  if (!staticJsCache.has('https://bin.bnbstatic.com/static/chunks/test-unit.js')) {
    console.error('静态 JS 内存缓存写入失败');
    process.exitCode = 1;
    return;
  }
  staticJsCache.clear();
  staticJsCacheBytes = 0;

  const vm = require('vm');
  const evalDom = (mock) => vm.runInNewContext(`(${inspectSquarePageDom.toString()})()`, mock);
  const waf202Dom = evalDom({
    window: { gokuProps: { key: 'x' }, awsWafCookieDomainList: ['binance.com'] },
    location: { hostname: 'www.binance.com', pathname: '/zh-CN/square/audio' },
    document: {
      title: '',
      body: { innerText: '' },
      getElementById: () => null,
      querySelector: () => null,
      querySelectorAll: () => [],
    },
  });
  const usRestrictedDom = evalDom({
    window: {},
    location: { hostname: 'www.binance.com', pathname: '/en/restrict-country' },
    document: {
      title: 'Binance',
      body: { innerText: 'Service suspended for restricted countries' },
      getElementById: (id) => (id === '__APP' ? {} : null),
      querySelector: () => null,
      querySelectorAll: () => [],
    },
  });
  const realSquareDom = evalDom({
    window: { awsWafCookieDomainList: ['binance.com'] },
    location: { hostname: 'www.binance.com', pathname: '/zh-CN/square/audio' },
    document: {
      title: '币安广场',
      body: { innerText: '883 次收听' },
      getElementById: (id) => (id === '__APP' ? {} : null),
      querySelector: () => null,
      querySelectorAll: () => [{ disabled: false, textContent: '加入' }],
    },
  });
  if (
    !waf202Dom.hasChallenge || waf202Dom.hasApp ||
    !usRestrictedDom.regionBlocked || usRestrictedDom.hasApp ||
    !realSquareDom.hasApp || realSquareDom.hasChallenge || realSquareDom.regionBlocked
  ) {
    console.error('AWS WAF 202 / 地域受限 DOM 识别自检失败');
    process.exitCode = 1;
    return;
  }
  console.log('数据包与协议自检通过');
}

// ==================== 入口与看板状态桥 ====================

function startThreads(opts) {
  // 数据包模式全程共享全局 WAF 种子与无痕池，不再为每个新房间在根目录衍生 .chrome-profile-task-<roomId>
  if (!opts.packet) {
    ensureTaskProfile();
    pruneProfile(BASE_PROFILE_DIR);
  } else {
    pruneProfile(SHARED_PROFILE_DIR);
  }
  const tokens = new Map();
  const workerList = [];
  let announced = false;
  let exited = 0;
  let failed = 0;
  let stopping = false;
  let fallbackTimer = null;

  const boardStarted = Date.now();
  const sessionMap = new Map();
  let latestKeepalive = opts.packet
    ? {
        mode: 'welded',
        stage: 'joining',
        gateConcurrency: HANDSHAKE_CONCURRENCY,
        gateGapMs: HANDSHAKE_GAP_MS,
        heartbeatSec: 5,
        statusSyncSec: 10,
        deadTimeoutSec: Math.round(WS_DEAD_THRESHOLD_MS / 1000),
        chromeClosed: false,
      }
    : null;
  let boardTimer = null;
  function flushBoard() {
    if (boardTimer) {
      clearTimeout(boardTimer);
      boardTimer = null;
    }
    const file = process.env.HANG_STATUS_FILE;
    if (!file) return;
    const payload = {
      roomId: opts.roomId,
      threads: opts.threads,
      headed: !!opts.headed,
      startedAt: boardStarted,
      keepalive: latestKeepalive,
      sessions: [...sessionMap.values()].sort((a, b) => a.threadId - b.threadId),
    };
    try {
      writeFileAtomicSync(file, JSON.stringify(payload));
    } catch (e) {}
  }
  function writeBoard() {
    if (boardTimer || !process.env.HANG_STATUS_FILE) return;
    boardTimer = setTimeout(flushBoard, 200);
  }
  function acceptStatus(msg) {
    if (!msg || msg.threadId == null) return;
    if (msg.phase === 'stopped' && msg.message === '已减少') {
      sessionMap.delete(msg.threadId);
      writeBoard();
      return;
    }
    sessionMap.set(msg.threadId, msg);
    writeBoard();
  }
  onStatus = acceptStatus;
  onKeepaliveMeta = (meta) => {
    latestKeepalive = meta;
    writeBoard();
  };
  for (let n = 1; n <= opts.threads; n++) {
    acceptStatus({
      type: 'status',
      at: Date.now(),
      threadId: n,
      phase: 'starting',
      visitorUid: '',
      squareUid: '',
      joined: false,
      headed: !!opts.headed,
      ua: '',
      reconnects: 0,
      ws: null,
      message: '正在启动',
    });
  }

  if (opts.packet) {
    const stop = { flag: false, closers: [], browser: null, browsers: [], drops: [] };
    const stopBatch = () => {
      closeSeatsGently(stop);
    };
    let sigintCount = 0;
    process.on('SIGINT', () => {
      sigintCount += 1;
      if (sigintCount > 1) {
        stopBatch();
        flushBoard();
        cleanupAfterRun(opts);
        process.exit(1);
        return;
      }
      console.log('正在停止...');
      stopBatch();
    });
    watchStopFile(stopBatch);
    const stopRoomWatch = watchRoomEnd(opts.roomId, () => {
      if (stop.ended) return;
      noteRoomEnded(stop);
    });
    const finishPacket = async () => {
      stopRoomWatch();
      if (stop.closing) {
        try { await stop.closing; } catch (e) {}
      }
      flushBoard();
      cleanupAfterRun(opts);
    };
    runPacketBatch(opts, stop).then(async () => {
      await finishPacket();
      process.exit(stop.flag ? 0 : (process.exitCode || 0));
    }).catch(async (e) => {
      console.error('数据包挂机出错:', scrubSecret(e && e.message ? e.message : e));
      await finishPacket();
      process.exit(stop.flag ? 0 : 1);
    });
    return;
  }

  const finishIfDone = () => {
    if (exited < opts.threads) return;
    if (fallbackTimer) clearTimeout(fallbackTimer);
    flushBoard();
    cleanupAfterRun(opts);
    process.exit(stopping ? 0 : (failed ? 1 : 0));
  };

  const noteToken = (msg) => {
    tokens.set(msg.threadId, msg.visitorUid);
    if (announced || tokens.size < opts.threads) return;
    announced = true;
    const ids = [...tokens.entries()].sort((a, b) => a[0] - b[0]);
    const uids = ids.map(([, uid]) => uid);
    const unique = new Set(uids.filter(Boolean));
    console.log('live-token 已齐: ' + ids.map(([id, uid]) => `线程${id}=${uid}`).join(' | '));
    if (unique.size < opts.threads) {
      console.error('警告: 各线程 visitorUid 未完全区分, 请检查是否共用了浏览器配置。');
    } else {
      console.log('各线程 live-token 互不相同。');
    }
  };

  const stopAll = (ended) => {
    if (stopping) {
      if (ended) return;
      flushBoard();
      cleanupAfterRun(opts);
      process.exit(1);
      return;
    }
    stopping = true;
    console.log(ended ? '直播已结束，停止这个房间的心跳' : '正在停止各线程...');
    for (const w of workerList) {
      try { w.postMessage({ type: 'stop', ended: !!ended }); } catch (e) {}
    }
    fallbackTimer = setTimeout(() => {
      flushBoard();
      cleanupAfterRun(opts);
      process.exit(0);
    }, STOP_FALLBACK_MS);
  };
  if (opts.threads > 1) {
    watchStopFile(() => stopAll(false));
    let roomEndOnce = false;
    watchRoomEnd(opts.roomId, () => {
      if (roomEndOnce) return;
      roomEndOnce = true;
      stopAll(true);
    });
  }

  const uas = randomUserAgents(opts.threads);
  for (let i = 1; i <= opts.threads; i++) {
    const profileDir = opts.threads === 1 ? BASE_PROFILE_DIR : threadProfileDir(i);
    const outFile = tokenPath(i, opts.threads);
    if (opts.threads > 1) {
      if (i === 1) {
        pruneProfile(BASE_PROFILE_DIR);
        if (!removeDirsMatching(isThreadProfileName)) {
          flushBoard();
          process.exit(1);
        }
      }
      if (fs.existsSync(profileDir)) {
        console.error(`[线程${i}] 旧配置删不掉, 请先结束残留的 Chrome 再运行。`);
        flushBoard();
        process.exit(1);
      }
      seedProfile(BASE_PROFILE_DIR, profileDir);
      if (i > 1) stripCopiedIdentity(profileDir);
    }
    const sessionOpts = {
      threadId: i,
      roomId: opts.roomId,
      pageUrl: `https://www.binance.com/zh-CN/square/audio?id=${opts.roomId}`,
      profileDir,
      outFile,
      headed: opts.headed,
      durationS: opts.durationS,
      logFrames: opts.logFrames,
      freshIdentity: opts.threads > 1 && i > 1,
      ua: uas[i - 1],
    };
    if (opts.threads === 1) {
      runSession(sessionOpts).then(() => {
        flushBoard();
        cleanupAfterRun(opts);
        process.exit(process.exitCode || 0);
      }).catch((e) => {
        console.error('运行出错:', e);
        flushBoard();
        cleanupAfterRun(opts);
        process.exit(1);
      });
      return;
    }

    const w = new Worker(__filename, { workerData: sessionOpts });
    workerList.push(w);
    w.on('message', (msg) => {
      if (!msg) return;
      if (msg.type === 'token') noteToken(msg);
      else if (msg.type === 'status') acceptStatus(msg);
    });
    w.on('error', (err) => {
      console.error(`[线程${i}] 线程错误:`, err);
    });
    w.on('exit', (code) => {
      exited++;
      if (code !== 0) {
        failed++;
        console.error(`[线程${i}] 退出码 ${code}`);
      }
      finishIfDone();
    });
  }

  process.on('SIGINT', () => stopAll(false));
}

module.exports = {
  shouldBlockRequest,
  randomUserAgents,
  computeReconnectBackoffMs,
  detachSocket,
  holdOneSeat,
  MAX_THREADS,
  DEFAULT_THREADS,
};

if (!isMainThread) {
  runSession(workerData).then(() => {
    process.exit(process.exitCode || 0);
  }).catch((e) => {
    console.error(`[线程${workerData.threadId}] 运行出错:`, e);
    process.exit(1);
  });
} else if (require.main === module) {
  if (process.argv.includes('--self-test')) {
    runPacketSelfTest();
    process.exit(process.exitCode || 0);
  }
  if (process.argv.includes('--cleanup')) {
    cleanupAfterRun({ threads: 1 });
    process.exit(0);
  }
  const opts = parseArgs(process.argv);
  console.log(
    `房间 ${opts.roomId}, 线程数 ${opts.threads}` +
    (opts.headed ? ', 有头' : ', 无头') +
    (opts.packet ? (', 数据包4步极速直通 + 双频焊死保活, 同时领取 ' + opts.mint) : '')
  );
  startThreads(opts);
}
