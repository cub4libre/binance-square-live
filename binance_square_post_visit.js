// 广场帖子浏览量增长引擎（对齐母项目 AutoBinance 广场协议与 WAF 接力规范）
// =========================================================================
// 核心机制：
// 1. 多形态兼容：支持短帖(/cpos/)、长文(/cart/)、视频帖(/cvid/)、直播回放(/cspr/、/audio/replay)及各类网页链。
// 2. 真实曝光闭环：币安广场浏览量由前端 SensorsData 曝光埋点（POST api.saasexch.com/bapi/fe/usd/sa.gif，
//    如 Binance_web_feed_short_post_view / Binance_web_feed_long_article_view）驱动，后端约 4–12s 异步落库；
//    本引擎放行一阶埋点域名、缓存真实静态 JS+CSS（128MB 内存秒回），并在详情就绪后即时唤醒 reporter-sdk 秒级刷出曝光信标，
//    严格等待 sa.gif 返回 HTTP 200 后再关页，单次有效访问仅需 ~2.0–3.5s（消除原 18s 懒加载死等与空跑早关）。
// 3. 独立指纹与平滑并发：每次访问均新建纯净 BrowserContext（独立 bnc-uuid / BNC_FV_KEY / Sensors 匿名 ID），
//    轮换现代 Reduced-UA + Client Hints + 屏幕/Canvas 微熵；无代理单 IP 自动错峰防同秒去重，有代理池多路全速并发。
// 4. WAF 双向滚动接力 + 防误判：启动只读借用共享/母项目鲜活 aws-waf-token，每次关页前实时收割续期的新 token 回写共享池；
//    秒级识别首屏 HTTP 202 (gokuProps / captcha-container) 与 HTTP 451 地域受限，单飞弹 1 个有头验证窗，关窗即停不死等。
// 5. 异步结算与频控早停保护：按「有效净增达标」驱动，内置在途信标异步落库等待窗口，兼容后端计数延迟并防止单 IP 频控无限空跑。
//
//   node binance_square_post_visit.js --count 50 --concurrency 3 https://www.binance.com/zh-CN/square/post/34151664890306

const puppeteer = require('puppeteer');
const https = require('https');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const { pickUserAgent, buildDeviceInfoHeader } = require('./ua_library');
const { resolveChrome, readChromeVersion } = require('./chrome_path');
const {
  RUNTIME_DIR,
  ensureRuntimeDir,
  writeFileAtomicSync,
  decodeHttpBodyBuffer,
  parsePostInput,
  proxyAgentFor,
  loadProxyPool,
  pickNextProxy,
  sleepInterruptible,
  pruneChromeCaches,
  loadSharedWafSeeds,
  saveSharedWafSeeds,
  dropSharedWafSeed,
} = require('./square_common');

const PROFILE_DIR = path.join(__dirname, '.chrome-profile-post');
const POOL_PROFILE_DIR = path.join(RUNTIME_DIR, '.chrome-profile-post-pool');
const STATUS_FILE = process.env.POST_STATUS_FILE || '';
const STOP_FILE = process.env.POST_STOP_FILE || '';

// 看板用正则读这三个行首常量，保持 `const NAME = 数字;` 格式勿改。
const MAX_VISITS = 100000;
const DEFAULT_POST_CONCURRENCY = 3;
const MAX_POST_CONCURRENCY = 12;

const CHALLENGE_WAIT_MS = 10 * 60 * 1000;
const PAGE_API_WAIT_MS = 12 * 1000;
const BEACON_CONFIRM_WAIT_MS = 10 * 1000;
const SINGLE_IP_MIN_PACE_MS = 3300;
const POOL_RECYCLE_USES = 80;
const SEED_COOKIE_NAMES = new Set(['aws-waf-token']);
// 严禁拦截 api.saasexch.com / sa.gif / sensorsdata / bntrace（广场帖子浏览量曝光信标依赖一阶 sa.gif 上报）
const THIRD_PARTY_BLOAT_RE = /google-analytics\.com|googletagmanager\.com|doubleclick\.net|hotjar\.com|sentry\.io|sentry-cdn\.com|facebook\.net|cookielaw\.org|onetrust\.com/i;

// ==================== 静态 JS/CSS 内存秒回缓存（仅缓存纯静态包，绝不缓存 HTML、/bapi/ 与 sa.gif） ====================

const STATIC_ASSET_CACHE_MAX_BYTES = 128 * 1024 * 1024;
const STATIC_ASSET_ITEM_MAX_BYTES = 6 * 1024 * 1024;
const staticAssetCache = new Map();
let staticAssetCacheBytes = 0;

function isCacheableStaticAsset(url) {
  const s = String(url || '');
  if (!s) return false;
  if (/awswaf|captcha|challenge|token\.awswaf|sa\.gif|pda\/v1\/submit/i.test(s)) return false;
  if (/^https:\/\/[a-z0-9.-]+\.bnbstatic\.com\/.*\.(?:m?js|css)(?:\?.*)?$/i.test(s)) return true;
  if (/^https:\/\/www\.binance\.com\/.*\/static\/(?:chunks|js|css)\/.*\.(?:m?js|css)(?:\?.*)?$/i.test(s)) return true;
  return false;
}

function defaultAssetContentType(url) {
  return /\.css(?:\?|$)/i.test(String(url || ''))
    ? 'text/css; charset=utf-8'
    : 'application/javascript; charset=utf-8';
}

function rememberStaticAsset(url, contentType, buf) {
  if (!buf || !buf.length || buf.length > STATIC_ASSET_ITEM_MAX_BYTES) return;
  if (staticAssetCache.has(url)) return;
  while (staticAssetCacheBytes + buf.length > STATIC_ASSET_CACHE_MAX_BYTES && staticAssetCache.size > 0) {
    const oldestKey = staticAssetCache.keys().next().value;
    const oldest = staticAssetCache.get(oldestKey);
    staticAssetCache.delete(oldestKey);
    if (oldest) staticAssetCacheBytes = Math.max(0, staticAssetCacheBytes - oldest.body.length);
  }
  staticAssetCache.set(url, {
    contentType: contentType || defaultAssetContentType(url),
    body: buf,
  });
  staticAssetCacheBytes += buf.length;
}

// ==================== 广场曝光信标（SensorsData sa.gif）解析与校验 ====================

function isPrimaryPostViewElement(elementId) {
  return /(?:short_post|long_article|video|audio_live|replay)_view/i.test(String(elementId || ''));
}

function isNoiseExposureElement(elementId) {
  return /NavigationBar_|RegisterGuide_|SeeTranslation_|Show_More_Reply|Zero_Comment|Global_Compliance|common_widget_extension/i.test(
    String(elementId || ''),
  );
}

function extractSaGifEvents(postData) {
  const raw = String(postData || '');
  if (!raw) return [];
  const matched = raw.match(/(?:^|&)data_list=([^&]+)/);
  if (matched && matched[1]) {
    try {
      const decoded = Buffer.from(decodeURIComponent(matched[1]), 'base64').toString('utf8');
      const parsed = JSON.parse(decoded);
      return Array.isArray(parsed) ? parsed : [];
    } catch (e) {
      return [];
    }
  }
  const single = raw.match(/(?:^|&)data=([^&]+)/);
  if (single && single[1]) {
    try {
      const decoded = Buffer.from(decodeURIComponent(single[1]), 'base64').toString('utf8');
      const parsed = JSON.parse(decoded);
      return parsed && typeof parsed === 'object' ? [parsed] : [];
    } catch (e) {
      return [];
    }
  }
  return [];
}

function saPayloadMatchesPostView(postData, postId, postKind) {
  const events = extractSaGifEvents(postData);
  if (!events.length) return false;
  const pid = String(postId || '');
  for (const ev of events) {
    if (!ev || typeof ev !== 'object') continue;
    const props = (ev.properties && typeof ev.properties === 'object') ? ev.properties : {};
    const el = String(props.elementID || props.element_id || '');
    if (isPrimaryPostViewElement(el)) return true;
    const carriesPostId = Boolean(pid) && (
      String(props.df_5 || '') === pid ||
      String(props.df_7 || '') === pid ||
      String(props.content_id || '') === pid ||
      String(props.contentId || '') === pid
    );
    if (carriesPostId && !isNoiseExposureElement(el)) return true;
    if (postKind === 'replay' && ev.event === 'pageView' && el && !isNoiseExposureElement(el)) return true;
  }
  return false;
}

// ==================== 参数解析与状态持久化 ====================

function parseVisitCount(text) {
  if (!/^\d+$/.test(String(text || '').trim())) return null;
  const count = parseInt(text, 10);
  if (count < 1 || count > MAX_VISITS) return null;
  return count;
}

function parseConcurrency(text) {
  if (!/^\d+$/.test(String(text || '').trim())) return null;
  const c = parseInt(text, 10);
  if (c < 1 || c > MAX_POST_CONCURRENCY) return null;
  return c;
}

function parsePostUrl(text) {
  return parsePostInput(text);
}

function decideVisit(view) {
  if (!view) return 'loading';
  if (view.regionBlocked) return 'region_blocked';
  if (view.gone) return 'missing';
  if (view.challenge) return 'challenge';
  if (!view.onPost) return 'loading';
  if (view.apiReady) return 'valid';
  return 'loading';
}

function writeStatus(patch) {
  if (!STATUS_FILE) return;
  let prev = {};
  try { prev = JSON.parse(fs.readFileSync(STATUS_FILE, 'utf8')); } catch (e) { prev = {}; }
  const next = Object.assign({}, prev, patch, { at: Date.now() });
  try {
    writeFileAtomicSync(STATUS_FILE, JSON.stringify(next));
  } catch (e) {
    try { fs.writeFileSync(STATUS_FILE, JSON.stringify(next)); } catch (err) {}
  }
}

function sleep(ms, shouldStop) {
  return sleepInterruptible(ms, shouldStop);
}

function stopRequested() {
  if (!STOP_FILE) return false;
  try { return fs.existsSync(STOP_FILE); } catch (e) { return false; }
}

function countsFile() {
  return process.env.POST_COUNTS_FILE || path.join(__dirname, '.post-visit-counts.json');
}

function readCounts() {
  try {
    const parsed = JSON.parse(fs.readFileSync(countsFile(), 'utf8'));
    if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) return parsed;
  } catch (e) {}
  return {};
}

function visitsOf(postId) {
  const row = readCounts()[postId];
  const visits = row && Number(row.visits);
  return Number.isInteger(visits) && visits > 0 ? visits : 0;
}

function saveCounts(counts) {
  writeFileAtomicSync(countsFile(), JSON.stringify(counts));
}

function noteVisitDelta(post, delta, title, uaLabel, viewCount) {
  const add = Math.max(1, Math.floor(Number(delta) || 1));
  const counts = readCounts();
  const prev = counts[post.id] && typeof counts[post.id] === 'object' ? counts[post.id] : {};
  const visits = (Number(prev.visits) || 0) + add;
  counts[post.id] = {
    postId: post.id,
    url: post.url,
    title: title || prev.title || '',
    visits,
    viewCount: Number.isInteger(viewCount) ? viewCount : (Number.isInteger(prev.viewCount) ? prev.viewCount : null),
    ua: uaLabel || prev.ua || '',
    lastAt: Date.now(),
  };
  saveCounts(counts);
  return visits;
}

function noteVisit(post, title, uaLabel, viewCount) {
  return noteVisitDelta(post, 1, title, uaLabel, viewCount);
}

let cachedInstalledChrome = null;
function pickFakeUa() {
  if (cachedInstalledChrome === null) {
    cachedInstalledChrome = readChromeVersion(resolveChrome()) || '';
  }
  return pickUserAgent(cachedInstalledChrome);
}

function seedCookies(cookies) {
  const matched = (cookies || []).filter((cookie) => cookie && SEED_COOKIE_NAMES.has(cookie.name) && cookie.value);
  matched.sort((a, b) => (Number(b.expires) || 0) - (Number(a.expires) || 0));
  return matched.map((cookie) => {
    const item = {
      name: cookie.name,
      value: cookie.value,
      domain: cookie.domain || '.binance.com',
      path: cookie.path || '/',
      secure: cookie.secure !== false,
      httpOnly: !!cookie.httpOnly,
      sameSite: cookie.sameSite === 'None' || cookie.sameSite === 'Strict' || cookie.sameSite === 'Lax' ? cookie.sameSite : 'Lax',
    };
    if (Number.isFinite(Number(cookie.expires)) && Number(cookie.expires) > 0) {
      item.expires = Math.floor(Number(cookie.expires));
    }
    return item;
  });
}

function browserGone(err) {
  const msg = String((err && err.message) || err || '');
  return /Failed to open a new tab|Target closed|Connection closed|Browser has disconnected|Session closed|Protocol error.*closed/i.test(msg);
}

// ==================== 页面 DOM 状态检测（兼容新版 AWS WAF 202、地域受限 451 及多形态广场路由） ====================

function inspectPostPageDom(expectedId) {
  const id = String(expectedId || '');
  const title = document.title || '';
  const bodyText = document.body ? (document.body.innerText || '') : '';
  const compact = bodyText.replace(/\s+/g, '');
  const pathText = (typeof location !== 'undefined' && location.pathname) ? location.pathname : '';
  const searchText = (typeof location !== 'undefined' && location.search) ? location.search : '';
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

  const challenge =
    hasWafInterstitial ||
    !!document.getElementById('challenge-container') ||
    !!document.getElementById('captcha-container') ||
    !!document.getElementById('amzn-captcha-verify-button') ||
    !!document.querySelector('#challenge-running, .cf-challenge, awswaf-captcha, [id*="amzn-captcha"], iframe[src*="captcha"]') ||
    /human verification|安全验证|verify you are human|请完成验证/i.test(title);

  const splash = /正确|即将|重定向/i.test(title) && !hasAppRoot;

  const onPost = Boolean(id) && (
    pathText.indexOf('/square/post/' + id) >= 0 ||
    pathText.indexOf('/square/article/' + id) >= 0 ||
    pathText.indexOf('/square/video/' + id) >= 0 ||
    pathText.indexOf('/post/' + id) >= 0 ||
    (pathText.indexOf('/square/audio') >= 0 && searchText.indexOf('id=' + id) >= 0)
  );

  const gone = !challenge && !regionBlocked && hasAppRoot && (
    /抱歉，您访问的页面不存在|该内容已被删除|帖子不存在|content not found|page not found/i.test(bodyText.slice(0, 600))
  );

  return {
    regionBlocked,
    challenge,
    gone,
    onPost,
    contentReady: !regionBlocked && !challenge && !splash && onPost && compact.length > 120,
  };
}

// ==================== 帖子详情与浏览量解析（兼容 special/content/detail 与通用 pgc/content） ====================

function viewRise(before, after) {
  if (!Number.isInteger(before) || !Number.isInteger(after) || after <= before) return 0;
  return after - before;
}

function nextBaseline(before, after) {
  if (!Number.isInteger(after)) return before;
  if (!Number.isInteger(before)) return after;
  return Math.max(before, after);
}

function cleanPostTitle(raw) {
  const s = String(raw || '').replace(/\s+/g, ' ').trim();
  if (!s) return '';
  return s.replace(/\s*[|\-–—]\s*Binance.*$/i, '').replace(/\s*[|\-–—]\s*币安.*$/i, '').trim().slice(0, 60);
}

function isPostDetailApiUrl(url, postId) {
  const s = String(url || '');
  const id = String(postId || '');
  if (!s || !id) return false;
  if (s.indexOf('/pgc/special/content/detail/' + id) >= 0) return true;
  if (s.indexOf('/pgc/content/' + id) >= 0) return true;
  if (id && s.indexOf('/square-live/space/room-detail') >= 0 && s.indexOf('contentId=' + id) >= 0) return true;
  return false;
}

function takeDetail(text, bag) {
  if (!text || !/"code"\s*:\s*"000000"/.test(text)) return false;
  let viewNum = null;
  const matched = text.match(/"viewCount"\s*:\s*"?(\d+)"?/);
  if (matched) {
    viewNum = Number(matched[1]);
  }
  try {
    const parsed = JSON.parse(text);
    const d = (parsed && parsed.data) || {};
    if (!Number.isInteger(viewNum)) {
      const cand = d.viewCount != null
        ? d.viewCount
        : ((d.content && d.content.viewCount) != null
          ? d.content.viewCount
          : (d.totalParticipantCount != null ? d.totalParticipantCount : d.listenCount));
      if (cand != null && /^\d+$/.test(String(cand))) viewNum = Number(cand);
    }
    if (!bag.title) {
      const candidate = d.title || (d.content && d.content.title) || d.bodyTextOnly || d.summary || '';
      const cleaned = cleanPostTitle(candidate);
      if (cleaned) bag.title = cleaned;
    }
  } catch (e) {}

  if (!Number.isInteger(viewNum)) return false;
  bag.apiReady = true;
  bag.viewCount = nextBaseline(bag.viewCount, viewNum);
  return true;
}

function headerValue(text) {
  return String(text || '').replace(/[\r\n]/g, '');
}

function buildDetailRequest(post, ua, wafValue, deviceId, useFallbackPath = false) {
  const apiPath = useFallbackPath
    ? ('/bapi/composite/v3/friendly/pgc/content/' + post.id)
    : (post.kind === 'replay'
      ? ('/bapi/square/v2/friendly/square-live/space/room-detail?contentId=' + post.id)
      : ('/bapi/composite/v3/friendly/pgc/special/content/detail/' + post.id));
  const cookieParts = [];
  if (wafValue) cookieParts.push('aws-waf-token=' + headerValue(wafValue));
  if (deviceId) cookieParts.push('bnc-uuid=' + headerValue(deviceId));
  const headers = {
    'User-Agent': headerValue(ua.userAgent),
    Accept: 'application/json, text/plain, */*',
    'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8',
    clienttype: 'web',
    lang: 'zh-CN',
    'bnc-uuid': headerValue(deviceId),
    'device-info': buildDeviceInfoHeader(ua),
    'bnc-time-zone': 'Asia/Shanghai',
    'x-trace-id': crypto.randomUUID(),
    'x-ui-request-trace': crypto.randomUUID(),
    Referer: post.url,
    Origin: 'https://www.binance.com',
    Cookie: cookieParts.join('; '),
  };
  if (ua.secChUa) {
    headers['Sec-CH-UA'] = ua.secChUa;
    headers['Sec-CH-UA-Mobile'] = '?0';
    headers['Sec-CH-UA-Platform'] = '"Windows"';
  }
  return { path: apiPath, headers };
}

function needsHuman(response) {
  const status = response && response.status ? response.status : 0;
  const body = response && response.body ? response.body : '';
  const wafAction = response && response.wafAction ? String(response.wafAction) : '';
  if (/"code"\s*:\s*"000000"/.test(body) && /"viewCount"\s*:/.test(body)) return false;
  if (status === 451) return false;
  if (wafAction) return true;
  if (/human verification|challenge-container|captcha-container|captcha\.awswaf|gokuProps|安全验证/i.test(body)) return true;
  if (status === 404 || status === 429) return false;
  if (status === 202 || status === 405 || (status >= 300 && status < 400)) return true;
  if (status !== 200 && !body) return true;
  if (/<html/i.test(body) && !/"viewCount"\s*:/.test(body)) return true;
  return false;
}

function sendDetail(packet, proxy) {
  return new Promise((resolve, reject) => {
    const req = https.request({
      hostname: 'www.binance.com',
      path: packet.path,
      method: 'GET',
      headers: packet.headers,
      agent: proxy ? proxyAgentFor(proxy) : undefined,
    }, (res) => {
      const chunks = [];
      let size = 0;
      res.on('data', (chunk) => {
        size += chunk.length;
        if (size <= 500000) chunks.push(chunk);
      });
      res.on('error', reject);
      res.on('end', () => {
        resolve({
          status: res.statusCode || 0,
          wafAction: (res.headers && res.headers['x-amzn-waf-action']) || '',
          body: decodeHttpBodyBuffer(
            Buffer.concat(chunks),
            res.headers && res.headers['content-encoding'],
          ),
        });
      });
    });
    req.setTimeout(18000, () => req.destroy(new Error('详情请求超时')));
    req.on('error', reject);
    req.end();
  });
}

async function readPublicCount(post, wafValue) {
  const poolSize = loadProxyPool().length;
  const maxTries = poolSize > 1 ? Math.min(3, poolSize) : 1;
  let lastErr = null;
  for (let attempt = 0; attempt < maxTries; attempt++) {
    const proxy = pickNextProxy();
    const ua = pickFakeUa();
    const devId = crypto.randomUUID();
    let first;
    try {
      first = await sendDetail(buildDetailRequest(post, ua, wafValue, devId, false), proxy);
    } catch (e) {
      lastErr = e;
      continue;
    }
    if (first.status === 451) {
      if (poolSize > 1 && attempt + 1 < maxTries) continue;
      return { regionBlocked: true, challenge: false, viewCount: null, title: '' };
    }
    if (needsHuman(first)) return { regionBlocked: false, challenge: true, viewCount: null, title: '' };
    const bag = { apiReady: false, viewCount: null, title: '' };
    if (takeDetail(first.body, bag)) {
      return { regionBlocked: false, challenge: false, viewCount: bag.viewCount, title: bag.title || '' };
    }
    if (post.kind !== 'replay') {
      let second;
      try {
        second = await sendDetail(buildDetailRequest(post, ua, wafValue, devId, true), proxy);
      } catch (e) {
        lastErr = e;
        continue;
      }
      if (second.status === 451) {
        if (poolSize > 1 && attempt + 1 < maxTries) continue;
        return { regionBlocked: true, challenge: false, viewCount: null, title: '' };
      }
      if (needsHuman(second)) return { regionBlocked: false, challenge: true, viewCount: null, title: '' };
      if (takeDetail(second.body, bag)) {
        return { regionBlocked: false, challenge: false, viewCount: bag.viewCount, title: bag.title || '' };
      }
    }
    return { regionBlocked: false, challenge: false, viewCount: null, title: '' };
  }
  if (lastErr) throw lastErr;
  return { regionBlocked: false, challenge: false, viewCount: null, title: '' };
}

// ==================== 浏览器池、极速省流拦截与 WAF 种子管理 ====================

function launchChrome(headed, profileDir, extraArgs = []) {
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
      headless: !headed,
      ...(executablePath ? { executablePath } : {}),
      defaultViewport: headed ? null : { width: 1366, height: 768 },
      userDataDir: profileDir || PROFILE_DIR,
      args: [
        '--lang=zh-CN,zh',
        '--disable-blink-features=AutomationControlled',
        '--mute-audio',
        '--disable-extensions',
        '--disable-sync',
        '--disable-translate',
        '--disable-background-networking',
        '--disable-component-update',
        '--disable-default-apps',
        '--disable-notifications',
        '--no-first-run',
        '--metrics-recording-only',
        '--disable-features=AudioServiceOutOfProcess,Translate,BackForwardCache,MediaRouter,OptimizationHints',
        '--disk-cache-size=67108864',
        '--media-cache-size=1',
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

function armStopClose(browser) {
  const timer = setInterval(() => {
    if (!stopRequested()) return;
    clearInterval(timer);
    browser.close().catch(() => {});
  }, 400);
  if (typeof timer.unref === 'function') timer.unref();
  return () => clearInterval(timer);
}

async function launchChromeWhenFree(headed, profileDir, extraArgs = []) {
  let last = null;
  for (let attempt = 0; attempt < 5; attempt++) {
    if (stopRequested()) {
      const stopped = new Error('已停止');
      stopped.code = 'STOPPED';
      throw stopped;
    }
    try {
      return await launchChrome(headed, profileDir, extraArgs);
    } catch (e) {
      last = e;
      await sleep(700 * (attempt + 1), stopRequested);
    }
  }
  throw last || new Error('浏览器启动失败');
}

async function attachFastPostTraffic(page, headed, onSaRequest) {
  await page.setBypassServiceWorker(true);
  await page.setRequestInterception(true);
  page.on('request', (req) => {
    try {
      if (typeof req.isInterceptResolutionHandled === 'function' && req.isInterceptResolutionHandled()) return;
      const type = req.resourceType();
      const url = req.url();
      const method = req.method();

      if (type === 'media' || type === 'font' || type === 'texttrack' || type === 'websocket') {
        req.abort('blockedbyclient').catch(() => {});
        return;
      }
      if (!headed && (type === 'image' || type === 'imageset')) {
        req.abort('blockedbyclient').catch(() => {});
        return;
      }
      if (!headed && THIRD_PARTY_BLOAT_RE.test(url)) {
        req.abort('blockedbyclient').catch(() => {});
        return;
      }

      if (typeof onSaRequest === 'function' && url.indexOf('/sa.gif') >= 0) {
        try { onSaRequest(req); } catch (e) {}
      }

      if (method === 'GET' && (type === 'script' || type === 'stylesheet' || isCacheableStaticAsset(url))) {
        const hit = staticAssetCache.get(url);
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
      if (!isCacheableStaticAsset(url) || staticAssetCache.has(url)) return;
      const headers = resp.headers() || {};
      const ct = headers['content-type'] || defaultAssetContentType(url);
      resp.buffer().then((buf) => {
        rememberStaticAsset(url, ct, buf);
      }).catch(() => {});
    } catch (e) {}
  });
}

async function injectContextDeviceEntropy(page, ua) {
  const vw = ua.viewportWidth || 1366;
  const vh = ua.viewportHeight || 768;
  const seed = Math.floor(Math.random() * 16777215) + 1;
  const cores = [4, 8, 12, 16][seed % 4];
  const mem = [8, 16, 32][seed % 3];
  await page.evaluateOnNewDocument((w, h, s, hc, dm) => {
    try {
      Object.defineProperty(window.screen, 'width', { get: () => w });
      Object.defineProperty(window.screen, 'height', { get: () => h });
      Object.defineProperty(window.screen, 'availWidth', { get: () => w });
      Object.defineProperty(window.screen, 'availHeight', { get: () => Math.max(400, h - 40) });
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
    } catch (e) {}
  }, vw, vh, seed, cores, mem).catch(() => {});
}

async function injectWafCookie(page, wafValue) {
  if (!wafValue) return;
  const cookie = {
    name: 'aws-waf-token',
    value: wafValue,
    domain: '.binance.com',
    path: '/',
    secure: true,
    httpOnly: false,
    sameSite: 'Lax',
  };
  let client = null;
  try {
    client = await page.createCDPSession();
    await client.send('Network.setCookies', { cookies: [cookie] });
  } catch (e) {
    try { await page.setCookie(cookie); } catch (err) {}
  } finally {
    if (client) {
      try { await client.detach(); } catch (err) {}
    }
  }
}

async function harvestWafFromPage(page, wafState) {
  if (!page || !wafState) return;
  let client = null;
  try {
    client = await page.createCDPSession();
    const { cookies } = await client.send('Network.getAllCookies');
    const fresh = seedCookies(cookies);
    if (!fresh.length) return;
    const best = fresh[0];
    if (best.value && best.value !== wafState.value) {
      wafState.value = best.value;
      saveSharedWafSeeds(fresh);
    }
  } catch (e) {} finally {
    if (client) {
      try { await client.detach(); } catch (err) {}
    }
  }
}

async function readSeedCookies() {
  const shared = loadSharedWafSeeds({ allowMotherFallback: true });
  if (shared.length) return shared;
  fs.mkdirSync(PROFILE_DIR, { recursive: true });
  const browser = await launchChromeWhenFree(false, PROFILE_DIR);
  const disarm = armStopClose(browser);
  try {
    const pages = await browser.pages();
    const page = pages[0] || await browser.newPage();
    let client = null;
    try {
      client = await page.createCDPSession();
      const { cookies } = await client.send('Network.getAllCookies');
      const seeded = seedCookies(cookies);
      if (seeded.length) {
        saveSharedWafSeeds(seeded);
        return seeded;
      }
    } catch (e) {} finally {
      if (client) {
        try { await client.detach(); } catch (err) {}
      }
    }
    return [];
  } finally {
    disarm();
    try { await browser.close(); } catch (e) {}
    try { pruneChromeCaches(PROFILE_DIR); } catch (e) {}
  }
}

async function waitForHuman(post, rejectedWaf, currentVisits = 0) {
  if (rejectedWaf) dropSharedWafSeed(rejectedWaf);
  writeStatus({
    postId: post.id,
    url: post.url,
    phase: 'challenge',
    message: '检测到 AWS WAF 人机验证，请在弹出的窗口完成验证',
    visits: Number.isInteger(currentVisits) && currentVisits >= 0 ? currentVisits : 0,
    ok: false,
  });
  console.log('[验证] 检测到 AWS WAF 人机验证，正在弹出窗口供手动完成...');
  const verifyProxy = pickNextProxy();
  const browser = await launchChromeWhenFree(
    true,
    PROFILE_DIR,
    verifyProxy ? ['--proxy-server=' + verifyProxy.serverOrigin] : [],
  );
  const disarm = armStopClose(browser);
  try {
    const pages = await browser.pages();
    const page = pages[0] || await browser.newPage();
    if (verifyProxy && (verifyProxy.username || verifyProxy.password)) {
      await page.authenticate({ username: verifyProxy.username, password: verifyProxy.password });
    }
    // 清除旧节点残留的失效 aws-waf-token，避免冲突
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
    await attachFastPostTraffic(page, true);
    let mainDoc451 = false;
    page.on('response', (resp) => {
      try {
        const req = resp.request();
        if (req.resourceType() === 'document' && resp.frame() === page.mainFrame()) {
          if (resp.status() === 451 || /restrict-country/i.test(resp.url())) mainDoc451 = true;
        }
      } catch (e) {}
    });

    try {
      await page.goto(post.url, { waitUntil: 'domcontentloaded', timeout: 90000 });
    } catch (e) {
      if (!browser.connected || page.isClosed() || browserGone(e)) {
        console.log('[验证] 验证窗口已关闭，停止访问。');
        return { token: '', closedByUser: true };
      }
    }
    try { await page.bringToFront(); } catch (e) {}

    const started = Date.now();
    while (!stopRequested() && Date.now() - started < CHALLENGE_WAIT_MS) {
      if (!browser.connected || page.isClosed()) {
        console.log('[验证] 验证窗口已手动关闭，停止访问。');
        return { token: '', closedByUser: true };
      }
      if (mainDoc451) {
        return { token: '', regionBlocked: true };
      }
      let view = null;
      try {
        view = await page.evaluate(inspectPostPageDom, post.id);
      } catch (e) {
        if (!browser.connected || page.isClosed() || browserGone(e)) {
          return { token: '', closedByUser: true };
        }
        await sleep(900, stopRequested);
        continue;
      }
      if (view && view.regionBlocked) {
        return { token: '', regionBlocked: true };
      }
      if (view && view.contentReady) {
        await sleep(1000, stopRequested);
        if (stopRequested()) break;
        let client = null;
        try {
          client = await page.createCDPSession();
          const { cookies } = await client.send('Network.getAllCookies');
          const seeded = seedCookies(cookies);
          if (seeded.length) {
            saveSharedWafSeeds(seeded);
            console.log('[验证] 人机验证已通过，已刷新全局共享 WAF 令牌。');
            return { token: seeded[0].value };
          }
        } catch (e) {} finally {
          if (client) {
            try { await client.detach(); } catch (err) {}
          }
        }
      }
      await sleep(900, stopRequested);
    }
    return { token: '' };
  } finally {
    disarm();
    try { await browser.close(); } catch (e) {}
    try { pruneChromeCaches(PROFILE_DIR); } catch (e) {}
  }
}

async function readDetailTextInPage(page, post) {
  try {
    const endpoint = post.kind === 'replay'
      ? ('/bapi/square/v2/friendly/square-live/space/room-detail?contentId=' + post.id)
      : ('/bapi/composite/v3/friendly/pgc/special/content/detail/' + post.id);
    return await page.evaluate(async (ep, pid, isReplay) => {
      try {
        const res = await fetch(ep, { credentials: 'include', cache: 'no-store' });
        const txt = await res.text();
        if (/"viewCount"\s*:/.test(txt) || isReplay) return txt;
      } catch (e) {}
      try {
        const fallback = await fetch('/bapi/composite/v3/friendly/pgc/content/' + pid, {
          credentials: 'include',
          cache: 'no-store',
        });
        return await fallback.text();
      } catch (e) {
        return '';
      }
    }, endpoint, post.id, post.kind === 'replay');
  } catch (e) {
    return '';
  }
}

// ==================== 共享无头池管理（满 80 次空闲自动轮换释放内存） ====================

function createHeadlessPool() {
  let browser = null;
  let disarm = null;
  let opening = null;
  let activeContexts = 0;
  let totalUses = 0;
  let disconnected = false;

  const closeCurrent = async () => {
    if (disarm) {
      disarm();
      disarm = null;
    }
    const b = browser;
    browser = null;
    if (b) {
      try { await b.close(); } catch (e) {}
    }
    try { fs.rmSync(POOL_PROFILE_DIR, { recursive: true, force: true }); } catch (e) {}
  };

  return {
    async acquire() {
      if (stopRequested()) return null;
      if (
        browser &&
        !disconnected &&
        browser.connected !== false &&
        !(totalUses >= POOL_RECYCLE_USES && activeContexts <= 0)
      ) {
        activeContexts += 1;
        totalUses += 1;
        return browser;
      }
      if (opening) {
        const b = await opening;
        if (!b) return null;
        activeContexts += 1;
        totalUses += 1;
        return b;
      }
      opening = (async () => {
        await closeCurrent();
        ensureRuntimeDir();
        fs.mkdirSync(POOL_PROFILE_DIR, { recursive: true });
        const b = await launchChromeWhenFree(false, POOL_PROFILE_DIR);
        disconnected = false;
        browser = b;
        totalUses = 0;
        disarm = armStopClose(b);
        b.on('disconnected', () => { disconnected = true; });
        return b;
      })().finally(() => {
        opening = null;
      });
      const b = await opening;
      if (!b) return null;
      activeContexts += 1;
      totalUses += 1;
      return b;
    },
    release() {
      activeContexts = Math.max(0, activeContexts - 1);
    },
    markDisconnected() {
      disconnected = true;
    },
    async close() {
      await closeCurrent();
    },
  };
}

// ==================== 单次无痕隔离访问（极速加载 + 唤醒曝光信标上报确认 + WAF 滚动续种） ====================

async function runIsolatedVisit(pool, post, wafState, knownTitle) {
  const ua = pickFakeUa();
  const proxy = pickNextProxy();
  if (stopRequested()) return { result: 'stopped', uaLabel: ua.label };

  let browser = null;
  let context = null;
  let page = null;
  let acquired = false;

  const bag = {
    apiReady: false,
    beaconConfirmed: false,
    viewCount: null,
    title: knownTitle || '',
    wafChallenge: false,
    regionBlocked: false,
    rateLimited: false,
    missing: false,
  };
  const pendingViewBeacons = new Set();

  let signalResolve = null;
  const wakeSignal = () => {
    const fn = signalResolve;
    signalResolve = null;
    if (fn) fn();
  };
  const waitSignal = (ms, stopWhenBeaconOnly = false) => new Promise((resolve) => {
    const terminal = stopRequested() || bag.wafChallenge || bag.regionBlocked || bag.rateLimited || bag.missing;
    if (terminal || (stopWhenBeaconOnly ? bag.beaconConfirmed : bag.apiReady)) {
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

  const onSaRequest = (req) => {
    try {
      const pd = typeof req.postData === 'function' ? (req.postData() || '') : '';
      if (saPayloadMatchesPostView(pd, post.id, post.kind)) {
        pendingViewBeacons.add(req);
      }
    } catch (e) {}
  };

  const onResponse = async (resp) => {
    try {
      const url = resp.url();
      const req = resp.request();
      const status = resp.status();

      if (pendingViewBeacons.has(req)) {
        pendingViewBeacons.delete(req);
        if (status >= 200 && status < 300) {
          bag.beaconConfirmed = true;
          wakeSignal();
        }
        return;
      }

      const headers = resp.headers() || {};
      const wafAction = String(headers['x-amzn-waf-action'] || '').toLowerCase();
      const isMainDoc = req.resourceType() === 'document' && page && resp.frame() === page.mainFrame();

      if (isMainDoc) {
        if (status === 451 || /restrict-country/i.test(url)) {
          bag.regionBlocked = true;
          wakeSignal();
          return;
        }
        if (status === 202 || status === 405 || Boolean(wafAction)) {
          bag.wafChallenge = true;
          wakeSignal();
          return;
        }
        if (status === 404) {
          bag.missing = true;
          wakeSignal();
          return;
        }
      }

      if (!isPostDetailApiUrl(url, post.id)) return;
      if (status === 429) {
        bag.rateLimited = true;
        wakeSignal();
        return;
      }
      if (status === 202 || status === 405 || Boolean(wafAction)) {
        bag.wafChallenge = true;
        wakeSignal();
        return;
      }
      if (status !== 200) return;
      const text = await resp.text();
      if (takeDetail(text, bag)) {
        wakeSignal();
      }
    } catch (e) {}
  };

  try {
    browser = await pool.acquire();
    if (!browser || stopRequested()) return { result: 'stopped', uaLabel: ua.label };
    acquired = true;

    context = await browser.createBrowserContext(
      proxy ? { proxyServer: proxy.serverOrigin } : {},
    );
    page = await context.newPage();

    if (proxy && (proxy.username || proxy.password)) {
      await page.authenticate({ username: proxy.username, password: proxy.password });
    }

    await Promise.all([
      page.setViewport({
        width: ua.viewportWidth || 1366,
        height: ua.viewportHeight || 768,
      }),
      page.setExtraHTTPHeaders({ 'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8' }),
      page.setUserAgent({
        userAgent: ua.userAgent,
        userAgentMetadata: ua.userAgentMetadata,
        platform: ua.platform,
      }),
      injectWafCookie(page, wafState.value),
      injectContextDeviceEntropy(page, ua),
    ]);
    await attachFastPostTraffic(page, false, onSaRequest);

    page.on('response', onResponse);
    try {
      await page.goto(post.url, { waitUntil: 'domcontentloaded', timeout: 35000 });
    } catch (e) {
      if (browserGone(e)) pool.markDisconnected();
      return { result: 'net_err', uaLabel: ua.label };
    }
    if (stopRequested()) return { result: 'stopped', uaLabel: ua.label };

    const t0 = Date.now();
    let domView = null;
    while (!stopRequested() && Date.now() - t0 < PAGE_API_WAIT_MS) {
      if (bag.regionBlocked) return { result: 'region_blocked', uaLabel: ua.label, proxy };
      if (bag.wafChallenge) return { result: 'challenge', uaLabel: ua.label };
      if (bag.rateLimited) return { result: 'rate_limited', uaLabel: ua.label };
      if (bag.missing) return { result: 'missing', uaLabel: ua.label };

      domView = await page.evaluate(inspectPostPageDom, post.id).catch(() => null);
      if (domView) {
        if (domView.regionBlocked) return { result: 'region_blocked', uaLabel: ua.label, proxy };
        if (domView.challenge) return { result: 'challenge', uaLabel: ua.label };
        if (domView.gone) return { result: 'missing', uaLabel: ua.label };
      }

      if (bag.apiReady && domView && domView.onPost) break;
      await waitSignal(220, false);
    }

    if (stopRequested()) return { result: 'stopped', uaLabel: ua.label };
    if (bag.regionBlocked) return { result: 'region_blocked', uaLabel: ua.label, proxy };
    if (bag.wafChallenge) return { result: 'challenge', uaLabel: ua.label };
    if (bag.rateLimited) return { result: 'rate_limited', uaLabel: ua.label };

    if (!bag.apiReady) {
      const fallbackTxt = await readDetailTextInPage(page, post);
      if (fallbackTxt && needsHuman({ status: 200, body: fallbackTxt })) {
        return { result: 'challenge', uaLabel: ua.label };
      }
      takeDetail(fallbackTxt, bag);
    }

    if (!bag.title) {
      const docTitle = await page.title().catch(() => '');
      const cleaned = cleanPostTitle(docTitle);
      if (cleaned && !/human verification|安全验证/i.test(cleaned)) bag.title = cleaned;
    }

    if (!bag.apiReady || !Number.isInteger(bag.viewCount)) {
      return { result: 'no_detail', uaLabel: ua.label, title: bag.title };
    }

    // 模拟自然视口滚动，等待前端 1s 防抖曝光埋点入队后即时唤醒 reporter-sdk 刷出 sa.gif 信标
    const beaconStart = Date.now();
    let sdkInjected = false;
    while (!stopRequested() && !bag.beaconConfirmed && Date.now() - beaconStart < BEACON_CONFIRM_WAIT_MS) {
      const elapsedReady = Date.now() - beaconStart;
      const didInject = await page.evaluate((inj, pid, pkind, elapsedMs) => {
        try {
          window.scrollBy(0, 140 + Math.floor(Math.random() * 120));
        } catch (e) {}
        const rep = window._bn_reporter;
        if (Array.isArray(rep)) {
          for (let i = 0; i < rep.length; i++) {
            const item = rep[i];
            if (
              item &&
              item.key === 'trackInit' &&
              item.data &&
              item.data.sensorsConfig &&
              item.data.sensorsConfig.batch_send
            ) {
              item.data.sensorsConfig.batch_send.send_interval = 200;
            }
          }
          const queuedTarget = rep.some((x) => {
            if (!x || x.key !== 'reportTrackEvent' || !x.data) return false;
            const el = String(x.data.elementID || '');
            if (/(?:short_post|long_article|video|audio_live|replay)_view/i.test(el)) return true;
            const extra = (x.data.extraInfo && typeof x.data.extraInfo === 'object') ? x.data.extraInfo : x.data;
            const hasPid = Boolean(pid) && (
              String(extra.df_5 || '') === pid ||
              String(extra.df_7 || '') === pid ||
              String(extra.contentId || '') === pid
            );
            if (hasPid && !/SeeTranslation_|Show_More_Reply|Zero_Comment|RegisterGuide_/i.test(el)) return true;
            return pkind === 'replay' && elapsedMs >= 1350 && Boolean(el);
          });
          if ((queuedTarget || elapsedMs >= 1700) && !inj && !document.querySelector('script[src*="reporter-sdk"]')) {
            const ver = window._bn_reporter_version || '4.5.62';
            const s = document.createElement('script');
            s.setAttribute('data-bsl-rep', '1');
            s.src = 'https://public.bnbstatic.com/unpkg/monitor/reporter-sdk@' + ver + '.js';
            (document.head || document.documentElement).appendChild(s);
            return true;
          }
        }
        const sd = window.sensorsDataAnalytic201505;
        if (sd && sd.para && sd.para.batch_send) {
          sd.para.batch_send.send_interval = 200;
        }
        return false;
      }, sdkInjected, post.id, post.kind, elapsedReady).catch(() => false);
      if (didInject) sdkInjected = true;
      if (bag.beaconConfirmed || stopRequested()) break;
      await waitSignal(180, true);
    }

    if (stopRequested()) return { result: 'stopped', uaLabel: ua.label };

    // 实时收割页面后台刷新的新鲜 aws-waf-token，实现无限接力续种
    await harvestWafFromPage(page, wafState);

    if (!bag.apiReady || !Number.isInteger(bag.viewCount)) {
      return { result: 'no_detail', uaLabel: ua.label, title: bag.title };
    }
    return {
      result: bag.beaconConfirmed ? 'visited' : 'no_beacon',
      beaconConfirmed: bag.beaconConfirmed,
      viewCount: bag.viewCount,
      title: bag.title,
      uaLabel: ua.label,
      proxy,
    };
  } catch (e) {
    if (browserGone(e)) pool.markDisconnected();
    return { result: 'net_err', uaLabel: ua.label };
  } finally {
    if (page) {
      try { page.off('response', onResponse); } catch (e) {}
    }
    if (context) {
      try { await context.close(); } catch (e) {}
    }
    if (acquired) pool.release();
  }
}

// ==================== 多通道并发协调主循环（曝光信标驱动 + 异步落库结算 + 单 IP 频控早停） ====================

async function runVisits(post, targetCount, requestedConcurrency = DEFAULT_POST_CONCURRENCY) {
  fs.mkdirSync(PROFILE_DIR, { recursive: true });
  const hasProxies = loadProxyPool().length > 0;
  const laneCount = Math.max(1, Math.min(targetCount, MAX_POST_CONCURRENCY, requestedConcurrency || DEFAULT_POST_CONCURRENCY));

  writeStatus({
    postId: post.id,
    url: post.url,
    targetCount,
    concurrency: laneCount,
    phase: 'opening',
    message: '正在准备验证种子与读取初始浏览量…',
    visits: 0,
    ok: false,
  });

  let cookies = [];
  try {
    cookies = await readSeedCookies();
  } catch (e) {
    if (!stopRequested()) throw e;
  }
  if (stopRequested()) {
    writeStatus({ postId: post.id, url: post.url, phase: 'stopped', message: '已停止', visits: 0, ok: false });
    return;
  }

  const wafState = { value: cookies.length ? cookies[0].value : '' };

  if (!wafState.value) {
    const hv = await waitForHuman(post, '', 0);
    if (stopRequested()) {
      writeStatus({ postId: post.id, url: post.url, phase: 'stopped', message: '已停止', visits: 0, ok: false });
      return;
    }
    if (hv.regionBlocked) {
      const msg = '当前 IP 所在地区受限（如美国节点被币安国际站限制），请切换香港/新加坡/日本等节点后重试';
      console.error(msg);
      writeStatus({ postId: post.id, url: post.url, phase: 'error', message: msg, visits: 0, ok: false });
      process.exitCode = 1;
      return;
    }
    if (!hv.token) {
      const msg = hv.closedByUser ? '验证窗口已关闭，验证未完成' : '人机验证超时未通过';
      writeStatus({ postId: post.id, url: post.url, phase: 'error', message: msg, visits: 0, ok: false });
      process.exitCode = 1;
      return;
    }
    wafState.value = hv.token;
  }

  let probe = await readPublicCount(post, wafState.value);
  if (probe.regionBlocked && !hasProxies) {
    const msg = '当前 IP 所在地区受限（如美国节点被币安国际站限制），请切换香港/新加坡/日本等节点后重试';
    console.error(msg);
    writeStatus({ postId: post.id, url: post.url, phase: 'error', message: msg, visits: 0, ok: false });
    process.exitCode = 1;
    return;
  }
  if (probe.challenge) {
    const hv = await waitForHuman(post, wafState.value, 0);
    if (stopRequested()) {
      writeStatus({ postId: post.id, url: post.url, phase: 'stopped', message: '已停止', visits: 0, ok: false });
      return;
    }
    if (hv.regionBlocked) {
      const msg = '当前 IP 所在地区受限（如美国节点被币安国际站限制），请切换香港/新加坡/日本等节点后重试';
      writeStatus({ postId: post.id, url: post.url, phase: 'error', message: msg, visits: 0, ok: false });
      process.exitCode = 1;
      return;
    }
    if (!hv.token) {
      const msg = hv.closedByUser ? '验证窗口已关闭，验证未完成' : '人机验证超时未通过';
      writeStatus({ postId: post.id, url: post.url, phase: 'error', message: msg, visits: 0, ok: false });
      process.exitCode = 1;
      return;
    }
    wafState.value = hv.token;
    probe = await readPublicCount(post, wafState.value);
  }

  if (!Number.isInteger(probe.viewCount)) {
    writeStatus({
      postId: post.id,
      url: post.url,
      phase: 'error',
      message: '开始前未能读到帖子浏览量（请确认帖子链接有效且未删除）',
      visits: 0,
      ok: false,
    });
    process.exitCode = 1;
    return;
  }

  const initialViewCount = probe.viewCount;
  let highestViewCount = initialViewCount;
  let knownTitle = probe.title || '';
  let lastUaLabel = '';
  let validOpenings = 0;
  let activeVisits = 0;
  let uncreditedBeacons = 0;
  let creditedGain = 0;
  let totalAttempts = 0;
  let consecutiveMisses = 0;
  let beaconsSinceLastGain = 0;
  let lastGainAt = Date.now();
  let lastPublicSyncAt = 0;
  let publicSyncFlight = null;
  let settleFlight = null;
  let nextSingleIpSlotAt = 0;
  let abortError = '';
  let earlyStopTriggered = false;

  const maxAttempts = targetCount + Math.max(16, Math.ceil(targetCount * 0.85));
  const maxStallBeacons = Math.max(12, laneCount * 4);
  const maxStallDurationMs = 38000;

  console.log(
    `开始访问帖子 ${post.id}` +
    (knownTitle ? `「${knownTitle}」` : '') +
    `：初始浏览量 ${initialViewCount}，目标净增 +${targetCount}，并发 ${laneCount} 路` +
    (hasProxies ? '（代理池并发）' : '（单 IP 智能错峰）')
  );

  writeStatus({
    postId: post.id,
    url: post.url,
    title: knownTitle,
    targetCount,
    concurrency: laneCount,
    initialViewCount,
    viewCount: initialViewCount,
    visits: 0,
    phase: 'opening',
    message: `初始浏览量 ${initialViewCount} · ${laneCount} 路访问启动中（0/${targetCount}）`,
    ok: false,
  });

  const pool = createHeadlessPool();
  let wafFlight = null;

  const ensureFreshWafSingleFlight = async (badToken) => {
    if (abortError) return false;
    if (wafFlight) return wafFlight;
    wafFlight = (async () => {
      await pool.close();
      const hv = await waitForHuman(post, badToken, creditedGain);
      if (stopRequested()) return false;
      if (hv.regionBlocked) {
        abortError = '当前 IP 所在地区受限，请切换非美节点';
        return false;
      }
      if (!hv.token) {
        abortError = hv.closedByUser ? '验证窗口已关闭，验证未完成' : '人机验证超时未通过';
        return false;
      }
      wafState.value = hv.token;
      lastGainAt = Date.now();
      return true;
    })().finally(() => {
      wafFlight = null;
    });
    return wafFlight;
  };

  const reconcileCredit = (observedCount, uaLabel) => {
    if (Number.isInteger(observedCount) && observedCount > highestViewCount) {
      highestViewCount = observedCount;
    }
    const rawRise = Math.max(0, highestViewCount - initialViewCount);
    const nextCredited = Math.min(targetCount, validOpenings, rawRise);
    if (nextCredited > creditedGain) {
      const step = nextCredited - creditedGain;
      creditedGain = nextCredited;
      uncreditedBeacons = Math.max(0, uncreditedBeacons - step);
      beaconsSinceLastGain = 0;
      lastGainAt = Date.now();
      noteVisitDelta(post, step, knownTitle, uaLabel || lastUaLabel, highestViewCount);
      console.log(
        `[有效 +${creditedGain}/${targetCount}] 广场浏览量 ${initialViewCount} → ${highestViewCount}` +
        (uaLabel ? ` (${uaLabel})` : '')
      );
      writeStatus({
        postId: post.id,
        url: post.url,
        title: knownTitle,
        ua: uaLabel || lastUaLabel,
        targetCount,
        concurrency: laneCount,
        initialViewCount,
        viewCount: highestViewCount,
        visits: creditedGain,
        phase: creditedGain >= targetCount ? 'valid' : 'opening',
        message: `有效增长 ${creditedGain}/${targetCount} 次 · 广场浏览量 ${initialViewCount} → ${highestViewCount}`,
        ok: creditedGain >= targetCount,
      });
      return true;
    }
    return false;
  };

  const syncPublicCountOnce = async (force = false) => {
    const now = Date.now();
    if (!force && now - lastPublicSyncAt < 3500) return false;
    if (publicSyncFlight) return publicSyncFlight;
    lastPublicSyncAt = now;
    publicSyncFlight = (async () => {
      const check = await readPublicCount(post, wafState.value).catch(() => null);
      if (check && Number.isInteger(check.viewCount)) {
        return reconcileCredit(check.viewCount, lastUaLabel);
      }
      return false;
    })().finally(() => {
      publicSyncFlight = null;
    });
    return publicSyncFlight;
  };

  // 当已确认上报的曝光信标数已覆盖剩余缺口时，等待后端 4–12s 异步流式落库后再决定是否补发
  const settleInFlightBeacons = async (maxWaitMs = 11500) => {
    if (settleFlight) return settleFlight;
    settleFlight = (async () => {
      const waitStart = Date.now();
      let idleRounds = 0;
      while (!stopRequested() && !abortError && creditedGain < targetCount && Date.now() - waitStart < maxWaitMs) {
        await sleep(2300, stopRequested);
        if (stopRequested() || creditedGain >= targetCount) break;
        const moved = await syncPublicCountOnce(true);
        if (creditedGain >= targetCount) break;
        if (moved) {
          idleRounds = 0;
        } else {
          idleRounds += 1;
          if (idleRounds >= 3 && Date.now() - waitStart >= 6800) break;
        }
      }
      // 落库等待结束后，仍未兑现的在途信标视为已被服务端去重，释放缺口由后续通道补齐
      uncreditedBeacons = 0;
    })().finally(() => {
      settleFlight = null;
    });
    return settleFlight;
  };

  const acquireSingleIpPace = async () => {
    if (hasProxies) return;
    const now = Date.now();
    const jitter = Math.floor(Math.random() * 650);
    const scheduled = Math.max(now, nextSingleIpSlotAt);
    nextSingleIpSlotAt = scheduled + SINGLE_IP_MIN_PACE_MS + jitter;
    const waitMs = scheduled - now;
    if (waitMs > 0) {
      await sleep(waitMs, stopRequested);
    }
  };

  const shouldContinue = () => (
    !stopRequested() &&
    !abortError &&
    !earlyStopTriggered &&
    creditedGain < targetCount &&
    totalAttempts < maxAttempts
  );

  const workerLane = async (laneIdx) => {
    if (laneIdx > 1) {
      const warmStart = Date.now();
      while (!stopRequested() && staticAssetCache.size < 8 && Date.now() - warmStart < 3200) {
        await sleep(120, stopRequested);
      }
      if (hasProxies) {
        await sleep((laneIdx - 1) * 240, stopRequested);
      }
    }

    while (shouldContinue()) {
      if (wafFlight) {
        await wafFlight;
        if (!shouldContinue()) break;
      }
      if (settleFlight) {
        await settleFlight;
        if (!shouldContinue()) break;
      }

      const remainingNeed = targetCount - creditedGain;
      if (remainingNeed <= 0) break;

      if (uncreditedBeacons + activeVisits >= remainingNeed) {
        if (uncreditedBeacons >= remainingNeed) {
          writeStatus({
            postId: post.id,
            url: post.url,
            title: knownTitle,
            ua: lastUaLabel,
            targetCount,
            concurrency: laneCount,
            initialViewCount,
            viewCount: highestViewCount,
            visits: creditedGain,
            phase: 'opening',
            message: `已上报满额曝光信标（有效 ${creditedGain}/${targetCount}），等待广场异步计数落库…`,
            ok: false,
          });
          await settleInFlightBeacons(11500);
        } else {
          await sleep(220, stopRequested);
        }
        continue;
      }

      await acquireSingleIpPace();
      if (!shouldContinue()) break;
      if (uncreditedBeacons + activeVisits >= (targetCount - creditedGain)) continue;

      totalAttempts += 1;
      const tokenUsed = wafState.value;

      activeVisits += 1;
      let out;
      try {
        out = await runIsolatedVisit(pool, post, wafState, knownTitle);
      } finally {
        activeVisits = Math.max(0, activeVisits - 1);
      }
      if (out.title && !knownTitle) knownTitle = out.title;
      if (out.uaLabel) lastUaLabel = out.uaLabel;

      if (out.result === 'stopped' || stopRequested()) break;

      if (out.result === 'missing') {
        abortError = '目标帖子不存在或已被删除';
        break;
      }

      if (out.result === 'region_blocked') {
        if (hasProxies) {
          console.log(`[通道${laneIdx}] 代理节点地区受限，自动切换下一个代理`);
          continue;
        }
        abortError = '当前 IP 所在地区受限（如美国节点被币安国际站限制），请切换香港/新加坡/日本等节点';
        break;
      }

      if (out.result === 'challenge') {
        const ok = await ensureFreshWafSingleFlight(tokenUsed);
        if (!ok) break;
        continue;
      }

      if (out.result === 'rate_limited') {
        console.log(`[通道${laneIdx}] 接口触发 429 频控，退避冷却后继续`);
        await sleep(5500 + Math.floor(Math.random() * 3000), stopRequested);
        continue;
      }

      if (out.result === 'visited') {
        consecutiveMisses = 0;
        validOpenings += 1;
        uncreditedBeacons += 1;
        beaconsSinceLastGain += 1;

        const gainedImmediate = reconcileCredit(out.viewCount, out.uaLabel);
        if (!gainedImmediate) {
          await syncPublicCountOnce(false);
        }

        if (creditedGain < targetCount) {
          if (
            beaconsSinceLastGain >= maxStallBeacons &&
            Date.now() - lastGainAt >= maxStallDurationMs
          ) {
            await syncPublicCountOnce(true);
            if (
              creditedGain < targetCount &&
              beaconsSinceLastGain >= maxStallBeacons &&
              Date.now() - lastGainAt >= maxStallDurationMs
            ) {
              earlyStopTriggered = true;
              break;
            }
          }

          writeStatus({
            postId: post.id,
            url: post.url,
            title: knownTitle,
            ua: out.uaLabel,
            targetCount,
            concurrency: laneCount,
            initialViewCount,
            viewCount: highestViewCount,
            visits: creditedGain,
            phase: 'opening',
            message: `有效增长 ${creditedGain}/${targetCount} · 已上报 ${validOpenings} 次曝光（当前浏览量 ${highestViewCount}）`,
            ok: false,
          });
        }
      } else {
        consecutiveMisses += 1;
        if (Number.isInteger(out.viewCount)) {
          reconcileCredit(out.viewCount, out.uaLabel);
        }
        const missLabel = out.result === 'no_beacon'
          ? '未捕获曝光回执'
          : (out.result === 'no_detail' ? '未读到详情响应' : '页面加载超时');
        console.log(`[通道${laneIdx}] ${missLabel}，自动重试（连续 ${consecutiveMisses} 次）`);
        if (validOpenings === 0 && consecutiveMisses >= Math.max(10, laneCount * 4)) {
          abortError = `连续 ${consecutiveMisses} 次访问${missLabel}，请检查网络连通性或代理池状态`;
          break;
        }
        writeStatus({
          postId: post.id,
          url: post.url,
          title: knownTitle,
          ua: out.uaLabel,
          targetCount,
          concurrency: laneCount,
          initialViewCount,
          viewCount: highestViewCount,
          visits: creditedGain,
          phase: 'opening',
          message: `有效增长 ${creditedGain}/${targetCount} · ${missLabel}重试中（当前浏览量 ${highestViewCount}）`,
          ok: false,
        });
      }

      if (!shouldContinue()) break;
      if (hasProxies) {
        await sleep(350 + Math.floor(Math.random() * 550), stopRequested);
      }
    }
  };

  try {
    await Promise.all(Array.from({ length: laneCount }, (_, idx) => workerLane(idx + 1)));

    // 收尾前等待最后一批已发出的 sa.gif 曝光信标完成广场后端异步落库
    if (!stopRequested() && !abortError && creditedGain < targetCount && validOpenings > creditedGain) {
      await settleInFlightBeacons(earlyStopTriggered ? 6000 : 11500);
    }
  } finally {
    await pool.close();
  }

  const stopped = stopRequested();
  if (abortError && !stopped) {
    console.error(abortError);
    writeStatus({
      postId: post.id,
      url: post.url,
      title: knownTitle,
      targetCount,
      concurrency: laneCount,
      initialViewCount,
      viewCount: highestViewCount,
      visits: creditedGain,
      phase: 'error',
      message: abortError + (creditedGain > 0 ? `（已增加 ${creditedGain} 次）` : ''),
      ok: false,
    });
    process.exitCode = 1;
    return;
  }

  const finalTail = `（广场浏览量 ${initialViewCount} → ${highestViewCount}）`;
  let finalMsg = '';
  if (stopped) {
    finalMsg = `已停止，本次有效增加 ${creditedGain}/${targetCount} 次${finalTail}`;
  } else if (creditedGain >= targetCount) {
    finalMsg = `已完成，有效增加 ${creditedGain}/${targetCount} 次${finalTail}`;
  } else if (earlyStopTriggered) {
    finalMsg =
      `连续 ${beaconsSinceLastGain} 次曝光上报且等待异步同步后浏览量未再增长（单 IP 可能触达同帖短时阅读频控上限），` +
      `本次已有效增加 ${creditedGain}/${targetCount} 次${finalTail}，建议切换节点或启用代理池`;
  } else {
    finalMsg = `结束，实际有效增加 ${creditedGain}/${targetCount} 次${finalTail}`;
  }

  console.log(finalMsg);
  writeStatus({
    postId: post.id,
    url: post.url,
    title: knownTitle,
    targetCount,
    concurrency: laneCount,
    initialViewCount,
    viewCount: highestViewCount,
    visits: creditedGain,
    phase: stopped ? 'stopped' : (creditedGain > 0 ? 'valid' : 'error'),
    message: finalMsg,
    ok: !stopped && creditedGain >= targetCount,
  });
  if (!stopped && creditedGain === 0) process.exitCode = 1;
}

// ==================== 自检套件（--self-test） ====================

function selfTest() {
  const vm = require('vm');
  const parsed = parsePostUrl('https://www.binance.com/zh-CN/square/post/34151664890306');
  const shareParsed = parsePostUrl('https://app.binance.com/uni-qr/cpos/34151664890306?r=123');
  const articleParsed = parsePostUrl('https://app.binance.com/uni-qr/cart/34151664890306?l=zh-CN');
  const videoParsed = parsePostUrl('https://app.binance.com/uni-qr/cvid/34151664890306');
  const replayParsed = parsePostUrl('https://app.binance.com/uni-qr/cspr/50118651564729?r=abc');
  if (
    !parsed || parsed.id !== '34151664890306' || parsed.url.indexOf('/square/post/34151664890306') < 0 ||
    !shareParsed || shareParsed.id !== '34151664890306' || shareParsed.url !== parsed.url ||
    !articleParsed || articleParsed.id !== '34151664890306' || articleParsed.kind !== 'article' ||
    !videoParsed || videoParsed.id !== '34151664890306' || videoParsed.kind !== 'video' ||
    !replayParsed || replayParsed.id !== '50118651564729' || replayParsed.kind !== 'replay' ||
    replayParsed.url.indexOf('/square/audio/replay?id=50118651564729') < 0
  ) {
    console.error('多形态广场帖子/长文/视频/回放链接解析失败');
    process.exitCode = 1;
    return;
  }

  const seeded = seedCookies([
    { name: 'aws-waf-token', value: 'token', domain: '.binance.com' },
    { name: 'bnc-uuid', value: 'device' },
    { name: 'BNC_FV_KEY', value: 'finger' },
  ]);
  if (seeded.length !== 1 || seeded[0].name !== 'aws-waf-token') {
    console.error('数据包只应保留验证 Cookie');
    process.exitCode = 1;
    return;
  }
  const newer = seedCookies([
    { name: 'aws-waf-token', value: 'old-token', expires: 10 },
    { name: 'aws-waf-token', value: 'new-token', expires: 20 },
  ]);
  if (newer.length !== 2 || newer[0].value !== 'new-token') {
    console.error('应优先使用较新的验证 Cookie');
    process.exitCode = 1;
    return;
  }

  const ua1 = pickFakeUa();
  const ua2 = pickFakeUa();
  const packet = buildDetailRequest(parsed, ua1, 'waf-value', '11111111-1111-1111-1111-111111111111');
  const again = buildDetailRequest(parsed, ua2, 'waf-value', '22222222-2222-2222-2222-222222222222');
  if (
    !needsHuman({ status: 202, body: '' }) ||
    !needsHuman({ status: 200, wafAction: 'challenge', body: '' }) ||
    !needsHuman({ status: 302, body: '' }) ||
    !needsHuman({ status: 200, body: '<html><script>window.gokuProps={}</script></html>' }) ||
    !needsHuman({ status: 200, body: '<html><div id="captcha-container"></div></html>' }) ||
    needsHuman({ status: 200, body: '{"code":"000000","data":{"viewCount":1,"text":"安全验证"}}' }) ||
    needsHuman({ status: 403, body: '{"code":"000002"}' }) ||
    needsHuman({ status: 404, body: '<html>not found</html>' }) ||
    needsHuman({ status: 451, body: '<html>restricted</html>' }) ||
    viewRise(320, 320) !== 0 ||
    viewRise(320, 323) !== 3 ||
    viewRise(null, 321) !== 0 ||
    nextBaseline(203, 200) !== 203 ||
    nextBaseline(203, 204) !== 204
  ) {
    console.error('人机验证与计数差值识别失败');
    process.exitCode = 1;
    return;
  }

  const bagTitle = { apiReady: false, viewCount: null, title: '' };
  if (!takeDetail('{"code":"000000","data":{"viewCount":"512","title":"BTC 行情复盘 | Binance Square"}}', bagTitle) || bagTitle.viewCount !== 512 || bagTitle.title !== 'BTC 行情复盘') {
    console.error('帖子详情标题与浏览量提取失败');
    process.exitCode = 1;
    return;
  }
  if (
    packet.path.indexOf('/special/content/detail/34151664890306') < 0 ||
    packet.headers.Cookie.indexOf('bnc-uuid=11111111-1111-1111-1111-111111111111') < 0 ||
    packet.headers.Cookie.indexOf('BNC_FV_KEY') >= 0 ||
    packet.headers.Cookie === again.headers.Cookie ||
    !packet.headers['device-info'] ||
    !packet.headers['Sec-CH-UA']
  ) {
    console.error('详情请求头或设备指纹构造异常');
    process.exitCode = 1;
    return;
  }
  if (
    parseVisitCount('1') !== 1 ||
    parseVisitCount(String(MAX_VISITS)) !== MAX_VISITS ||
    parseVisitCount('0') ||
    parseVisitCount(String(MAX_VISITS + 1)) ||
    parseConcurrency('3') !== 3 ||
    parseConcurrency(String(MAX_POST_CONCURRENCY)) !== MAX_POST_CONCURRENCY ||
    parseConcurrency('0') ||
    parseConcurrency(String(MAX_POST_CONCURRENCY + 1))
  ) {
    console.error('访问次数或并发范围校验失败');
    process.exitCode = 1;
    return;
  }
  if (parsePostUrl('47489811097497')) {
    console.error('裸数字房间 ID 不应该当成帖子');
    process.exitCode = 1;
    return;
  }

  // 验证现代 Reduced-UA 格式（Chrome/<major>.0.0.0 + 完整 fullVersionList）
  if (
    !/Chrome\/\d+\.0\.0\.0/.test(ua1.userAgent) ||
    /Edg\/|OPR\/|Firefox/.test(ua1.userAgent) ||
    ua1.platform !== 'Win32' ||
    Number(ua1.major) < 136
  ) {
    console.error('UA 未对齐现代 Windows Chrome Reduced-UA 规范');
    process.exitCode = 1;
    return;
  }
  let changed = false;
  for (let n = 0; n < 12; n++) {
    const nextUa = pickFakeUa();
    if (nextUa.full !== ua1.full) {
      changed = true;
      break;
    }
  }
  if (!changed) {
    console.error('UA 指纹库未发生轮换');
    process.exitCode = 1;
    return;
  }

  // 验证 DOM 识别（AWS WAF 202 gokuProps / 美国 451 受限 / 长文路由 /square/article/）
  const evalDom = (id, mock) => vm.runInNewContext(`(${inspectPostPageDom.toString()})(${JSON.stringify(id)})`, mock);
  const wafDom = evalDom('34151664890306', {
    window: { gokuProps: { key: '1' } },
    location: { hostname: 'www.binance.com', pathname: '/zh-CN/square/post/34151664890306', search: '' },
    document: { title: '', body: { innerText: '' }, getElementById: () => null, querySelector: () => null },
  });
  const articleDom = evalDom('34151664890306', {
    window: {},
    location: { hostname: 'www.binance.com', pathname: '/zh-CN/square/article/34151664890306', search: '' },
    document: {
      title: '投研长文',
      body: { innerText: '这是一篇超过一百二十个字符的深度投研文章内容'.repeat(10) },
      getElementById: (id) => (id === '__APP' ? {} : null),
      querySelector: () => null,
    },
  });
  if (!wafDom.challenge || wafDom.contentReady || !articleDom.onPost || !articleDom.contentReady) {
    console.error('帖子 DOM 状态识别自检失败');
    process.exitCode = 1;
    return;
  }

  if (
    !isCacheableStaticAsset('https://bin.bnbstatic.com/static/chunks/page-123.js') ||
    !isCacheableStaticAsset('https://unpkg.bnbstatic.com/lib.mjs') ||
    !isCacheableStaticAsset('https://bin.bnbstatic.com/static/css/main.css') ||
    !isCacheableStaticAsset('https://public.bnbstatic.com/unpkg/monitor/reporter-sdk@4.5.62.js') ||
    isCacheableStaticAsset('https://edge.sdk.awswaf.com/challenge.js') ||
    isCacheableStaticAsset('https://www.binance.com/bapi/composite/v3/friendly/pgc/content/123') ||
    isCacheableStaticAsset('https://api.saasexch.com/bapi/fe/usd/sa.gif?project=binance')
  ) {
    console.error('帖子静态 JS/CSS 缓存白名单错误');
    process.exitCode = 1;
    return;
  }

  if (
    THIRD_PARTY_BLOAT_RE.test('https://api.saasexch.com/bapi/fe/usd/sa.gif?project=binance') ||
    THIRD_PARTY_BLOAT_RE.test('https://public.bnbstatic.com/unpkg/monitor/reporter-sdk@4.5.62.js') ||
    THIRD_PARTY_BLOAT_RE.test('https://api.saasexch.com/bapi/fe/pda/v1/submit/web/batch?project=abc') ||
    !THIRD_PARTY_BLOAT_RE.test('https://www.googletagmanager.com/gtm.js?id=GTM-123')
  ) {
    console.error('一阶曝光埋点域名不应被拦截');
    process.exitCode = 1;
    return;
  }

  const fakeSaPayload = 'data_list=' + encodeURIComponent(Buffer.from(JSON.stringify([
    { event: 'pageView', properties: { elementID: 'Binance_web_feed_short_post_view', df_5: '34151664890306' } },
  ])).toString('base64'));
  const fakeNoisePayload = 'data_list=' + encodeURIComponent(Buffer.from(JSON.stringify([
    { event: '$pageview', properties: {} },
    { event: 'pageView', properties: { elementID: 'Content_Square_SeeTranslation_Button_Impression', df_5: '34151664890306' } },
  ])).toString('base64'));
  if (
    !saPayloadMatchesPostView(fakeSaPayload, '34151664890306', 'post') ||
    saPayloadMatchesPostView(fakeNoisePayload, '34151664890306', 'post')
  ) {
    console.error('广场帖子曝光信标识别自检失败');
    process.exitCode = 1;
    return;
  }

  const countPath = path.join(__dirname, 'tmp', '.post-visit-counts.selftest.json');
  fs.mkdirSync(path.dirname(countPath), { recursive: true });
  process.env.POST_COUNTS_FILE = countPath;
  try {
    fs.rmSync(countPath, { force: true });
    const first = noteVisit(parsed, '自检标题', ua1.label, 101);
    const third = noteVisitDelta(parsed, 2, '自检标题', ua2.label, 103);
    if (first !== 1 || third !== 3 || visitsOf(parsed.id) !== 3) {
      console.error('访问次数累加异常');
      process.exitCode = 1;
      return;
    }
  } finally {
    delete process.env.POST_COUNTS_FILE;
    fs.rmSync(countPath, { force: true });
    fs.rmSync(countPath + '.tmp', { force: true });
  }
  console.log('帖子访问自检通过');
}

function parseCli(argv) {
  const args = argv.slice(2).filter((arg) => arg !== '--headed');
  let count = 1;
  let concurrency = DEFAULT_POST_CONCURRENCY;
  const parts = [];
  for (let i = 0; i < args.length; i++) {
    if (args[i] === '--count') {
      const parsed = parseVisitCount(args[i + 1]);
      if (!parsed) {
        console.error('次数只能是 1 到 ' + MAX_VISITS);
        process.exit(1);
      }
      count = parsed;
      i += 1;
    } else if (args[i] === '--concurrency') {
      const parsed = parseConcurrency(args[i + 1]);
      if (!parsed) {
        console.error('并发只能是 1 到 ' + MAX_POST_CONCURRENCY);
        process.exit(1);
      }
      concurrency = parsed;
      i += 1;
    } else {
      parts.push(args[i]);
    }
  }
  return { count, concurrency, post: parsePostUrl(parts.join(' ')) };
}

if (require.main === module) {
  if (process.argv.includes('--self-test')) {
    selfTest();
    process.exit(process.exitCode || 0);
  }

  const cli = parseCli(process.argv);
  if (!cli.post) {
    console.error('请传入广场帖子链接（支持短帖/cpos/、长文/cart/、视频/cvid/、回放/cspr/ 或网页链）');
    process.exit(1);
  }

  runVisits(cli.post, cli.count, cli.concurrency).then(() => {
    process.exit(process.exitCode || 0);
  }).catch((e) => {
    if (stopRequested() || (e && e.code === 'STOPPED')) {
      writeStatus({ phase: 'stopped', message: '已停止', ok: false });
      process.exit(0);
    }
    console.error('帖子访问失败:', e && e.message ? e.message : e);
    writeStatus({ phase: 'error', message: String(e && e.message ? e.message : e).slice(0, 180), ok: false });
    process.exit(1);
  });
}

module.exports = {
  readPublicCount,
  parsePostUrl,
  parseVisitCount,
  parseConcurrency,
  saPayloadMatchesPostView,
};
