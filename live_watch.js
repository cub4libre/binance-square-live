// 开播监控：盯主播，开播后用数据包模式派游客进房；下播或监控到期后自动停挂机。
// 探测走公开接口，不占登录态；支持可选代理池、网络抖动防误判下播、连续异常退避冷却与监控有效天数。

const https = require('https');
const http = require('http');
const fs = require('fs');
const path = require('path');
const {
  parseRoomInput,
  writeFileAtomicSync,
  decodeHttpBodyBuffer,
  buildPublicBapiHeaders,
  proxyAgentFor,
  pickNextProxy,
} = require('./square_common');

const BASE = 'https://www.binance.com';

const TICK_MS = 5000;
const POLL_MIN_SEC = 10;
const POLL_DEFAULT_SEC = 30;
const END_CONFIRM = 2;
const END_RECHECK_MS = 8000;
const DISPATCH_PAUSE_MS = 120000;
const CRASH_WINDOW_MS = 90000;
const CRASH_STREAK_MAX = 3;
const EXPIRE_DAYS_MAX = 3650;
const DAY_MS = 86400000;
const EVENT_KEEP = 16;
const THREADS_MAX = 100000;
const MINT_MAX = 24;

function badRequest(message) {
  const err = new Error(message);
  err.statusCode = 400;
  return err;
}

function clampInt(v, min, max, fallback) {
  const n = Math.floor(Number(v));
  if (!Number.isFinite(n)) return fallback;
  return Math.min(max, Math.max(min, n));
}

/** 0 = 永久不过期 */
function normalizeExpireDays(v) {
  const n = Math.floor(Number(v));
  if (!Number.isFinite(n) || n <= 0) return 0;
  return Math.min(EXPIRE_DAYS_MAX, n);
}

function computeExpiresAt(expireDays, fromMs = Date.now()) {
  if (!expireDays) return null;
  const base = Number(fromMs);
  const t = Number.isFinite(base) ? base : Date.now();
  return new Date(t + expireDays * DAY_MS).toISOString();
}

function isExpired(w, now = Date.now()) {
  if (!w || !w.expiresAt) return false;
  const t = Date.parse(w.expiresAt);
  return Number.isFinite(t) && t <= now;
}

function nid() {
  return 'lw_' + Date.now().toString(36) + '_' + Math.random().toString(36).slice(2, 7);
}

function audioRoomId(text) {
  const parsed = parseRoomInput(text);
  return parsed ? parsed.roomId : '';
}

function bapi(pathname, { method = 'GET', body } = {}) {
  return new Promise((resolve, reject) => {
    const url = new URL(pathname.startsWith('http') ? pathname : BASE + pathname);
    const payload = body != null ? JSON.stringify(body) : null;
    const isHttps = url.protocol !== 'http:';
    const lib = isHttps ? https : http;
    const proxy = isHttps ? pickNextProxy() : null;
    const headers = buildPublicBapiHeaders({
      referer: BASE + '/zh-CN/square',
      jsonContent: true,
    });
    if (payload) headers['content-length'] = Buffer.byteLength(payload);
    let settled = false;
    const finish = (err, val) => {
      if (settled) return;
      settled = true;
      if (err) reject(err);
      else resolve(val);
    };
    const req = lib.request(
      {
        protocol: url.protocol,
        hostname: url.hostname,
        path: url.pathname + url.search,
        method,
        agent: proxy ? proxyAgentFor(proxy) : undefined,
        headers,
        timeout: 15000,
      },
      (res) => {
        const chunks = [];
        let size = 0;
        res.on('data', (chunk) => {
          size += chunk.length;
          if (size > 2000000) {
            req.destroy(new Error('响应过大'));
            return;
          }
          chunks.push(chunk);
        });
        res.on('end', () => {
          if (res.statusCode === 451) {
            finish(new Error('当前 IP 所在地区受限（HTTP 451），请切换非美节点或启用代理池'));
            return;
          }
          const wafAction = (res.headers && res.headers['x-amzn-waf-action']) || '';
          const text = decodeHttpBodyBuffer(
            Buffer.concat(chunks),
            res.headers && res.headers['content-encoding'],
          );
          if (res.statusCode === 202 || wafAction) {
            finish(new Error('触发 AWS WAF 验证（HTTP 202），请先启动一次挂机或帖子访问完成人机验证'));
            return;
          }
          let json = null;
          try {
            json = JSON.parse(text);
          } catch (e) {
            finish(new Error('币安接口返回异常（HTTP ' + res.statusCode + '）'));
            return;
          }
          finish(null, { json, text });
        });
        res.on('error', (err) => finish(err));
      },
    );
    req.on('error', (err) => finish(err));
    req.on('timeout', () => req.destroy(new Error('探测超时')));
    if (payload) req.write(payload);
    req.end();
  });
}

async function fetchStreamer(query) {
  const { json, text } = await bapi('/bapi/composite/v3/friendly/pgc/user/client', {
    method: 'POST',
    body: query,
  });
  if (String(json.code) !== '000000') {
    const err = new Error('查询主播失败: ' + (json.message || json.code || '未知错误'));
    err.bizError = true;
    throw err;
  }
  const d = json.data || {};
  if (!d.squareUid) return null;
  const vo = d.liveStatusVO && typeof d.liveStatusVO === 'object' ? d.liveStatusVO : null;
  let roomId = '';
  const voCanceled = vo && vo.status != null && Number(vo.status) === 5;
  const voNotLive = vo && vo.liveStatus != null && Number(vo.liveStatus) !== 1;
  if (vo && vo.contentId != null && !voCanceled && !voNotLive) {
    roomId = String(vo.contentId);
    // 房间号可能超出 JS 安全整数，优先从原文提取完整数字串
    const m = text.match(/"liveStatusVO"\s*:\s*\{[^{}]*?"contentId"\s*:\s*"?(\d+)"?/);
    if (m) roomId = m[1];
    if (!/^\d+$/.test(roomId)) roomId = '';
  }
  return {
    squareUid: String(d.squareUid),
    username: String(d.username || ''),
    displayName: String(d.displayName || d.username || ''),
    roomId,
    onlineCount: vo && vo.onlineCount != null ? vo.onlineCount : null,
  };
}

async function fetchRoomDetail(roomId) {
  const { json } = await bapi(
    '/bapi/square/v2/friendly/square-live/space/room-detail?contentId=' + encodeURIComponent(roomId),
  );
  if (String(json.code) !== '000000') {
    const err = new Error('房间详情失败: ' + (json.message || json.code || '未知错误'));
    err.bizError = true;
    throw err;
  }
  const d = json.data || {};
  return {
    liveStatus: d.liveStatus,
    status: d.status,
    title: String(d.title || ''),
    onlineCount: d.onlineCount != null ? d.onlineCount : null,
    hostSquareUid: String((d.userInfo && d.userInfo.squareUid) || ''),
  };
}

async function resolveStreamerInput(input) {
  const raw = String(input || '').trim();
  if (!raw) throw badRequest('请填写主播的主页链接、用户名或直播间链接');

  const rid = audioRoomId(raw);
  if ((/\/square\/(?:audio|live|space)|\/cspa\//i.test(raw)) && rid) {
    const detail = await fetchRoomDetail(rid);
    if (!detail.hostSquareUid) throw badRequest('这间房查不到主播');
    const host = await fetchStreamer({ squareUid: detail.hostSquareUid });
    if (!host) throw badRequest('这间房的主播资料查不到');
    return host;
  }

  let key = raw;
  const m = raw.match(/\/(?:square\/(?:profile|user)|cpro)\/([^/?#\s]+)/i);
  if (m) {
    try {
      key = decodeURIComponent(m[1]);
    } catch (e) {
      key = m[1];
    }
  }
  key = key.replace(/^@/, '').trim();
  if (!key || /[\s/]/.test(key)) {
    throw badRequest('认不出这个主播，请填主页链接、用户名或直播间链接');
  }
  const hit = (await fetchStreamer({ username: key })) || (await fetchStreamer({ squareUid: key }));
  if (!hit) throw badRequest('找不到这个广场账号：' + key);
  return hit;
}

/**
 * 探测主播直播状态（严守契约：必须经 room-detail 校验 liveStatus === 1 且 status !== 5 才算开播）：
 * 当正在监控直播中（knownRoomId 非空）且复核房间详情遇到网络超时/5xx（非 bizError）时直接向上抛错，
 * 避免网络瞬断被吞为离线后误增 missStreak 杀掉正在挂机的房间。
 */
async function probeLive(squareUid, knownRoomId) {
  const who = await fetchStreamer({ squareUid });
  if (!who) throw new Error('主播资料查不到（可能已注销或改号）');
  const base = { displayName: who.displayName, username: who.username };
  const candidateIds = [];
  if (who.roomId) candidateIds.push(who.roomId);
  if (knownRoomId && !candidateIds.includes(knownRoomId)) candidateIds.push(knownRoomId);

  for (const rid of candidateIds) {
    let detail = null;
    try {
      detail = await fetchRoomDetail(rid);
    } catch (e) {
      if (knownRoomId && (!e || !e.bizError)) throw e;
      detail = null;
    }
    if (detail && Number(detail.status) !== 5 && Number(detail.liveStatus) === 1) {
      return {
        ...base,
        live: true,
        roomId: rid,
        title: detail.title || '',
        onlineCount: detail.onlineCount != null ? detail.onlineCount : who.onlineCount,
      };
    }
  }
  return { ...base, live: false };
}

function freshState() {
  return {
    phase: 'unknown',
    roomId: '',
    title: '',
    onlineCount: null,
    liveSince: null,
    lastCheckAt: 0,
    lastOkAt: 0,
    lastError: '',
    errLoggedAt: 0,
    probing: false,
    missStreak: 0,
    dispatchStreak: 0,
    dispatchWindowAt: 0,
    pauseUntil: 0,
    pendingManualRestart: false,
    events: [],
  };
}

function pushEvent(st, type, message) {
  if (!st) return;
  if (!Array.isArray(st.events)) st.events = [];
  st.events.push({
    t: new Date().toISOString(),
    type: String(type || 'info'),
    message: String(message || '').slice(0, 200),
  });
  if (st.events.length > EVENT_KEEP) st.events = st.events.slice(-EVENT_KEEP);
}

/**
 * @param {object} hooks
 * @param {(line:string)=>void} hooks.log
 * @param {(body:object)=>{ok:boolean,error?:string}} hooks.startHang
 * @param {(roomId:string)=>{ok:boolean,error?:string}} hooks.stopHang
 * @param {(roomId:string)=>boolean} hooks.isHanging
 * @param {string} [hooks.storePath]
 * @param {{maxThreads?:number,maxMint?:number}} [hooks.limits]
 */
function createLiveWatch(hooks) {
  const storePath = hooks.storePath || path.join(__dirname, 'tmp', 'live-watch.json');
  const maxThreads = hooks.limits && hooks.limits.maxThreads ? hooks.limits.maxThreads : THREADS_MAX;
  const maxMint = hooks.limits && hooks.limits.maxMint ? hooks.limits.maxMint : MINT_MAX;

  let watchers = [];
  let loaded = false;
  let timer = null;
  const runtime = new Map();

  const log = (line) => hooks.log('[开播监控] ' + line);

  function ensureStoreDir() {
    fs.mkdirSync(path.dirname(storePath), { recursive: true });
  }

  function load() {
    if (loaded) return;
    loaded = true;
    try {
      if (!fs.existsSync(storePath)) {
        watchers = [];
        return;
      }
      const rows = JSON.parse(fs.readFileSync(storePath, 'utf8'));
      watchers = (Array.isArray(rows) ? rows : []).filter((r) => r && r.id && r.squareUid).map(normalizeRow);
    } catch (e) {
      watchers = [];
      log('读取监控列表失败: ' + e.message);
    }
  }

  function persist() {
    ensureStoreDir();
    writeFileAtomicSync(storePath, JSON.stringify(watchers, null, 2));
  }

  function normalizeRow(r) {
    const createdAt = r.createdAt || new Date().toISOString();
    const expireDays = normalizeExpireDays(r.expireDays);
    let expiresAt = r.expiresAt ? String(r.expiresAt) : null;
    if (!expireDays) {
      expiresAt = null;
    } else if (!expiresAt) {
      const createdMs = Date.parse(createdAt);
      expiresAt = computeExpiresAt(expireDays, Number.isFinite(createdMs) ? createdMs : Date.now());
    }
    return {
      id: String(r.id),
      input: String(r.input || ''),
      squareUid: String(r.squareUid),
      username: String(r.username || ''),
      displayName: String(r.displayName || r.username || ''),
      enabled: r.enabled !== false,
      threads: clampInt(r.threads, 1, maxThreads, 1),
      mint: clampInt(r.mint, 1, maxMint, 2),
      pollSec: clampInt(r.pollSec, POLL_MIN_SEC, 3600, POLL_DEFAULT_SEC),
      headed: !!r.headed,
      expireDays,
      expiresAt,
      createdAt,
      updatedAt: r.updatedAt || new Date().toISOString(),
    };
  }

  const byId = (id) => watchers.find((w) => w.id === String(id)) || null;
  const nameOf = (w) => w.displayName || w.username || w.squareUid;

  function stateOf(id) {
    let st = runtime.get(id);
    if (!st) {
      st = freshState();
      runtime.set(id, st);
    }
    return st;
  }

  function resetLive(st, phase) {
    st.phase = phase;
    st.roomId = '';
    st.title = '';
    st.onlineCount = null;
    st.liveSince = null;
    st.missStreak = 0;
    st.dispatchStreak = 0;
    st.dispatchWindowAt = 0;
    st.pauseUntil = 0;
    st.pendingManualRestart = false;
  }

  function dispatchHang(w, roomId, { manual = false } = {}) {
    const st = stateOf(w.id);
    const now = Date.now();
    if (manual) {
      st.dispatchStreak = 0;
      st.dispatchWindowAt = 0;
      st.pauseUntil = 0;
    } else {
      if (now < st.pauseUntil) return false;
      if (!st.dispatchWindowAt || now - st.dispatchWindowAt > CRASH_WINDOW_MS) {
        st.dispatchWindowAt = now;
        st.dispatchStreak = 0;
      }
      st.dispatchStreak += 1;
      if (st.dispatchStreak > CRASH_STREAK_MAX) {
        st.dispatchStreak = 0;
        st.dispatchWindowAt = 0;
        st.pauseUntil = now + DISPATCH_PAUSE_MS;
        const pauseMsg = `挂机进程短时间内连续退出 ${CRASH_STREAK_MAX} 次，冷却暂停 ${Math.round(DISPATCH_PAUSE_MS / 60000)} 分钟后重试`;
        pushEvent(st, 'pause', pauseMsg);
        log(nameOf(w) + '：' + pauseMsg);
        return false;
      }
    }

    const result = hooks.startHang({
      roomId: String(roomId),
      threads: w.threads,
      mint: w.mint,
      parallel: true,
      packet: true,
      headed: !!w.headed,
      duration: 0,
    });
    if (!result || !result.ok) {
      const err = (result && result.error) || '启动挂机失败';
      pushEvent(st, 'dispatch_fail', err);
      log(nameOf(w) + '：派游客失败: ' + err);
      return false;
    }
    const msg = (manual ? '更新挂机 ' : '派游客 ') + w.threads + ' · 并行 ' + w.mint + ' · 房间 ' + roomId;
    pushEvent(st, 'dispatch', msg);
    log(nameOf(w) + '：' + msg);
    return true;
  }

  function stopHangRoom(w, st, why) {
    const roomId = st.roomId;
    if (roomId && hooks.isHanging(roomId)) {
      const r = hooks.stopHang(roomId);
      if (r && !r.ok) log(nameOf(w) + '：停止挂机失败: ' + (r.error || ''));
    }
    const msg = why + (roomId ? '（房间 ' + roomId + '）' : '');
    pushEvent(st, 'live_off', msg);
    resetLive(st, 'idle');
    log(nameOf(w) + '：' + msg);
  }

  function enterLive(w, st, probeInfo) {
    resetLive(st, 'live');
    st.roomId = String(probeInfo.roomId);
    st.title = probeInfo.title || '';
    st.onlineCount = probeInfo.onlineCount != null ? probeInfo.onlineCount : null;
    st.liveSince = new Date().toISOString();
    const msg = '开播：房间 ' + st.roomId + (st.title ? '「' + st.title.slice(0, 40) + '」' : '') + '，目标游客 ' + w.threads;
    pushEvent(st, 'live_on', msg);
    log(nameOf(w) + ' ' + msg);
    dispatchHang(w, st.roomId, { manual: true });
  }

  async function probe(id) {
    const first = byId(id);
    if (!first) return;
    const st = stateOf(id);
    if (st.probePromise) return st.probePromise;
    st.probing = true;
    st.lastCheckAt = Date.now();
    st.probePromise = (async () => {
      try {
        const r = await probeLive(first.squareUid, st.phase === 'live' ? st.roomId : '');
        const w = byId(id);
        if (!w || !w.enabled || w.squareUid !== first.squareUid) return;
        if (runtime.get(id) !== st) return;
        st.lastOkAt = Date.now();
        st.lastError = '';
        if ((r.displayName && r.displayName !== w.displayName) || (r.username && r.username !== w.username)) {
          w.displayName = r.displayName || w.displayName;
          w.username = r.username || w.username;
          persist();
        }
        if (r.live) {
          st.missStreak = 0;
          if (st.phase !== 'live') {
            enterLive(w, st, r);
          } else if (String(r.roomId) !== String(st.roomId)) {
            stopHangRoom(w, st, '换了新房间');
            enterLive(w, st, r);
          } else {
            st.onlineCount = r.onlineCount != null ? r.onlineCount : st.onlineCount;
            if (r.title) st.title = r.title;
            // 修复：同房间已在挂机中时不再每 30 秒重复重写人数文件和刷日志
            if (!hooks.isHanging(st.roomId) && Date.now() >= st.pauseUntil) {
              const isManual = !!st.pendingManualRestart;
              st.pendingManualRestart = false;
              dispatchHang(w, st.roomId, { manual: isManual });
            }
          }
          return;
        }
        if (st.phase !== 'live') {
          st.phase = 'idle';
          return;
        }
        st.missStreak += 1;
        if (st.missStreak >= END_CONFIRM) {
          stopHangRoom(w, st, '已下播，停止挂机');
        } else {
          st.lastCheckAt = Date.now() - w.pollSec * 1000 + END_RECHECK_MS;
        }
      } catch (e) {
        st.lastError = String(e && e.message ? e.message : e);
        if (Date.now() - st.errLoggedAt > 5 * 60 * 1000) {
          st.errLoggedAt = Date.now();
          log(nameOf(first) + '：探测失败，稍后重试（' + st.lastError.slice(0, 100) + '）');
        }
      } finally {
        st.probing = false;
        st.probePromise = null;
      }
    })();
    return st.probePromise;
  }

  /** 到期自动停止挂机并从监控列表删除 */
  function purgeExpired() {
    const now = Date.now();
    const doomed = watchers.filter((w) => isExpired(w, now));
    if (!doomed.length) return;
    for (const w of doomed) {
      const st = runtime.get(w.id);
      if (st && st.phase === 'live') {
        try {
          stopHangRoom(w, st, '监控到期');
        } catch (e) {
          log(nameOf(w) + '：到期停挂失败: ' + (e && e.message ? e.message : e));
          resetLive(st, 'unknown');
        }
      } else if (st) {
        resetLive(st, 'unknown');
      }
      runtime.delete(w.id);
      log(nameOf(w) + '：监控到期（设定 ' + (w.expireDays || '?') + ' 天），已自动停止并移除');
    }
    const ids = new Set(doomed.map((w) => w.id));
    watchers = watchers.filter((w) => !ids.has(w.id));
    persist();
  }

  function tick() {
    purgeExpired();
    const now = Date.now();
    for (const w of watchers) {
      if (!w.enabled) continue;
      const st = stateOf(w.id);
      if (!st.probing && now - st.lastCheckAt >= w.pollSec * 1000) {
        void probe(w.id);
      }
      if (st.phase === 'live' && st.roomId && !hooks.isHanging(st.roomId) && !st.probing && now >= st.pauseUntil) {
        const isManual = !!st.pendingManualRestart;
        st.pendingManualRestart = false;
        dispatchHang(w, st.roomId, { manual: isManual });
      }
    }
  }

  function publicWatcher(w) {
    const st = runtime.get(w.id);
    const live = !!(w.enabled && st && st.phase === 'live');
    let expireInSec = null;
    if (w.expiresAt) {
      const t = Date.parse(w.expiresAt);
      if (Number.isFinite(t)) {
        expireInSec = Math.max(0, Math.ceil((t - Date.now()) / 1000));
      }
    }
    return {
      ...w,
      expireInSec,
      runtime: {
        phase: !w.enabled ? 'off' : (st && st.phase) || 'unknown',
        roomId: live ? st.roomId : '',
        title: live ? st.title : '',
        onlineCount: live ? st.onlineCount : null,
        liveSince: live ? st.liveSince : null,
        hanging: live ? hooks.isHanging(st.roomId) : false,
        pausedUntil: live && st.pauseUntil > Date.now() ? new Date(st.pauseUntil).toISOString() : null,
        lastCheckAt: st && st.lastOkAt ? new Date(st.lastOkAt).toISOString() : null,
        lastError: w.enabled ? (st && st.lastError) || '' : '',
        events: Array.isArray(st && st.events) ? st.events.slice(-8) : [],
      },
    };
  }

  return {
    start() {
      load();
      if (timer) return;
      timer = setInterval(tick, TICK_MS);
      const on = watchers.filter((w) => w.enabled).length;
      if (on) log('已恢复 ' + on + ' 个主播的监控');
      tick();
    },

    stop() {
      if (timer) {
        clearInterval(timer);
        timer = null;
      }
    },

    list() {
      load();
      return watchers.map(publicWatcher);
    },

    async save(body) {
      load();
      const id = String((body && body.id) || '').trim();
      const prev = id ? byId(id) : null;
      if (id && !prev) throw badRequest('这条监控已经不在了');

      const input = String((body && body.input != null ? body.input : prev && prev.input) || '').trim();
      let who = prev
        ? { squareUid: prev.squareUid, username: prev.username, displayName: prev.displayName }
        : null;
      if (!prev || input !== prev.input) {
        who = await resolveStreamerInput(input);
      }
      if (watchers.some((w) => w.squareUid === who.squareUid && w.id !== id)) {
        throw badRequest((who.displayName || who.username) + ' 已经在监控列表里');
      }

      const now = new Date().toISOString();
      const expireDays = body && body.expireDays != null
        ? normalizeExpireDays(body.expireDays)
        : normalizeExpireDays(prev && prev.expireDays);
      let expiresAt = null;
      if (expireDays > 0) {
        if (!prev || Number(prev.expireDays) !== expireDays) {
          expiresAt = computeExpiresAt(expireDays);
        } else {
          expiresAt = prev.expiresAt || computeExpiresAt(expireDays, Date.parse(prev.createdAt) || Date.now());
        }
      }

      const row = normalizeRow({
        id: (prev && prev.id) || nid(),
        input,
        squareUid: who.squareUid,
        username: who.username,
        displayName: who.displayName,
        enabled: body && body.enabled != null ? body.enabled : (prev ? prev.enabled : true),
        threads: body && body.threads != null ? body.threads : (prev && prev.threads),
        mint: body && body.mint != null ? body.mint : (prev && prev.mint),
        pollSec: body && body.pollSec != null ? body.pollSec : (prev && prev.pollSec),
        headed: body && body.headed != null ? body.headed : (prev && prev.headed),
        expireDays,
        expiresAt,
        createdAt: (prev && prev.createdAt) || now,
        updatedAt: now,
      });

      const i = watchers.findIndex((w) => w.id === row.id);
      if (i >= 0) watchers[i] = row;
      else watchers.push(row);
      persist();

      if (prev && (prev.squareUid !== row.squareUid || prev.enabled !== row.enabled)) {
        const st = runtime.get(row.id);
        if (st && st.phase === 'live' && st.roomId) {
          if (hooks.isHanging(st.roomId)) hooks.stopHang(st.roomId);
        }
        if (st) resetLive(st, 'unknown');
        runtime.delete(row.id);
      } else if (
        prev &&
        row.enabled &&
        (prev.threads !== row.threads || prev.mint !== row.mint || prev.headed !== row.headed)
      ) {
        const st = runtime.get(row.id);
        if (st && st.phase === 'live' && st.roomId) {
          if (prev.headed !== row.headed && hooks.isHanging(st.roomId)) {
            st.pendingManualRestart = true;
            hooks.stopHang(st.roomId);
          } else {
            dispatchHang(row, st.roomId, { manual: true });
          }
        }
      }
      if (row.enabled) {
        const st = stateOf(row.id);
        st.pauseUntil = 0;
        st.lastCheckAt = 0;
        void probe(row.id);
      }
      const expireNote = row.expireDays
        ? '，监控 ' + row.expireDays + ' 天（至 ' + String(row.expiresAt || '').slice(0, 10) + '）'
        : '，永久监控';
      log(
        (prev ? '已更新' : '已添加') +
          ' ' +
          nameOf(row) +
          '：游客 ' +
          row.threads +
          '，并行 ' +
          row.mint +
          '，每 ' +
          row.pollSec +
          's 检测' +
          expireNote,
      );
      return publicWatcher(row);
    },

    setEnabled(id, enabled) {
      load();
      const w = byId(id);
      if (!w) throw badRequest('这条监控已经不在了');
      const on = !!enabled;
      if (w.enabled !== on) {
        w.enabled = on;
        w.updatedAt = new Date().toISOString();
        persist();
        const st = runtime.get(w.id);
        if (!on && st && st.phase === 'live' && st.roomId && hooks.isHanging(st.roomId)) {
          hooks.stopHang(st.roomId);
        }
        if (st) resetLive(st, 'unknown');
        runtime.delete(w.id);
        log(nameOf(w) + '：监控已' + (on ? '开启' : '停用'));
      }
      if (on) void probe(w.id);
      return publicWatcher(w);
    },

    remove(id) {
      load();
      const w = byId(id);
      if (!w) return { ok: true, removed: false };
      watchers = watchers.filter((x) => x.id !== w.id);
      persist();
      const st = runtime.get(w.id);
      if (st && st.phase === 'live' && st.roomId && hooks.isHanging(st.roomId)) {
        hooks.stopHang(st.roomId);
      }
      if (st) resetLive(st, 'unknown');
      runtime.delete(w.id);
      log('已删除 ' + nameOf(w) + ' 的监控');
      return { ok: true, removed: true };
    },

    async checkNow(id) {
      load();
      const w = byId(id);
      if (!w) throw badRequest('这条监控已经不在了');
      if (!w.enabled) throw badRequest('先开启这条监控');
      const st = stateOf(w.id);
      st.pauseUntil = 0;
      await probe(w.id);
      const cur = byId(id);
      return cur ? publicWatcher(cur) : null;
    },
  };
}

module.exports = {
  createLiveWatch,
  resolveStreamerInput,
  probeLive,
};
