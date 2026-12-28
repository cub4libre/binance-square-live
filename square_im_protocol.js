// 币安广场音频直播 IM 协议与原版 4 步极速进房保活（严格对齐母项目 AutoBinance A/B 实测契约）：
// 1. 第 1 步：无痕领票捕获 room-detail-with-token (roomSessionProtocol=1) 或 live-token（严禁进房前置串行打 GET /room-detail）
// 2. 第 2 步：上报 ENTER_LIVE_V2 (POST /bapi/square/v1/friendly/square-live/user-action)
// 3. 第 3 步：建立常驻 square-im WebSocket（创建当帧同步挂载 error 空监听防 ws@8 崩溃）并严格等 OPEN
// 4. 第 4 步：WS OPEN 之后再调 HTTP join_group（含 token + X-Biz-Payload），随即发 1001 + 4301 + 4303 首帧
// 5. 双频焊死保活：一条 WS 焊死到底（零周期主动断线），每 ~5s 发 101 ping 校验真回包（超 30s 无回包即判死重连），
//    每 ~10s(±2s 抖动) 发 1001 + 4303（携带服务端 4304 下发的真实 hash），感知 2002 (OnKickedOffline) 踢下线重领

const https = require('https');
const crypto = require('crypto');
const { contentIdForApi, defaultProbeUa, proxyAgentFor, decodeHttpBodyBuffer } = require('./square_common');

function encodeVarint(n) {
  let x = BigInt(n);
  const out = [];
  while (x >= 0x80n) {
    out.push(Number((x & 0x7fn) | 0x80n));
    x >>= 7n;
  }
  out.push(Number(x));
  return Buffer.from(out);
}

function encodeStringField(fieldNum, str) {
  const data = Buffer.from(String(str), 'utf8');
  return Buffer.concat([
    Buffer.from([(fieldNum << 3) | 2]),
    encodeVarint(data.length),
    data,
  ]);
}

function encodeVarintField(fieldNum, num) {
  return Buffer.concat([
    Buffer.from([(fieldNum << 3) | 0]),
    encodeVarint(num),
  ]);
}

/**
 * 从 protobuf base64 中安全提取指定编号的 string 字段（如服务端 4304 推送的 field 3 hash）。
 * 遇到未知或截断字节静默返回空串，绝不抛错。
 */
function extractProtoStringField(b64, targetFieldNum) {
  if (!b64 || typeof b64 !== 'string') return '';
  try {
    const buf = Buffer.from(b64, 'base64');
    let offset = 0;
    const readVarint = () => {
      let val = 0n;
      let shift = 0n;
      while (offset < buf.length) {
        const b = buf[offset++];
        val |= BigInt(b & 0x7f) << shift;
        if ((b & 0x80) === 0) return val;
        shift += 7n;
        if (shift > 70n) return null;
      }
      return null;
    };
    while (offset < buf.length) {
      const tag = readVarint();
      if (tag === null) break;
      const fieldNum = Number(tag >> 3n);
      const wireType = Number(tag & 7n);
      if (wireType === 0) {
        if (readVarint() === null) break;
      } else if (wireType === 1) {
        offset += 8;
      } else if (wireType === 2) {
        const lenBig = readVarint();
        if (lenBig === null) break;
        const len = Number(lenBig);
        if (len < 0 || offset + len > buf.length) break;
        if (fieldNum === targetFieldNum) {
          return buf.subarray(offset, offset + len).toString('utf8');
        }
        offset += len;
      } else if (wireType === 5) {
        offset += 4;
      } else {
        break;
      }
    }
  } catch (e) { /* ignore */ }
  return '';
}

function makeResidentOp(sendID) {
  const rand = Math.random().toString(36).slice(2, 12);
  return rand + Date.now() + String(sendID);
}

function residentMessage(reqIdentifier, token, sendID, fields) {
  const op = makeResidentOp(sendID);
  const parts = typeof fields === 'function' ? fields(op) : [];
  return JSON.stringify({
    reqIdentifier,
    token,
    sendID,
    operationID: op,
    msgIncr: op,
    data: parts && parts.length ? Buffer.concat(parts).toString('base64') : '',
  });
}

function buildPingFrameText(token, sendID) {
  const op = makeResidentOp(sendID);
  return JSON.stringify({
    reqIdentifier: 101,
    token,
    sendID,
    operationID: op,
    msgIncr: op,
    data: '',
  });
}

function buildSeqSyncFrameText(roomId, token, sendID) {
  return residentMessage(1001, token, sendID, (op) => [
    encodeStringField(1, roomId),
    encodeStringField(2, sendID),
    encodeStringField(3, op),
  ]);
}

function buildSubscribeStatusFrameText(roomId, token, sendID) {
  return residentMessage(4301, token, sendID, () => [
    encodeVarintField(1, roomId),
    encodeVarintField(2, 1),
  ]);
}

function buildStatusHeartbeatFrameText(roomId, token, sendID, lastHash = '') {
  return residentMessage(4303, token, sendID, () => {
    const parts = [encodeVarintField(1, roomId)];
    if (lastHash) parts.push(encodeStringField(2, lastHash));
    return parts;
  });
}

/**
 * 构建常驻 IM 会话发送器（对齐官方前端双频保活与 4304 hash 状态机，同时向后兼容自检调用）。
 */
function buildResidentSender(resident) {
  const roomId = String(resident.roomId);
  const sendID = String(resident.sendID);
  const token = String(resident.token);
  const translateLang = resident.autoTranslateLang ? String(resident.autoTranslateLang) : '';
  const rawUa = resident.userAgent ? String(resident.userAgent) : '';
  // 修复旧代码传入裸版本号（如 "135.0.7049.84"）而非完整 User-Agent 的问题
  const userAgent = rawUa && /^\d+\.\d+\.\d+\.\d+$/.test(rawUa)
    ? `Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/${rawUa} Safari/537.36`
    : rawUa;
  let lastStatusHash = '';

  return {
    kind: 'resident',
    intervalMs: 10000,
    url: 'wss://nbstream.binance.com/square-im/msg/stream'
      + '?sendID=' + encodeURIComponent(sendID)
      + '&token=' + encodeURIComponent(token)
      + '&platformID=5&businessID=2'
      + '&operationID=' + encodeURIComponent(makeResidentOp(sendID))
      + '&translateLang=' + encodeURIComponent(translateLang),
    headers: Object.assign(
      { Origin: 'https://www.binance.com' },
      userAgent ? { 'User-Agent': userAgent } : {},
    ),
    get lastStatusHash() {
      return lastStatusHash;
    },
    resetHash() {
      lastStatusHash = '';
    },
    /** join_group 成功后发首轮 1001 + 4301（紧接着外部或 open 后会跟一次 send 发 4303） */
    open(ws) {
      ws.send(buildSeqSyncFrameText(roomId, token, sendID));
      ws.send(buildSubscribeStatusFrameText(roomId, token, sendID));
    },
    /** 状态心跳 4303（携带真实 4304 hash；未收到前省略 field 2，不再伪造随机 hash） */
    send(ws) {
      ws.send(buildStatusHeartbeatFrameText(roomId, token, sendID, lastStatusHash));
    },
    /** 周期群序列同步 1001 + 状态心跳 4303 */
    sendSeqAndStatus(ws) {
      ws.send(buildSeqSyncFrameText(roomId, token, sendID));
      ws.send(buildStatusHeartbeatFrameText(roomId, token, sendID, lastStatusHash));
    },
    /** 5s 级 IM 保活 ping (101)，触发服务端回 101 以验证连接真存活 */
    ping(ws) {
      ws.send(buildPingFrameText(token, sendID));
    },
    /**
     * 解析服务端下推帧：
     * - 4304：提取麦位快照 hash 供下次 4303 回传
     * - 2002：OnKickedOffline 会话被顶/失效
     */
    inspectIncoming(raw) {
      try {
        const txt = typeof raw === 'string'
          ? raw
          : (Buffer.isBuffer(raw) ? raw.toString('utf8') : Buffer.from(raw).toString('utf8'));
        if (!txt || txt[0] !== '{') return null;
        const frame = JSON.parse(txt);
        if (!frame || typeof frame !== 'object') return null;
        if (frame.reqIdentifier === 2002) {
          return { type: 'kicked', errCode: frame.errCode != null ? String(frame.errCode) : '' };
        }
        if (frame.reqIdentifier === 4304 && frame.data) {
          const hash = extractProtoStringField(frame.data, 3);
          if (hash) lastStatusHash = hash;
          return { type: 'status_push', hash };
        }
        if (frame.reqIdentifier === 101) {
          return { type: 'pong' };
        }
      } catch (e) { /* 二进制或非 JSON 帧忽略 */ }
      return null;
    },
  };
}

function isLiveTokenUrl(url) {
  const text = String(url || '');
  if (!/square-live|square\/live|square-im/i.test(text)) return false;
  return /room-detail-with-token|live[-_]?token|moonToken/i.test(text);
}

/**
 * 提取直播间票据身份：
 * 同时兼容老版 live-token ({ data: { visitorUid, moonToken } })
 * 与现版 room-detail-with-token ({ data: { roomDetail, liveToken: { visitorUid, moonToken } } })。
 */
function takeLiveIdentity(payload) {
  if (!payload || typeof payload !== 'object') return null;
  if (payload.code != null && String(payload.code) !== '000000') return null;
  const root = payload.data && typeof payload.data === 'object' ? payload.data : payload;
  const tokenNode = root.liveToken && typeof root.liveToken === 'object' ? root.liveToken : root;
  const roomDetail = root.roomDetail && typeof root.roomDetail === 'object' ? root.roomDetail : null;

  const visitorUid = tokenNode.visitorUid != null ? String(tokenNode.visitorUid).trim() : '';
  const squareUid = tokenNode.squareUid != null ? String(tokenNode.squareUid).trim() : '';
  const moonToken = tokenNode.moonToken != null ? String(tokenNode.moonToken).trim() : '';
  const sendID = visitorUid || squareUid;
  if (!sendID || !moonToken) return null;

  let roomEnded = false;
  if (roomDetail) {
    if (Number(roomDetail.status) === 5) roomEnded = true;
    if (roomDetail.liveStatus != null && Number(roomDetail.liveStatus) === 2) roomEnded = true;
  }

  return {
    visitorUid: visitorUid || squareUid,
    squareUid,
    moonToken,
    autoTranslateLang: tokenNode.autoTranslateLang != null ? String(tokenNode.autoTranslateLang) : '',
    roomEnded,
  };
}

function classifyRoomLive(json) {
  if (!json || typeof json !== 'object') return 'unknown';
  if (json.code != null && String(json.code) !== '000000') return 'unknown';
  const data = json.data;
  if (!data || typeof data !== 'object') return 'unknown';
  const detail = data.roomDetail && typeof data.roomDetail === 'object' ? data.roomDetail : data;
  if (Number(detail.status) === 5) return 'ended';
  const status = Number(detail.liveStatus);
  if (status === 2) return 'ended';
  if (status === 1) return 'live';
  return 'unknown';
}

function postJsonBapi(pathname, bodyObj, headers, proxy, timeoutMs = 12000) {
  return new Promise((resolve, reject) => {
    const payload = JSON.stringify(bodyObj);
    const reqHeaders = Object.assign({
      'content-type': 'application/json',
      'content-length': Buffer.byteLength(payload),
    }, headers);
    let settled = false;
    const finish = (err, val) => {
      if (settled) return;
      settled = true;
      if (err) reject(err);
      else resolve(val);
    };
    let req;
    try {
      req = https.request({
        hostname: 'www.binance.com',
        path: pathname,
        method: 'POST',
        headers: reqHeaders,
        agent: proxy ? proxyAgentFor(proxy) : undefined,
        timeout: timeoutMs,
      }, (res) => {
        const chunks = [];
        let size = 0;
        res.on('data', (chunk) => {
          size += chunk.length;
          if (size <= 512000) chunks.push(chunk);
        });
        res.on('error', (err) => finish(err));
        res.on('end', () => {
          const text = decodeHttpBodyBuffer(
            Buffer.concat(chunks),
            res.headers && res.headers['content-encoding'],
          );
          let json = null;
          try { json = JSON.parse(text); } catch (e) {}
          finish(null, { status: res.statusCode || 0, json, text });
        });
      });
    } catch (e) {
      finish(e);
      return;
    }
    req.on('error', (err) => finish(err));
    req.on('timeout', () => {
      req.destroy(new Error('HTTP 请求超时'));
    });
    req.write(payload);
    req.end();
  });
}

function extractCookieValue(cookieHeader, name) {
  const raw = String(cookieHeader || '');
  if (!raw || !name) return '';
  const parts = raw.split(';');
  const prefix = name + '=';
  for (const p of parts) {
    const s = p.trim();
    if (s.startsWith(prefix)) return s.slice(prefix.length).trim();
  }
  return '';
}

/**
 * 确保单个游客席位在 room-detail 预读、ENTER_LIVE_V2 与 join_group 全链路共用同一 bnc-uuid。
 */
function ensureResidentBncUuid(resident) {
  if (!resident || typeof resident !== 'object') return crypto.randomUUID();
  if (resident.bncUuid) return String(resident.bncUuid);
  let uuid = '';
  if (resident.apiHeaders && typeof resident.apiHeaders === 'object') {
    for (const [k, v] of Object.entries(resident.apiHeaders)) {
      if (String(k).toLowerCase() === 'bnc-uuid' && v) {
        uuid = String(v).trim();
        break;
      }
    }
  }
  if (!uuid && resident.cookieHeader) {
    uuid = extractCookieValue(resident.cookieHeader, 'bnc-uuid');
  }
  if (!uuid) uuid = crypto.randomUUID();
  resident.bncUuid = uuid;
  return uuid;
}

function getJsonBapi(pathname, headers, proxy, timeoutMs = 8000) {
  return new Promise((resolve, reject) => {
    let settled = false;
    const finish = (err, val) => {
      if (settled) return;
      settled = true;
      if (err) reject(err);
      else resolve(val);
    };
    let req;
    try {
      req = https.request({
        hostname: 'www.binance.com',
        path: pathname,
        method: 'GET',
        headers,
        agent: proxy ? proxyAgentFor(proxy) : undefined,
        timeout: timeoutMs,
      }, (res) => {
        const chunks = [];
        let size = 0;
        res.on('data', (chunk) => {
          size += chunk.length;
          if (size <= 512000) chunks.push(chunk);
        });
        res.on('error', (err) => finish(err));
        res.on('end', () => {
          const text = decodeHttpBodyBuffer(
            Buffer.concat(chunks),
            res.headers && res.headers['content-encoding'],
          );
          let json = null;
          try { json = JSON.parse(text); } catch (e) {}
          finish(null, { status: res.statusCode || 0, json, text });
        });
      });
    } catch (e) {
      finish(e);
      return;
    }
    req.on('error', (err) => finish(err));
    req.on('timeout', () => {
      req.destroy(new Error('HTTP 请求超时'));
    });
    req.end();
  });
}

function buildLiveHttpHeaders(resident) {
  const roomId = String(resident.roomId || '');
  const rawUa = resident.userAgent ? String(resident.userAgent) : '';
  const ua = (rawUa && /^\d+\.\d+\.\d+\.\d+$/.test(rawUa))
    ? `Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/${rawUa} Safari/537.36`
    : (rawUa || defaultProbeUa());
  const bncUuid = ensureResidentBncUuid(resident);
  const headers = {
    accept: '*/*',
    'accept-encoding': 'gzip, deflate, br',
    'accept-language': 'zh-CN,zh;q=0.9,en;q=0.8',
    clienttype: 'web',
    lang: 'zh-CN',
    'user-agent': ua,
    origin: 'https://www.binance.com',
    referer: `https://www.binance.com/zh-CN/square/audio?id=${roomId}`,
    'bnc-time-zone': 'Asia/Shanghai',
    'x-trace-id': crypto.randomUUID(),
    'x-ui-request-trace': crypto.randomUUID(),
  };
  if (resident.apiHeaders && typeof resident.apiHeaders === 'object') {
    for (const [k, v] of Object.entries(resident.apiHeaders)) {
      if (v) headers[String(k).toLowerCase()] = String(v);
    }
  }
  headers['bnc-uuid'] = bncUuid;
  if (resident.cookieHeader) {
    const rawCookie = String(resident.cookieHeader);
    headers.cookie = /(?:^|;\s*)bnc-uuid=/.test(rawCookie)
      ? rawCookie
      : (rawCookie + '; bnc-uuid=' + bncUuid);
  } else {
    headers.cookie = 'bnc-uuid=' + bncUuid;
  }
  return headers;
}

/**
 * 单独查询 GET /room-detail（仅保留兼容导出/独立状态核验使用；
 * 严禁在 4 步进房握手前串行调用，以免拖慢 8 并发握手槽 35%~50% 并制造额外请求噪音）。
 */
async function preFetchRoomDetailHttp(resident) {
  const roomId = String((resident && resident.roomId) || '');
  if (!roomId) return { ok: false, liveState: 'unknown' };
  try {
    const headers = buildLiveHttpHeaders(resident);
    const res = await getJsonBapi(
      `/bapi/square/v2/friendly/square-live/space/room-detail?contentId=${encodeURIComponent(roomId)}`,
      headers,
      resident.proxy || null,
      8000,
    );
    const code = res.json && res.json.code != null ? String(res.json.code) : '';
    const liveState = classifyRoomLive(res.json);
    const rateLimited = res.status === 429 || code === '015002' || code === '000002';
    return {
      ok: code === '000000',
      status: res.status,
      code,
      liveState,
      rateLimited,
    };
  } catch (e) {
    return { ok: false, liveState: 'unknown', error: String((e && e.message) || e) };
  }
}

/**
 * 进房上报 ENTER_LIVE_V2（对齐官方前端 user-action 与母项目冲榜曝光链）。
 */
function reportEnterLiveV2Http(resident) {
  const cid = contentIdForApi(resident.roomId) ?? String(resident.roomId);
  const headers = buildLiveHttpHeaders(resident);
  return postJsonBapi(
    '/bapi/square/v1/friendly/square-live/user-action',
    { contentId: cid, actionType: 'ENTER_LIVE_V2' },
    headers,
    resident.proxy || null,
    8000,
  ).then((res) => ({
    ok: Boolean(res && res.json && String(res.json.code) === '000000'),
    status: res ? res.status : 0,
  })).catch(() => null);
}

/**
 * 在常驻 square-im WebSocket OPEN 之后调用 HTTP join_group，
 * 让币安服务端将该在线 WS 连接正式登记进直播间在线观众列表。
 * 遇到瞬时网络抖动或 5xx 时自动补试 1 次，杜绝静默假在线。
 * @returns {Promise<{ ok: boolean, code: string, status: number, rateLimited: boolean, message: string }>}
 */
async function postJoinGroupAfterWsOpen(resident) {
  const roomId = String(resident.roomId || '');
  const sendID = String(resident.sendID || '');
  const token = String(resident.token || '');
  if (!roomId || !sendID || !token) {
    return { ok: false, code: '', status: 0, rateLimited: false, message: '缺少进房票据' };
  }
  for (let attempt = 1; attempt <= 2; attempt++) {
    try {
      const headers = Object.assign(buildLiveHttpHeaders(resident), {
        token,
        'X-Biz-Payload': token,
      });
      const op = makeResidentOp(sendID);
      const res = await postJsonBapi(
        '/bapi/square/v1/public/square-im/group/join_group',
        {
          groupID: roomId,
          reqMsg: '',
          joinSource: 3,
          isLive: true,
          operationID: op,
        },
        headers,
        resident.proxy || null,
        12000,
      );
      const code = res.json && res.json.code != null ? String(res.json.code) : '';
      const msg = (res.json && (res.json.message || res.json.msg)) ? String(res.json.message || res.json.msg) : '';
      const rateLimited = res.status === 429 || code === '015002' || code === '000002' || /too many|rate.?limit|限流|请求过多/i.test(msg);
      if (code === '000000' || rateLimited || (res.status >= 400 && res.status < 500) || attempt === 2) {
        return {
          ok: code === '000000',
          code,
          status: res.status,
          rateLimited,
          message: msg || (res.status !== 200 ? `HTTP ${res.status}` : (code ? `code=${code}` : '非 JSON 响应')),
        };
      }
    } catch (e) {
      if (attempt === 2) throw e;
    }
    await new Promise((r) => setTimeout(r, 450));
  }
  return { ok: false, code: '', status: 0, rateLimited: false, message: '入组未知失败' };
}

module.exports = {
  encodeVarint,
  encodeStringField,
  encodeVarintField,
  extractProtoStringField,
  makeResidentOp,
  residentMessage,
  buildResidentSender,
  isLiveTokenUrl,
  takeLiveIdentity,
  classifyRoomLive,
  ensureResidentBncUuid,
  buildLiveHttpHeaders,
  preFetchRoomDetailHttp,
  reportEnterLiveV2Http,
  postJoinGroupAfterWsOpen,
};
