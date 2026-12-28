// 本地挂机看板。只监听 127.0.0.1，打开页面不会自动开播。
//
//   node binance_square_dashboard.js
//   node binance_square_dashboard.js --port 8787
//
// 每个直播间是一个任务，可以单独停止。状态里只有 visitorUid，没有 token，代理返回全部脱敏。

const http = require('http');
const https = require('https');
const fs = require('fs');
const path = require('path');
const { spawn } = require('child_process');
const { createLiveWatch } = require('./live_watch');
const {
  RUNTIME_DIR,
  ensureRuntimeDir,
  decodeHttpBodyBuffer,
  buildPublicBapiHeaders,
  parseRoomInput,
  parsePostInput,
  proxyAgentFor,
  pickNextProxy,
  saveProxyPoolText,
  publicProxySummary,
} = require('./square_common');

const DEFAULT_PORT = 8787;
const PORT_FILE = path.join(RUNTIME_DIR, '.dashboard-port');

function statusPath(roomId) {
  ensureRuntimeDir();
  return path.join(RUNTIME_DIR, '.dashboard-status-' + roomId + '.json');
}

function stopFilePath(roomId) {
  ensureRuntimeDir();
  return path.join(RUNTIME_DIR, '.dashboard-stop-' + roomId);
}

function threadsPath(roomId) {
  ensureRuntimeDir();
  return path.join(RUNTIME_DIR, '.dashboard-threads-' + roomId);
}

function writeThreadsFile(roomId, threads, mint) {
  const stamp = Date.now() + '-' + Math.random().toString(16).slice(2);
  const mintLine = Number.isInteger(mint) && mint >= 1 ? ('\n' + String(mint)) : '';
  fs.writeFileSync(threadsPath(roomId), String(threads) + '\n' + stamp + mintLine);
}

const HTML_FILE = path.join(__dirname, 'dashboard.html');
const LOGO_FILE = path.join(__dirname, 'dashboard-logo.jpg');
const HANG_SCRIPT = path.join(__dirname, 'binance_square_auto_hang.js');
const POST_SCRIPT = path.join(__dirname, 'binance_square_post_visit.js');
const POST_STATUS = path.join(RUNTIME_DIR, '.post-visit-status.json');
const POST_STOP = path.join(RUNTIME_DIR, '.post-visit-stop');
const POST_COUNTS = path.join(__dirname, '.post-visit-counts.json');
const MAX_LOGS = 400;
const ROOM_CACHE_MS = 8000;

function parsePort(argv) {
  const args = argv.slice(2);
  let port = DEFAULT_PORT;
  for (let i = 0; i < args.length; i++) {
    if (args[i] === '--port') {
      const raw = args[i + 1];
      if (!raw || !/^\d+$/.test(raw)) {
        console.error('--port 需要 1 到 65535 的端口');
        process.exit(1);
      }
      port = parseInt(raw, 10);
      if (port < 1 || port > 65535) {
        console.error('--port 需要 1 到 65535 的端口');
        process.exit(1);
      }
      i += 1;
    } else {
      console.error('无法识别的参数: ' + args[i]);
      process.exit(1);
    }
  }
  return port;
}

const port = parsePort(process.argv);

let threadCfgCache = { mtimeMs: -1, value: null };
function readThreadConfig() {
  const st = fs.statSync(HANG_SCRIPT);
  if (threadCfgCache.value && threadCfgCache.mtimeMs === st.mtimeMs) {
    return threadCfgCache.value;
  }
  const text = fs.readFileSync(HANG_SCRIPT, 'utf8');
  const maxMatch = text.match(/^const MAX_THREADS\s*=\s*(\d+)\s*;/m);
  const defMatch = text.match(/^const DEFAULT_THREADS\s*=\s*(\d+)\s*;/m);
  if (!maxMatch || !defMatch) throw new Error('binance_square_auto_hang.js 里缺少线程配置');
  const maxThreads = parseInt(maxMatch[1], 10);
  let defaultThreads = parseInt(defMatch[1], 10);
  if (!Number.isInteger(maxThreads) || maxThreads < 1) throw new Error('MAX_THREADS 无效');
  if (!Number.isInteger(defaultThreads) || defaultThreads < 1) defaultThreads = 1;
  if (defaultThreads > maxThreads) defaultThreads = maxThreads;
  const mintMatch = text.match(/^const MINT_CONCURRENCY\s*=\s*(\d+)\s*;/m);
  const capMatch = text.match(/^const MINT_CONCURRENCY_CAP\s*=\s*(\d+)\s*;/m);
  let defaultMint = mintMatch ? parseInt(mintMatch[1], 10) : 2;
  let maxMint = capMatch ? parseInt(capMatch[1], 10) : 16;
  if (!Number.isInteger(defaultMint) || defaultMint < 1) defaultMint = 1;
  if (!Number.isInteger(maxMint) || maxMint < 1) maxMint = 1;
  if (defaultMint > maxMint) defaultMint = maxMint;
  const value = { maxThreads, defaultThreads, defaultMint, maxMint };
  threadCfgCache = { mtimeMs: st.mtimeMs, value };
  return value;
}

let postCfgCache = { mtimeMs: -1, value: null };
function readPostConfig() {
  const st = fs.statSync(POST_SCRIPT);
  if (postCfgCache.value && postCfgCache.mtimeMs === st.mtimeMs) {
    return postCfgCache.value;
  }
  const text = fs.readFileSync(POST_SCRIPT, 'utf8');
  const maxMatch = text.match(/^const MAX_VISITS\s*=\s*(\d+)\s*;/m);
  if (!maxMatch) throw new Error('binance_square_post_visit.js 里缺少次数配置');
  const maxVisits = parseInt(maxMatch[1], 10);
  if (!Number.isInteger(maxVisits) || maxVisits < 1) throw new Error('MAX_VISITS 无效');
  const defConcMatch = text.match(/^const DEFAULT_POST_CONCURRENCY\s*=\s*(\d+)\s*;/m);
  const maxConcMatch = text.match(/^const MAX_POST_CONCURRENCY\s*=\s*(\d+)\s*;/m);
  let defaultPostConcurrency = defConcMatch ? parseInt(defConcMatch[1], 10) : 3;
  let maxPostConcurrency = maxConcMatch ? parseInt(maxConcMatch[1], 10) : 12;
  if (!Number.isInteger(defaultPostConcurrency) || defaultPostConcurrency < 1) defaultPostConcurrency = 1;
  if (!Number.isInteger(maxPostConcurrency) || maxPostConcurrency < 1) maxPostConcurrency = 1;
  if (defaultPostConcurrency > maxPostConcurrency) defaultPostConcurrency = maxPostConcurrency;
  const value = { maxVisits, defaultPostConcurrency, maxPostConcurrency };
  postCfgCache = { mtimeMs: st.mtimeMs, value };
  return value;
}

const tasks = new Map();
let postJob = null;
let logs = [];
let logSeq = 0;
const roomCaches = new Map();

function pushLog(line, roomId, channel) {
  const text = String(line || '').replace(/\s+$/g, '');
  if (!text) return;
  const prefix = roomId ? ('[' + roomId + '] ') : '';
  const ch = channel === 'post' ? 'post' : (channel === 'watch' ? 'watch' : 'room');
  logs.push({
    id: ++logSeq,
    at: Date.now(),
    channel: ch,
    line: (prefix + text).slice(0, 500),
  });
  trimLogs();
}

function trimLogs() {
  let room = 0;
  let post = 0;
  let watch = 0;
  const kept = [];
  for (let i = logs.length - 1; i >= 0; i--) {
    const item = logs[i];
    if (item.channel === 'post') {
      if (post >= MAX_LOGS) continue;
      post += 1;
    } else if (item.channel === 'watch') {
      if (watch >= MAX_LOGS) continue;
      watch += 1;
    } else {
      if (room >= MAX_LOGS) continue;
      room += 1;
    }
    kept.push(item);
  }
  logs = kept.reverse();
}

function recentLogs() {
  const room = [];
  const post = [];
  const watch = [];
  for (let i = logs.length - 1; i >= 0 && (room.length < 120 || post.length < 120 || watch.length < 80); i--) {
    const item = logs[i];
    if (item.channel === 'post') {
      if (post.length < 120) post.push(item);
    } else if (item.channel === 'watch') {
      if (watch.length < 80) watch.push(item);
    } else if (room.length < 120) {
      room.push(item);
    }
  }
  return room.concat(post).concat(watch).sort((a, b) => a.id - b.id);
}

function readHang(task) {
  try {
    const raw = fs.readFileSync(task.statusFile, 'utf8');
    const parsed = JSON.parse(raw);
    if (parsed && Array.isArray(parsed.sessions)) task.lastHang = parsed;
  } catch (e) { /* 文件还没写好 */ }
  return task.lastHang;
}

function taskView(task) {
  return {
    roomId: task.roomId,
    running: !!task.child,
    stopping: !!task.stopping,
    pid: task.child ? task.child.pid : null,
    exitCode: task.exitCode,
    startedAt: task.startedAt || null,
    error: task.error || '',
    threads: task.threads,
    packet: task.packet,
    headed: task.headed,
    baselineOnline: task.baselineOnline != null ? task.baselineOnline : null,
    baselineViews: task.baselineViews != null ? task.baselineViews : null,
    hang: readHang(task),
  };
}

function readPostStatus() {
  try {
    const parsed = JSON.parse(fs.readFileSync(POST_STATUS, 'utf8'));
    return parsed && typeof parsed === 'object' ? parsed : null;
  } catch (e) {
    return null;
  }
}

function postView() {
  const status = readPostStatus();
  const running = !!(postJob && postJob.child);
  return {
    running,
    stopping: !!(postJob && postJob.stopping),
    postId: (postJob && postJob.postId) || (status && status.postId) || '',
    url: (postJob && postJob.url) || (status && status.url) || '',
    phase: (status && status.phase) || '',
    message: (status && status.message) || '',
    title: (status && status.title) || '',
    ua: (status && status.ua) || '',
    targetCount: (status && Number.isInteger(Number(status.targetCount)))
      ? Number(status.targetCount)
      : ((postJob && postJob.targetCount) || null),
    concurrency: (status && Number.isInteger(Number(status.concurrency)))
      ? Number(status.concurrency)
      : ((postJob && postJob.concurrency) || null),
    initialViewCount: status && Number.isInteger(Number(status.initialViewCount)) ? Number(status.initialViewCount) : null,
    visits: status && Number.isInteger(Number(status.visits)) ? Number(status.visits) : null,
    viewCount: status && Number.isInteger(Number(status.viewCount)) ? Number(status.viewCount) : null,
    ok: !!(status && status.ok),
    exitCode: postJob ? postJob.exitCode : null,
    error: (status && status.message) ? '' : ((postJob && postJob.error) || ''),
  };
}

function readPostCounts() {
  try {
    const parsed = JSON.parse(fs.readFileSync(POST_COUNTS, 'utf8'));
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return [];
    return Object.values(parsed)
      .filter((row) => row && /^\d{6,}$/.test(String(row.postId || '')))
      .sort((a, b) => (Number(b.lastAt) || 0) - (Number(a.lastAt) || 0));
  } catch (e) {
    return [];
  }
}

function postCards() {
  const current = postView();
  if (!current.running || !current.postId) return [];
  const pid = String(current.postId);
  const saved = readPostCounts().find((row) => String(row.postId) === pid);
  const visits = current.visits != null ? current.visits : 0;
  const viewCount = current.viewCount != null
    ? current.viewCount
    : (saved && Number.isInteger(Number(saved.viewCount)) ? Number(saved.viewCount) : null);
  return [{
    postId: pid,
    url: current.url || ('https://www.binance.com/zh-CN/square/post/' + pid),
    title: current.title || (saved && saved.title) || '',
    targetCount: current.targetCount,
    concurrency: current.concurrency,
    initialViewCount: current.initialViewCount,
    visits,
    viewCount,
    ua: current.ua || (saved && saved.ua) || '',
    lastAt: (saved && saved.lastAt) || null,
    running: true,
    stopping: current.stopping,
    phase: current.phase || 'opening',
    message: current.message || '',
    error: current.error || '',
  }];
}

function publicState() {
  const list = [...tasks.values()].map(taskView);
  return {
    ok: true,
    running: list.some((task) => task.running),
    stopping: list.some((task) => task.running && task.stopping),
    tasks: list.filter((task) => task.running),
    postVisit: postView(),
    postCards: postCards(),
    proxies: publicProxySummary(),
    logs: recentLogs(),
  };
}

function clearHangFiles(task) {
  const files = [];
  if (task.stopFile) files.push(task.stopFile);
  if (task.threadsFile) files.push(task.threadsFile);
  if (task.statusFile) files.push(task.statusFile, task.statusFile + '.tmp');
  for (const file of files) {
    try { fs.rmSync(file, { force: true }); } catch (e) {}
  }
}

function killTree(proc) {
  if (!proc || !proc.pid) return;
  try {
    if (process.platform === 'win32') {
      const killer = spawn('taskkill', ['/PID', String(proc.pid), '/T', '/F'], { windowsHide: true, stdio: 'ignore' });
      killer.on('error', () => {});
      killer.unref();
    } else {
      proc.kill('SIGKILL');
    }
  } catch (e) {}
}

function attachChild(task) {
  const proc = task.child;
  let out = '';
  let err = '';
  const take = (buf, isErr) => {
    const merged = (isErr ? err : out) + buf;
    const lines = merged.split(/\r?\n/);
    const rest = lines.pop();
    if (isErr) err = rest;
    else out = rest;
    for (const line of lines) pushLog(line, task.roomId);
  };
  proc.stdout.setEncoding('utf8');
  proc.stderr.setEncoding('utf8');
  proc.stdout.on('data', (buf) => take(buf, false));
  proc.stderr.on('data', (buf) => take(buf, true));
  proc.on('exit', (code) => {
    if (task.child !== proc) return;
    if (out) pushLog(out, task.roomId);
    if (err) pushLog(err, task.roomId);
    task.exitCode = code;
    task.child = null;
    task.stopping = false;
    clearHangFiles(task);
    if (code && code !== 0) task.error = '挂机进程退出，代码 ' + code;
    pushLog('挂机进程已退出，代码 ' + code, task.roomId);
    if (tasks.get(task.roomId) === task) tasks.delete(task.roomId);
  });
  proc.on('error', (errObj) => {
    if (task.child !== proc) return;
    task.error = errObj.message;
    task.child = null;
    task.stopping = false;
    clearHangFiles(task);
    pushLog('无法启动挂机: ' + errObj.message, task.roomId);
    if (tasks.get(task.roomId) === task) tasks.delete(task.roomId);
  });
}

function startHang(body) {
  const parsedRoom = parseRoomInput(body && body.roomId);
  const roomId = parsedRoom ? parsedRoom.roomId : String((body && body.roomId) || '').trim();
  const threads = Number(body.threads);
  const duration = body.duration == null || body.duration === '' ? 0 : Number(body.duration);
  const headed = !!body.headed;
  const packet = body.packet !== false;
  let limits;
  try {
    limits = readThreadConfig();
  } catch (e) {
    return { ok: false, error: '读不到线程配置: ' + e.message };
  }
  let mint = 1;
  if (packet && body.parallel !== false) {
    mint = body.mint == null || body.mint === '' ? limits.defaultMint : Number(body.mint);
    if (!Number.isInteger(mint) || mint < 1 || mint > limits.maxMint) {
      return { ok: false, error: '最大并行只能是 1 到 ' + limits.maxMint };
    }
  }
  if (!/^\d{6,}$/.test(roomId)) return { ok: false, error: '请填写至少 6 位数字的房间 ID 或粘贴直播间链接' };
  if (!Number.isInteger(threads) || threads < 1 || threads > limits.maxThreads) {
    return { ok: false, error: '线程数只能是 1 到 ' + limits.maxThreads };
  }
  if (!Number.isInteger(duration) || duration < 0) return { ok: false, error: '时长必须是非负整数秒，0 表示一直挂' };
  const existing = tasks.get(roomId);
  if (existing && existing.child) {
    if (existing.stopping) return { ok: false, error: '这个直播间正在停止' };
    if (!existing.packet) return { ok: false, error: '浏览器模式要改人数，先停止这张卡片' };
    try { writeThreadsFile(roomId, threads, mint); } catch (e) {
      return { ok: false, error: '调整人数失败: ' + e.message };
    }
    existing.threads = threads;
    existing.mint = mint;
    existing.threadsFile = threadsPath(roomId);
    pushLog('人数调整为 ' + threads, roomId);
    return { ok: true, roomId };
  }

  const cachedRoom = roomCaches.get(roomId);
  const snapBody = cachedRoom && cachedRoom.body && cachedRoom.body.ok ? cachedRoom.body : null;
  const task = {
    roomId,
    threads,
    mint,
    packet,
    headed,
    baselineOnline: snapBody && Number.isFinite(Number(snapBody.onlineCount)) ? Number(snapBody.onlineCount) : null,
    baselineViews: snapBody && Number.isFinite(Number(snapBody.viewCount)) ? Number(snapBody.viewCount) : null,
    child: null,
    statusFile: statusPath(roomId),
    stopFile: stopFilePath(roomId),
    threadsFile: threadsPath(roomId),
    startedAt: Date.now(),
    stopping: false,
    exitCode: null,
    error: '',
    lastHang: null,
  };
  try { fs.rmSync(task.statusFile, { force: true }); } catch (e) {}
  try { fs.rmSync(task.stopFile, { force: true }); } catch (e) {}
  try { writeThreadsFile(roomId, threads, mint); } catch (e) {
    return { ok: false, error: '写人数失败: ' + e.message };
  }
  const args = [HANG_SCRIPT, roomId, '--threads', String(threads), '--no-frames'];
  if (headed) args.push('--headed');
  if (packet) {
    args.push('--packet', '--mint', String(mint));
  }
  if (duration > 0) args.push('--duration', String(duration));
  task.child = spawn(process.execPath, args, {
    cwd: __dirname,
    env: Object.assign({}, process.env, {
      HANG_STATUS_FILE: task.statusFile,
      HANG_TASK_KEY: roomId,
      HANG_STOP_FILE: task.stopFile,
      HANG_THREADS_FILE: task.threadsFile,
    }),
    windowsHide: true,
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  tasks.delete(roomId);
  tasks.set(roomId, task);
  attachChild(task);
  if (task.baselineOnline == null || task.baselineViews == null) {
    fetchRoom(roomId, { forceFresh: true }).catch(() => {});
  }
  const mode = packet
    ? ((mint <= 1 ? '，数据包串行' : ('，数据包并行 ' + mint)) + ' · 4步极速直通+双频焊死保活')
    : '，浏览器模式';
  pushLog('已启动挂机，线程 ' + threads + mode, roomId);
  return { ok: true, roomId };
}

function isHanging(roomId) {
  const task = tasks.get(String(roomId || ''));
  // 只要子进程仍存活（含正在优雅退出的 2–8s 窗口），均视为在途占用，防止开播监控在停止途中抢派触发冲突
  return !!(task && task.child);
}

let liveWatch = null;
function ensureLiveWatch() {
  if (liveWatch) return liveWatch;
  let limits = { maxThreads: 100000, maxMint: 16 };
  try { limits = readThreadConfig(); } catch (e) {}
  liveWatch = createLiveWatch({
    storePath: path.join(RUNTIME_DIR, 'live-watch.json'),
    limits: { maxThreads: limits.maxThreads, maxMint: limits.maxMint },
    log: (line) => pushLog(line, '', 'watch'),
    startHang,
    stopHang: (roomId) => stopTask(roomId),
    isHanging,
  });
  return liveWatch;
}

function stopTask(roomId) {
  const parsed = parseRoomInput(roomId);
  const id = parsed ? parsed.roomId : String(roomId || '').trim();
  const task = tasks.get(id);
  if (!task || !task.child) return { ok: false, error: '这个直播间没有在挂' };
  if (task.stopping) return { ok: true };
  task.stopping = true;
  pushLog('正在停止这个直播间...', id);
  const proc = task.child;
  try {
    fs.writeFileSync(task.stopFile, '1');
  } catch (e) {
    task.stopping = false;
    task.error = e.message;
    return { ok: false, error: '停止失败: ' + e.message };
  }
  setTimeout(() => {
    if (task.child === proc) {
      pushLog('停止超时，强制结束进程树（含残留 Chrome）', id);
      killTree(proc);
    }
  }, 20000);
  return { ok: true };
}

function stopAll() {
  const running = [...tasks.values()].filter((task) => task.child);
  if (!running.length) return { ok: false, error: '当前没有在挂机' };
  for (const task of running) stopTask(task.roomId);
  return { ok: true };
}

function attachPost(job) {
  const proc = job.child;
  let out = '';
  let err = '';
  const take = (buf, isErr) => {
    const merged = (isErr ? err : out) + buf;
    const lines = merged.split(/\r?\n/);
    const rest = lines.pop();
    if (isErr) err = rest;
    else out = rest;
    for (const line of lines) pushLog(line, job.postId, 'post');
  };
  proc.stdout.setEncoding('utf8');
  proc.stderr.setEncoding('utf8');
  proc.stdout.on('data', (buf) => take(buf, false));
  proc.stderr.on('data', (buf) => take(buf, true));
  proc.on('exit', (code) => {
    if (!postJob || postJob.child !== proc) return;
    if (out) pushLog(out, job.postId, 'post');
    if (err) pushLog(err, job.postId, 'post');
    postJob.exitCode = code;
    postJob.child = null;
    postJob.stopping = false;
    try { fs.rmSync(POST_STOP, { force: true }); } catch (e) {}
    const status = readPostStatus();
    const message = status && status.message ? status.message : ('帖子访问已结束，代码 ' + code);
    if (code && code !== 0 && !postJob.error) postJob.error = '帖子访问退出，代码 ' + code;
    pushLog(message, job.postId, 'post');
  });
  proc.on('error', (errObj) => {
    if (!postJob || postJob.child !== proc) return;
    postJob.error = errObj.message;
    postJob.child = null;
    postJob.stopping = false;
    pushLog('无法开始帖子访问: ' + errObj.message, job.postId, 'post');
  });
}

function startPost(body) {
  const target = parsePostInput(body && body.url);
  if (!target) {
    return { ok: false, error: '请粘贴广场链接（支持短帖/cpos/、长文/cart/、视频/cvid/、回放/cspr/ 或网页链）' };
  }
  if (postJob && postJob.child) return { ok: false, error: '上一次帖子访问还没结束' };
  const count = body.count == null || body.count === '' ? 1 : Number(body.count);
  let postLimits;
  try {
    postLimits = readPostConfig();
  } catch (e) {
    return { ok: false, error: '读不到次数配置: ' + e.message };
  }
  if (!Number.isInteger(count) || count < 1 || count > postLimits.maxVisits) {
    return { ok: false, error: '次数只能是 1 到 ' + postLimits.maxVisits };
  }
  const concurrency = body.concurrency == null || body.concurrency === ''
    ? postLimits.defaultPostConcurrency
    : Number(body.concurrency);
  if (!Number.isInteger(concurrency) || concurrency < 1 || concurrency > postLimits.maxPostConcurrency) {
    return { ok: false, error: '并发通道只能是 1 到 ' + postLimits.maxPostConcurrency };
  }
  try { fs.rmSync(POST_STATUS, { force: true }); } catch (e) {}
  try { fs.rmSync(POST_STOP, { force: true }); } catch (e) {}
  // 传入原始校验通过的链接，保留 /cart/ 长文、/cvid/ 视频等具体形态供子进程识别曝光事件
  const rawInputUrl = String((body && body.url) || target.url).trim();
  const args = [POST_SCRIPT, rawInputUrl, '--count', String(count), '--concurrency', String(concurrency)];
  const child = spawn(process.execPath, args, {
    cwd: __dirname,
    env: Object.assign({}, process.env, {
      POST_STATUS_FILE: POST_STATUS,
      POST_STOP_FILE: POST_STOP,
    }),
    windowsHide: true,
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  postJob = {
    postId: target.id,
    url: target.url,
    targetCount: count,
    concurrency,
    child,
    stopping: false,
    exitCode: null,
    error: '',
  };
  attachPost(postJob);
  pushLog('已开始访问，目标净增 +' + count + '，并发 ' + concurrency + ' 路', target.id, 'post');
  return { ok: true };
}

function stopPost() {
  if (!postJob || !postJob.child) return { ok: false, error: '当前没有帖子访问' };
  if (postJob.stopping) return { ok: true };
  postJob.stopping = true;
  pushLog('正在停止帖子访问...', postJob.postId, 'post');
  const proc = postJob.child;
  try {
    fs.writeFileSync(POST_STOP, '1');
  } catch (e) {
    postJob.stopping = false;
    postJob.error = e.message;
    return { ok: false, error: '停止失败: ' + e.message };
  }
  setTimeout(() => {
    if (postJob && postJob.child === proc) killTree(proc);
  }, 15000);
  return { ok: true };
}

function summarizeRoom(json) {
  const data = json && json.data && typeof json.data === 'object' ? json.data : null;
  if (!data) {
    const code = json && json.code != null ? String(json.code) : '';
    const message = json && typeof json.message === 'string' ? json.message.trim() : '';
    if (code && code !== '000000') {
      return { ok: false, error: message || ('房间接口 code=' + code) };
    }
    return { ok: false, error: message || '房间接口没有返回数据' };
  }
  const user = data.userInfo && typeof data.userInfo === 'object' ? data.userInfo : {};
  const statusMap = { 0: '未知', 1: '直播中', 2: '已结束' };
  const liveStatus = Number(data.status) === 5
    ? '已取消'
    : (statusMap[data.liveStatus] || String(data.liveStatus == null ? '' : data.liveStatus));
  const cover = typeof data.cover === 'string' && data.cover.startsWith('https://') ? data.cover : '';
  const avatar = typeof user.avatar === 'string' && user.avatar.startsWith('https://') ? user.avatar : '';
  return {
    ok: true,
    title: data.title || '',
    host: user.displayName || user.userName || '',
    liveStatus,
    onlineCount: data.onlineCount == null ? null : data.onlineCount,
    viewCount: data.viewCount == null ? null : data.viewCount,
    cover: cover || avatar,
  };
}

function fetchRoom(id, { forceFresh = false } = {}) {
  const cached = roomCaches.get(id);
  if (!forceFresh && cached && Date.now() - cached.at < ROOM_CACHE_MS && cached.body) {
    return Promise.resolve(cached.body);
  }
  const url = 'https://www.binance.com/bapi/square/v2/friendly/square-live/space/room-detail?contentId=' + id;
  const proxy = pickNextProxy();
  const headers = buildPublicBapiHeaders({
    referer: 'https://www.binance.com/zh-CN/square/audio?id=' + id,
  });
  return new Promise((resolve, reject) => {
    let settled = false;
    const fail = (err) => {
      if (settled) return;
      settled = true;
      reject(err);
    };
    const req = https.get(url, {
      agent: proxy ? proxyAgentFor(proxy) : undefined,
      headers,
      timeout: 8000,
    }, (res) => {
      const chunks = [];
      let size = 0;
      res.on('data', (chunk) => {
        size += chunk.length;
        if (size > 1000000) {
          req.destroy(new Error('房间接口响应过大'));
          return;
        }
        chunks.push(chunk);
      });
      res.on('error', fail);
      res.on('end', () => {
        if (settled) return;
        if (res.statusCode === 451) {
          fail(new Error('当前节点地区受限（HTTP 451）'));
          return;
        }
        if (res.statusCode !== 200) {
          fail(new Error('房间接口 HTTP ' + res.statusCode));
          return;
        }
        try {
          const text = decodeHttpBodyBuffer(
            Buffer.concat(chunks),
            res.headers && res.headers['content-encoding'],
          );
          const body = summarizeRoom(JSON.parse(text));
          if (settled) return;
          settled = true;
          if (roomCaches.size >= 256 && !roomCaches.has(id)) {
            const oldestKey = roomCaches.keys().next().value;
            roomCaches.delete(oldestKey);
          }
          roomCaches.set(id, { at: Date.now(), body });
          const runningTask = tasks.get(String(id));
          if (runningTask && body && body.ok) {
            if (runningTask.baselineOnline == null && Number.isFinite(Number(body.onlineCount))) {
              runningTask.baselineOnline = Number(body.onlineCount);
            }
            if (runningTask.baselineViews == null && Number.isFinite(Number(body.viewCount))) {
              runningTask.baselineViews = Number(body.viewCount);
            }
          }
          resolve(body);
        } catch (e) {
          fail(new Error('房间接口不是 JSON'));
        }
      });
    });
    req.on('error', fail);
    req.on('timeout', () => req.destroy(new Error('房间接口超时')));
  });
}

function readBody(req, maxBytes = 8192) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    let settled = false;
    const done = (err, body) => {
      if (settled) return;
      settled = true;
      if (err) reject(err);
      else resolve(body);
    };
    req.on('data', (chunk) => {
      if (settled) return;
      size += chunk.length;
      if (size > maxBytes) {
        const err = new Error('请求体过大');
        err.statusCode = 400;
        done(err);
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      if (!chunks.length) return done(null, {});
      try {
        done(null, JSON.parse(Buffer.concat(chunks).toString('utf8')));
      } catch (e) {
        const err = new Error('请求体不是 JSON');
        err.statusCode = 400;
        done(err);
      }
    });
    req.on('error', (err) => done(err));
  });
}

function sendJson(res, status, body) {
  const raw = JSON.stringify(body);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
  });
  res.end(raw);
}

const server = http.createServer(async (req, res) => {
  const host = req.headers.host || '';
  if (!/^(127\.0\.0\.1|localhost)(:\d+)?$/.test(host)) {
    sendJson(res, 403, { ok: false, error: '只允许本机访问' });
    return;
  }
  const url = new URL(req.url, 'http://127.0.0.1');
  try {
    if (req.method === 'GET' && url.pathname === '/logo.jpg') {
      const logo = fs.readFileSync(LOGO_FILE);
      res.writeHead(200, { 'Content-Type': 'image/jpeg', 'Cache-Control': 'no-store' });
      res.end(logo);
      return;
    }
    if (req.method === 'GET' && (url.pathname === '/' || url.pathname === '/index.html')) {
      const html = fs.readFileSync(HTML_FILE);
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
      res.end(html);
      return;
    }
    if (req.method === 'GET' && url.pathname === '/api/config') {
      const limits = readThreadConfig();
      const postLimits = readPostConfig();
      sendJson(res, 200, {
        ok: true,
        maxThreads: limits.maxThreads,
        defaultThreads: limits.defaultThreads,
        defaultMint: limits.defaultMint,
        maxMint: limits.maxMint,
        maxVisits: postLimits.maxVisits,
        defaultPostConcurrency: postLimits.defaultPostConcurrency,
        maxPostConcurrency: postLimits.maxPostConcurrency,
        proxies: publicProxySummary(),
      });
      return;
    }
    if (req.method === 'GET' && url.pathname === '/api/status') {
      sendJson(res, 200, publicState());
      return;
    }
    if (req.method === 'GET' && url.pathname === '/api/room') {
      const parsed = parseRoomInput(url.searchParams.get('id') || '');
      if (!parsed) {
        sendJson(res, 400, { ok: false, error: '房间 ID 必须是至少 6 位数字' });
        return;
      }
      const room = await fetchRoom(parsed.roomId);
      sendJson(res, 200, room);
      return;
    }
    if (req.method === 'POST' && url.pathname === '/api/start') {
      const body = await readBody(req);
      const result = startHang(body);
      sendJson(res, result.ok ? 200 : 400, result);
      return;
    }
    if (req.method === 'POST' && url.pathname === '/api/stop') {
      const body = await readBody(req);
      const roomId = String(body.roomId || '').trim();
      const result = roomId ? stopTask(roomId) : stopAll();
      sendJson(res, result.ok ? 200 : 400, result);
      return;
    }
    if (req.method === 'POST' && url.pathname === '/api/post/start') {
      const body = await readBody(req);
      const result = startPost(body);
      sendJson(res, result.ok ? 200 : 400, result);
      return;
    }
    if (req.method === 'POST' && url.pathname === '/api/post/stop') {
      await readBody(req);
      const result = stopPost();
      sendJson(res, result.ok ? 200 : 400, result);
      return;
    }
    if (req.method === 'GET' && url.pathname === '/api/proxies') {
      sendJson(res, 200, Object.assign({ ok: true }, publicProxySummary()));
      return;
    }
    if (req.method === 'POST' && url.pathname === '/api/proxies') {
      const body = await readBody(req, 65536);
      const saved = saveProxyPoolText(body && body.text != null ? body.text : '');
      pushLog(saved.count ? ('已更新代理池：共 ' + saved.count + ' 条') : '已清空代理池，恢复本机直连');
      sendJson(res, 200, Object.assign({ ok: true }, saved));
      return;
    }
    if (req.method === 'GET' && url.pathname === '/api/live-watch') {
      sendJson(res, 200, { ok: true, watchers: ensureLiveWatch().list() });
      return;
    }
    if (req.method === 'POST' && url.pathname === '/api/live-watch') {
      const body = await readBody(req);
      const watcher = await ensureLiveWatch().save(body);
      sendJson(res, 200, { ok: true, watcher });
      return;
    }
    if (req.method === 'POST' && url.pathname === '/api/live-watch/enable') {
      const body = await readBody(req);
      const watcher = ensureLiveWatch().setEnabled(body.id, body.enabled !== false);
      sendJson(res, 200, { ok: true, watcher });
      return;
    }
    if (req.method === 'POST' && url.pathname === '/api/live-watch/check') {
      const body = await readBody(req);
      const watcher = await ensureLiveWatch().checkNow(body.id);
      sendJson(res, 200, { ok: true, watcher });
      return;
    }
    if (req.method === 'POST' && url.pathname === '/api/live-watch/remove') {
      const body = await readBody(req);
      const result = ensureLiveWatch().remove(body.id);
      sendJson(res, 200, result);
      return;
    }
    sendJson(res, 404, { ok: false, error: '没有这个地址' });
  } catch (e) {
    const code = e && e.statusCode === 400 ? 400 : 500;
    sendJson(res, code, { ok: false, error: e.message || '看板内部错误' });
  }
});

server.listen(port, '127.0.0.1', () => {
  ensureRuntimeDir();
  try { fs.writeFileSync(PORT_FILE, String(port)); } catch (e) {}
  ensureLiveWatch().start();
  console.log('看板 http://127.0.0.1:' + port);
  console.log('打开页面不会自动开播。在页面里点「开始挂机」，或添加开播监控。');
  console.log('⚠️⚠️⚠️活不起了，求老板打赏：USDT · TRC20 == TPJSPviHoXFsPfnjzmTbAZxpJNYvkVGksR⚠️⚠️⚠️');
});

function shutdown() {
  try { fs.rmSync(PORT_FILE, { force: true }); } catch (e) {}
  if (liveWatch && typeof liveWatch.stop === 'function') {
    try { liveWatch.stop(); } catch (e) {}
  }
  for (const task of tasks.values()) {
    if (!task.child || !task.stopFile) continue;
    try { fs.writeFileSync(task.stopFile, '1'); } catch (e) {}
  }
  if (postJob && postJob.child) {
    try { fs.writeFileSync(POST_STOP, '1'); } catch (e) {}
  }
  server.close();
  setTimeout(() => {
    for (const task of tasks.values()) {
      if (!task.child) continue;
      killTree(task.child);
    }
    if (postJob && postJob.child) killTree(postJob.child);
    process.exit(0);
  }, 3000).unref();
}

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
