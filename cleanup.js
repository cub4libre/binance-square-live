// 只清理运行中留下的临时文件与可再生浏览器缓存。
// 源码、node_modules、帖子浏览器配置、已有验证 Cookie 的直播间目录都不删除（仅清理其内部缓存目录）。
// 看板正在挂机或正在访问帖子时拒绝执行。
//
//   npm run clean

const http = require('http');
const fs = require('fs');
const path = require('path');
const { execFileSync } = require('child_process');
const { pruneChromeCaches } = require('./square_common');

const ROOT = __dirname;
const RUNTIME_DIR = path.join(ROOT, 'tmp');
const PORT_FILE = path.join(RUNTIME_DIR, '.dashboard-port');
const KEEP_PROFILES = new Set([
  '.chrome-profile',
  '.chrome-profile-post',
]);
// 开播监控配置、共享 WAF 种子、可选代理池与活动看板端口文件保留，不随 npm run clean 删掉。
const KEEP_RUNTIME = new Set(['live-watch.json', 'waf-seeds.json', 'proxies.txt', '.dashboard-port']);

function insideRoot(file) {
  const resolved = path.resolve(file);
  return resolved === ROOT || resolved.startsWith(ROOT + path.sep);
}

function isRuntimeFile(name) {
  if (name === '.post-visit-status.json' || name === '.post-visit-stop') return true;
  if (name === '.post-visit-counts.json.tmp' || name === '.post-visit-counts.selftest.json') return true;
  if (/^\.post-visit-counts\..*\.tmp$/i.test(name)) return true;
  if (/^\.dashboard-status-.+\.json(?:\..+)?$/i.test(name)) return true;
  if (/^\.dashboard-stop-/.test(name)) return true;
  if (/^\.dashboard-threads-/.test(name)) return true;
  if (/^live_token_response.*\.json$/.test(name)) return true;
  if (/\.\d+\.[a-z0-9]+\.tmp$/i.test(name)) return true;
  return false;
}

function isDisposableProfile(name) {
  if (name === '.chrome-profile-post-pool') return true;
  if (/^\.chrome-profile-mint($|-)/.test(name)) return true;
  if (/^\.chrome-profile-\d+$/.test(name)) return true;
  return /^\.chrome-profile-task-\d{6,}-\d+$/.test(name);
}

function isScratch(name) {
  return /^_.*\.(log|js|py|json|txt)$/i.test(name);
}

function candidateBoardPorts() {
  const ports = new Set([8787]);
  try {
    if (fs.existsSync(PORT_FILE)) {
      const p = parseInt(fs.readFileSync(PORT_FILE, 'utf8').trim(), 10);
      if (Number.isInteger(p) && p >= 1 && p <= 65535) ports.add(p);
    }
  } catch (e) {}
  return [...ports];
}

function probePortBusy(port) {
  return new Promise((resolve) => {
    const req = http.get(`http://127.0.0.1:${port}/api/status`, { timeout: 1500 }, (res) => {
      const chunks = [];
      res.on('data', (chunk) => chunks.push(chunk));
      res.on('end', () => {
        try {
          const state = JSON.parse(Buffer.concat(chunks).toString('utf8'));
          const post = state.postVisit || {};
          resolve({
            alive: true,
            busy: !!(state.running || state.stopping || post.running || post.stopping),
          });
        } catch (e) {
          resolve({ alive: false, busy: false });
        }
      });
    });
    req.on('error', () => resolve({ alive: false, busy: false }));
    req.on('timeout', () => {
      req.destroy();
      resolve({ alive: false, busy: false });
    });
  });
}

async function boardBusy() {
  const ports = candidateBoardPorts();
  let anyAlive = false;
  for (const p of ports) {
    const r = await probePortBusy(p);
    if (r.alive) anyAlive = true;
    if (r.busy) return true;
  }
  // 若看板进程已退出但残留了旧 .dashboard-port 文件，顺手清掉
  if (!anyAlive && fs.existsSync(PORT_FILE)) {
    try { fs.rmSync(PORT_FILE, { force: true }); } catch (e) {}
  }
  return false;
}

function workerRunning() {
  if (process.platform !== 'win32') return false;
  let text = '';
  try {
    text = execFileSync('powershell.exe', [
      '-NoProfile',
      '-Command',
      "Get-CimInstance Win32_Process -Filter \"Name='node.exe'\" | ForEach-Object { $_.CommandLine }",
    ], { encoding: 'utf8', windowsHide: true });
  } catch (e) {
    throw new Error('确认没有挂机进程失败，已停止清理');
  }
  return /binance_square_auto_hang\.js|binance_square_post_visit\.js/.test(text);
}

function removePath(file) {
  const resolved = path.resolve(ROOT, file);
  if (!insideRoot(resolved) || resolved === ROOT) return false;
  fs.rmSync(resolved, { recursive: true, force: true });
  return true;
}

function emptyRuntimeDir(removed, kept) {
  if (!fs.existsSync(RUNTIME_DIR)) return;
  let names = [];
  try { names = fs.readdirSync(RUNTIME_DIR); } catch (e) { return; }
  for (const name of names) {
    const resolved = path.resolve(RUNTIME_DIR, name);
    if (resolved !== RUNTIME_DIR && !resolved.startsWith(RUNTIME_DIR + path.sep)) continue;
    if (KEEP_RUNTIME.has(name)) {
      kept.push('tmp/' + name);
      continue;
    }
    try {
      fs.rmSync(resolved, { recursive: true, force: true });
      removed.push('tmp/' + name);
    } catch (e) { /* 文件还被占用时留到下次 */ }
  }
}

async function main() {
  if (await boardBusy() || workerRunning()) {
    console.error('看板正在挂机或正在访问帖子，先停止后再清理');
    process.exit(1);
  }
  const removed = [];
  const keptProfiles = [];
  const slimmedProfiles = [];
  const keptRuntime = [];
  emptyRuntimeDir(removed, keptRuntime);
  for (const name of fs.readdirSync(ROOT)) {
    const full = path.join(ROOT, name);
    let stat;
    try { stat = fs.statSync(full); } catch (e) { continue; }
    if (name === '__pycache__' && stat.isDirectory()) {
      if (removePath(name)) removed.push(name);
      continue;
    }
    if (!stat.isDirectory() && (isRuntimeFile(name) || isScratch(name))) {
      if (removePath(name)) removed.push(name);
      continue;
    }
    if (!stat.isDirectory() || !name.startsWith('.chrome-profile')) continue;
    if (isDisposableProfile(name)) {
      if (removePath(name)) removed.push(name);
      continue;
    }
    const hasProfile = fs.existsSync(path.join(full, 'Local State')) || fs.existsSync(path.join(full, 'Default'));
    if (KEEP_PROFILES.has(name) || hasProfile) {
      const cleaned = pruneChromeCaches(full);
      keptProfiles.push(name);
      if (cleaned > 0) slimmedProfiles.push(`${name}（已清 ${cleaned} 项缓存）`);
      continue;
    }
    if (/^\.chrome-profile-task-\d{6,}$/.test(name) && removePath(name)) {
      removed.push(name + '（空目录）');
    }
  }
  if (!removed.length && !slimmedProfiles.length) {
    console.log('没有要清理的运行残留');
  } else {
    if (removed.length) {
      console.log('已删除：');
      for (const name of removed) console.log('- ' + name);
    }
    if (slimmedProfiles.length) {
      console.log('已瘦身浏览器缓存（保留验证 Cookie）：');
      for (const item of slimmedProfiles) console.log('- ' + item);
    }
  }
  if (keptRuntime.length) {
    console.log('保留的运行配置：');
    for (const name of keptRuntime) console.log('- ' + name);
  }
  if (keptProfiles.length) {
    console.log('保留的浏览器配置：');
    for (const name of keptProfiles) console.log('- ' + name);
  }
}

main().catch((e) => {
  console.error('清理失败：' + (e && e.message ? e.message : e));
  process.exit(1);
});
