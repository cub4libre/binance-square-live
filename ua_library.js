// Windows 桌面版现代 Chrome UA 库（对齐母项目 registerUa v3 Reduced-UA 规范）。
// 真实现代 Chrome 的 User-Agent 字符串后三段固定为 `.0.0.0`（如 `Chrome/156.0.0.0`），
// 完整四段构建号仅在 Client Hints（`Sec-CH-UA-Full-Version-List`）与 `device-info` 中展开。
// 只收 Windows 桌面 Chrome，不收 Edge、Opera、Firefox 与移动端。

const crypto = require('crypto');

const GREASE = ['Not)A;Brand', 'Not A(Brand', 'Not;A=Brand', 'Not/A)Brand', 'Not_A Brand'];
const PLATFORM_VERSIONS = ['10.0.0', '15.0.0', '19.0.0'];
const PATCHES = [
  18, 29, 37, 45, 52, 61, 68, 74, 82, 88,
  94, 102, 108, 114, 120, 127, 134, 141, 149, 156,
  165, 172, 181, 190, 204,
];
const VIEWPORTS = [
  [1920, 1080],
  [1536, 864],
  [1440, 900],
  [1366, 768],
  [1600, 900],
  [2560, 1440],
  [1680, 1050],
  [1280, 720],
];

// 现代 Chrome 主版本与真实构建分支（淘汰 120~135 过旧内核，对齐现代 TLS 指纹）
const BRANCHES = [
  [136, 7103],
  [137, 7151],
  [138, 7204],
  [139, 7258],
  [140, 7339],
  [141, 7390],
  [142, 7444],
  [143, 7499],
  [144, 7559],
  [145, 7612],
  [146, 7665],
  [147, 7718],
  [148, 7770],
  [149, 7823],
  [150, 7875],
  [151, 7928],
  [152, 7765],
  [153, 7821],
  [154, 7876],
  [155, 7932],
  [156, 7988],
  [157, 8041],
  [158, 8096],
  [159, 8154],
];

function parseVersion(text) {
  const parts = String(text || '').split('.').map((n) => parseInt(n, 10));
  if (parts.length < 3 || parts.slice(0, 3).some((n) => !Number.isInteger(n) || n < 0)) return null;
  return [parts[0], parts[1] || 0, parts[2]];
}

function branchesFor(installedText) {
  const branches = BRANCHES.map((item) => [item[0], item[1]]);
  const installed = parseVersion(installedText);
  if (!installed) return branches;
  const major = installed[0];
  const build = installed[2];
  const maxKnown = branches[branches.length - 1][0];
  const maxBuild = branches[branches.length - 1][1];
  if (major > maxKnown && build > maxBuild) {
    const step = Math.max(45, Math.round((build - maxBuild) / (major - maxKnown)));
    for (let n = maxKnown + 1; n < major; n++) {
      branches.push([n, maxBuild + (n - maxKnown) * step]);
    }
  }
  if (major >= 136 && !branches.some((item) => item[0] === major)) {
    branches.push([major, build]);
  }
  return branches;
}

function makeAgent(major, build, patch, index) {
  const full = major + '.0.' + build + '.' + patch;
  const majorText = String(major);
  const grease = GREASE[index % GREASE.length];
  const brands = [
    { brand: 'Chromium', version: majorText },
    { brand: 'Google Chrome', version: majorText },
    { brand: grease, version: '24' },
  ];
  const fullVersionList = brands.map((item) => (
    item.brand === grease
      ? { brand: grease, version: '24.0.0.0' }
      : { brand: item.brand, version: full }
  ));
  const viewport = VIEWPORTS[index % VIEWPORTS.length];
  const reducedUa =
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/' +
    majorText + '.0.0.0 Safari/537.36';
  const secChUa = brands.map((b) => `"${b.brand}";v="${b.version}"`).join(', ');
  const secChUaFull = fullVersionList.map((b) => `"${b.brand}";v="${b.version}"`).join(', ');
  return {
    full,
    major: majorText,
    label: 'Chrome ' + majorText + ' (' + full + ')',
    platform: 'Win32',
    viewportWidth: viewport[0],
    viewportHeight: viewport[1],
    userAgent: reducedUa,
    secChUa,
    secChUaFull,
    userAgentMetadata: {
      brands,
      fullVersionList,
      platform: 'Windows',
      platformVersion: PLATFORM_VERSIONS[index % PLATFORM_VERSIONS.length],
      architecture: 'x86',
      model: '',
      mobile: false,
      bitness: '64',
      wow64: false,
    },
  };
}

/** 生成对齐母项目 buildDeviceInfo 的 Base64 设备指纹头 */
function buildDeviceInfoHeader(agent) {
  const ua = (agent && agent.userAgent)
    || 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0.0.0 Safari/537.36';
  const full = (agent && agent.full) || '156.0.7988.120';
  const vw = (agent && agent.viewportWidth) || 1920;
  const vh = (agent && agent.viewportHeight) || 1080;
  const payload = {
    screen_resolution: `${vh},${vw}`,
    available_screen_resolution: `${vh},${vw}`,
    system_version: 'Windows 10',
    brand_model: 'unknown',
    system_lang: 'zh-CN',
    timezone: 'GMT+08:00',
    timezoneOffset: -480,
    user_agent: ua,
    list_plugin: 'PDF Viewer,Chrome PDF Viewer,Chromium PDF Viewer,Microsoft Edge PDF Viewer,WebKit built-in PDF',
    canvas_code: String(100000 + Math.floor(Math.random() * 899999)),
    webgl_vendor: 'Google Inc. (Intel)',
    webgl_renderer: 'ANGLE (Intel, Intel(R) UHD Graphics Direct3D11 vs_5_0 ps_5_0)',
    audio: '1234567890',
    platform: 'Win32',
    web_timezone: 'Asia/Shanghai',
    device_name: `Chrome V${full} (Windows)`,
    fingerprint: crypto.randomBytes(16).toString('hex'),
  };
  return Buffer.from(JSON.stringify(payload), 'utf8').toString('base64');
}

const catalogs = new Map();

function catalog(installedText) {
  const key = String(installedText || '');
  const saved = catalogs.get(key);
  if (saved) return saved;
  const seen = new Set();
  const list = [];
  let index = 0;
  for (const [major, build] of branchesFor(key)) {
    for (const patch of PATCHES) {
      const agent = makeAgent(major, build, patch, index);
      index += 1;
      if (seen.has(agent.full)) continue;
      seen.add(agent.full);
      list.push(agent);
    }
  }
  catalogs.set(key, list);
  return list;
}

function librarySize(installedText) {
  return catalog(installedText).length;
}

function pickUserAgent(installedText) {
  const list = catalog(installedText);
  return list[Math.floor(Math.random() * list.length)];
}

function takeUserAgents(count, installedText) {
  if (count <= 1) return [null];
  const list = catalog(installedText);
  const bag = list.slice();
  for (let i = bag.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    const tmp = bag[i];
    bag[i] = bag[j];
    bag[j] = tmp;
  }
  const out = [null];
  for (let n = 1; n < count; n++) {
    if (bag.length === 0) {
      bag.push(...list);
    }
    out.push(bag.pop());
  }
  return out;
}

module.exports = {
  librarySize,
  pickUserAgent,
  takeUserAgents,
  buildDeviceInfoHeader,
};
