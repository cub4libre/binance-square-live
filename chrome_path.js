const fs = require('fs');
const path = require('path');

function isFile(filePath) {
  try {
    return !!filePath && fs.existsSync(filePath) && fs.statSync(filePath).isFile();
  } catch (e) {
    return false;
  }
}

function versionParts(text) {
  const matched = String(text).match(/(\d+)\.(\d+)\.(\d+)\.(\d+)/);
  if (!matched) return [0, 0, 0, 0];
  return matched.slice(1).map((n) => parseInt(n, 10));
}

function compareChromeVersions(a, b) {
  const left = versionParts(a);
  const right = versionParts(b);
  for (let i = 0; i < 4; i++) {
    if (left[i] !== right[i]) return left[i] - right[i];
  }
  return 0;
}

function readChromeVersion(exe) {
  if (!exe) return null;
  const fromPath = String(exe).match(/(\d+\.\d+\.\d+\.\d+)/);
  if (fromPath) return fromPath[1];
  let names = [];
  try {
    names = fs.readdirSync(path.dirname(exe));
  } catch (e) {
    return null;
  }
  const versions = names.filter((name) => /(\d+)\.(\d+)\.(\d+)\.(\d+)/.test(name));
  versions.sort(compareChromeVersions);
  if (!versions.length) return null;
  const matched = versions[versions.length - 1].match(/(\d+\.\d+\.\d+\.\d+)/);
  return matched ? matched[1] : null;
}

function resolveChrome() {
  if (isFile(process.env.CHROME_PATH)) return process.env.CHROME_PATH;
  const home = process.env.USERPROFILE || process.env.HOME || '';
  const roots = [
    path.join(home, '.cache', 'puppeteer', 'chrome'),
    path.join(home, 'AppData', 'Local', 'puppeteer', 'chrome'),
  ];
  const found = [];
  for (const root of roots) {
    if (!fs.existsSync(root)) continue;
    let versions = [];
    try {
      versions = fs.readdirSync(root);
    } catch (e) {
      continue;
    }
    for (const ver of versions) {
      const exe = path.join(root, ver, 'chrome-win64', 'chrome.exe');
      if (isFile(exe)) found.push({ ver, exe });
    }
  }
  found.sort((a, b) => compareChromeVersions(a.ver, b.ver));
  if (found.length) return found[found.length - 1].exe;
  const system = [
    'C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe',
    'C:\\Program Files (x86)\\Google\\Chrome\\Application\\chrome.exe',
  ];
  return system.find((p) => isFile(p));
}

module.exports = { resolveChrome, readChromeVersion, compareChromeVersions };
