'use strict';
const http = require('http');
const https = require('https');
const fs = require('fs');
const path = require('path');
const Module = require('module');

// 自洽参数手填区（无法设置环境变量或命令行参数时直接改这里；留空表示使用内置默认值）
// 统一优先级：命令行参数 > 环境变量 > 手填值 > 内置默认值
const MANUAL_APP = '';      // 手填 a2b / afb / afbjs；留空默认 a2b
const MANUAL_PORT = '';     // 留空默认 3000
const MANUAL_URL = '';      // 留空默认官方 raw 地址
const MANUAL_MM = '';       // 留空默认 guandyue
const MANUAL_ROOM = '';     // 应急房间号（afbjs→AFB_ROOM，其余模式同 CR_ROOM）；留空不干预

// 命令行写入前清除同名大小写变体，避免 envGet() 命中旧的环境变量键
function setCliEnv(key, val) {
  const want = key.toLowerCase();
  for (const k of Object.keys(process.env)) if (k.toLowerCase() === want) delete process.env[k];
  process.env[key] = val;
}
function applyCliConfig() {
  const a = process.argv; const map = { cr_port: 'CR_PORT', cr_url: 'CR_URL', cr_mm: 'CR_MM', cr_app: 'CR_APP' }; const out = a.slice(0, 2);
  for (let i = 2; i < a.length; i++) {
    const m = /^(-+)([^=]+)(?:=([\s\S]*))?$/.exec(String(a[i]));
    if (m) { const name = m[2].toLowerCase(); if (map[name]) { let val; if (m[3] !== undefined) val = m[3]; else { const nx = a[i + 1]; if (nx !== undefined && !String(nx).startsWith('-')) { val = String(nx); i++; } } if (val !== undefined) setCliEnv(map[name], val); continue; } }
    out.push(a[i]);
  }
  process.argv.length = 0; for (const t of out) process.argv.push(t);
}
applyCliConfig();

function envGet(name) {
  const want = String(name).toLowerCase();
  for (const key of Object.keys(process.env)) {
    if (key.toLowerCase() === want) return process.env[key];
  }
  return undefined;
}

// 手填值仅在命令行与环境变量均未提供时生效；命令行已由 applyCliConfig 写入，故优先级最高
for (const [k, v] of [['CR_APP', MANUAL_APP], ['CR_PORT', MANUAL_PORT], ['CR_URL', MANUAL_URL], ['CR_MM', MANUAL_MM], ['CR_ROOM', MANUAL_ROOM]]) {
  const s = String(v == null ? '' : v).trim();
  if (s && envGet(k) === undefined) process.env[k] = s;
}

const REMOTE_URL = String(envGet('CR_URL') || 'https://raw.githubusercontent.com/mylovegirls001/update/chatroom/chatroom.js');
const TIMEOUT = 15000;
const LOCAL_FILE = path.join(__dirname, 'chatroom.js');

function withCacheBust(url) {
  const u = new URL(url);
  u.searchParams.set('_cb', Date.now() + '-' + Math.random().toString(36).slice(2));
  return u.toString();
}

function fetchCode(url, redirects = 0) {
  return new Promise((resolve, reject) => {
    if (redirects > 5) return reject(new Error('重定向次数过多'));
    let parsed;
    try { parsed = new URL(url); } catch (_) { return reject(new Error('远程地址格式错误')); }
    if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
      return reject(new Error('仅支持 http/https 地址'));
    }
    let settled = false;
    const fail = (err) => { if (settled) return; settled = true; reject(err); };
    const ok = (buf) => { if (settled) return; settled = true; resolve(buf); };
    const lib = parsed.protocol === 'https:' ? https : http;
    const req = lib.get(url, {
      timeout: TIMEOUT,
      headers: { 'User-Agent': 'chatroom-loader', 'Cache-Control': 'no-cache', 'Pragma': 'no-cache' }
    }, (res) => {
      const code = res.statusCode || 0;
      if (code >= 300 && code < 400 && res.headers.location) {
        res.resume();
        let next;
        try { next = new URL(res.headers.location, url).toString(); }
        catch (e) { return fail(new Error('重定向地址无效：' + e.message)); }
        return fetchCode(next, redirects + 1).then(ok, fail);
      }
      if (code !== 200) { res.resume(); return fail(new Error('HTTP ' + code)); }
      const chunks = [];
      res.on('data', (c) => chunks.push(Buffer.from(c)));
      res.on('error', fail);
      res.on('aborted', () => fail(new Error('下载中断')));
      res.on('end', () => {
        if (!res.complete) return fail(new Error('下载内容不完整'));
        ok(Buffer.concat(chunks));
      });
    });
    req.on('timeout', () => req.destroy(new Error('下载超时')));
    req.on('error', fail);
  });
}

function compile(body) {
  const filename = path.join(__dirname, '__remote_chatroom.js');
  const mod = new Module(filename, module);
  mod.filename = filename;
  mod.paths = Module._nodeModulePaths(__dirname);
  mod._compile(body.toString('utf8'), filename);
}

async function main() {
  let body = null;
  let fromRemote = false;
  try {
    body = await fetchCode(withCacheBust(REMOTE_URL));
    fromRemote = true;
  } catch (err) {
    if (!fs.existsSync(LOCAL_FILE)) throw err;
    console.warn('[chat] 远程加载失败（' + err.message + '），改用本地 chatroom.js');
    body = fs.readFileSync(LOCAL_FILE);
  }
  try {
    compile(body);
  } catch (err) {
    if (fromRemote && fs.existsSync(LOCAL_FILE)) {
      console.warn('[chat] 远程代码编译失败（' + err.message + '），改用本地 chatroom.js');
      compile(fs.readFileSync(LOCAL_FILE));
    } else {
      throw err;
    }
  }
}

main().catch((err) => {
  console.error('[chat] 引导失败：' + (err && err.message ? err.message : err));
  process.exit(1);
});
