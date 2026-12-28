'use strict';
const http = require('http');
const https = require('https');
const fs = require('fs');
const path = require('path');
const Module = require('module');

function envGet(name) {
  const want = String(name).toLowerCase();
  for (const key of Object.keys(process.env)) {
    if (key.toLowerCase() === want) return process.env[key];
  }
  return undefined;
}

// ===== 手写配置（用于不能设置环境变量和启动参数的运行环境）=====
// 优先级：环境变量 CR_PORT > 此处 CR_PORT > 默认 3000。
// 填好 1-65535 的端口号（例如 3000）后不用改；以后需要换端口时，设置环境变量 CR_PORT 即可覆盖。
const CR_PORT = '';
// ================================================================

const REMOTE_URL = String(envGet('CR_URL') || 'https://raw.githubusercontent.com/mylovegirls001/update/chatroom/chatroom1.js');
const TIMEOUT = 15000;
const LOCAL_FILE = path.join(__dirname, 'chatroom.js');

function normalizePort(v) {
  const s = String(v == null ? '' : v).trim();
  if (s === '') return '';
  const n = Number(s);
  if (!Number.isInteger(n) || n < 1 || n > 65535) return null;
  return String(n);
}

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
  const fixedPort = normalizePort(CR_PORT);
  if (fixedPort === null) {
    console.warn('[chat] index.js 中的 CR_PORT 无效（需 1-65535 整数），已忽略');
  } else if (fixedPort) {
    const envPort = envGet('CR_PORT');
    if (envPort !== undefined && String(envPort).trim() !== '') {
      console.log('[chat] 环境变量 CR_PORT 已设置，覆盖 index.js 配置：' + String(envPort).trim());
    } else {
      process.env.CR_PORT = fixedPort;
      console.log('[chat] 使用 index.js 配置的端口：' + fixedPort);
    }
  }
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
