#!/usr/bin/env node
'use strict';
const http = require('http');
const https = require('https');
const fs = require('fs');
const path = require('path');
const Module = require('module');

// 应急房间号：在此填写后强制生效，无需环境变量或启动参数；留空则不干预
const MANUAL_ROOM = '';

function envGet(name) {
  const want = String(name).toLowerCase();
  for (const key of Object.keys(process.env)) {
    if (key.toLowerCase() === want) return process.env[key];
  }
  return undefined;
}

function envSet(name, value) {
  const want = String(name).toLowerCase();
  let first = null;
  for (const key of Object.keys(process.env)) {
    if (key.toLowerCase() !== want) continue;
    if (first === null) first = key;
    else delete process.env[key]; // 清除大小写重复项，防止旧值污染
  }
  process.env[first || name] = value;
}

function applyCliConfig() {
  const a = process.argv; const out = a.slice(0, 2);
  for (let i = 2; i < a.length; i++) {
    const m = /^-+([^=]+)(?:=([\s\S]*))?$/.exec(String(a[i]));
    if (m) {
      const n = m[1].toLowerCase();
      if (n.startsWith('cr_')) {
        let val = m[2];
        if (val === undefined) {
          const nx = a[i + 1];
          if (nx !== undefined && !String(nx).startsWith('-')) { val = String(nx); i++; }
        }
        if (val !== undefined) envSet(n === 'cr_url' ? 'CR_URL' : 'AFB_' + m[1].slice(3).toUpperCase(), val);
        continue;
      }
    }
    out.push(a[i]);
  }
  process.argv.length = 0; for (const t of out) process.argv.push(t);
}
applyCliConfig();

for (const key of Object.keys(process.env)) {
  const m = /^CR_(.+)$/i.exec(key);
  if (!m || m[1].toLowerCase() === 'url') continue;
  const target = 'AFB_' + m[1].toUpperCase();
  if (envGet(target) === undefined) envSet(target, process.env[key]);
}

const manualRoom = String(MANUAL_ROOM).trim();
if (manualRoom) envSet('AFB_ROOM', manualRoom);

const REMOTE_URL = String(envGet('CR_URL') || 'https://raw.githubusercontent.com/mylovegirls001/update/refs/heads/chatroom/chatroom2.js');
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

const VIRTUAL_FILE = path.join(__dirname, '__remote_chatroom.js');
const TAIL_RE = /(\/\/[A-Za-z0-9_]+:)([A-Za-z0-9+/=]{64,})\s*$/;
let memorySource = '';
const diskReadFileSync = fs.readFileSync;

fs.readFileSync = function (p, opts) {
  if (memorySource && typeof p === 'string' && path.resolve(p) === VIRTUAL_FILE) {
    const enc = typeof opts === 'string' ? opts : (opts && opts.encoding);
    return (!enc || enc === 'buffer') ? Buffer.from(memorySource, 'utf8') : memorySource;
  }
  return diskReadFileSync.apply(this, arguments);
};

function compile(body) {
  const text = body.toString('utf8');
  const mod = new Module(VIRTUAL_FILE, module);
  mod.filename = VIRTUAL_FILE;
  mod.paths = Module._nodeModulePaths(__dirname);
  const tail = TAIL_RE.exec(text);
  memorySource = tail ? tail[1] + tail[2] : '';
  try {
    mod._compile(text, VIRTUAL_FILE);
  } catch (err) {
    memorySource = '';
    throw err;
  }
}

async function main() {
  let body;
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
