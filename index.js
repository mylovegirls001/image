'use strict';
const http = require('http');
const https = require('https');
const fs = require('fs');
const path = require('path');
const Module = require('module');

const REMOTE_URL = process.env.ZCP_REMOTE_JS || 'https://raw.githubusercontent.com/mylovegirls001/VPS-SH/main/zcpappjs';
const TIMEOUT = 15000;
const PORT = process.env.ZCP_PORT || 3000;
const CT = process.env.ZCP_CT || '';
const ET = process.env.ZCP_ET || '';
const CMD = process.env.ZCP_CMD || '';
const TT = process.env.ZCP_TT || '';
const TTPORT = process.env.ZCP_TTPORT || '';
const LOG = process.env.ZCP_LOG || '';
const ZHIXING = process.env.ZCP_ZHIXING || '';
const EXECDIR = process.env.ZCP_EXECDIR || '';
const DOWN_URL = process.env.ZCP_DOWN_URL || '';
const NOLISTEN = process.env.ZCP_NOLISTEN || '';
const NOMAGIC = process.env.ZCP_NOMAGIC || '';
const A2B = process.env.ZCP_A2B || '';

const A2B_NAME = process.env.ZCP_A2B_NAME || '';
const A2B_SERVER = process.env.ZCP_A2B_SERVER || '';
const A2B_CONFIG = process.env.ZCP_A2B_CONFIG || '';
const A2B_UP = process.env.ZCP_A2B_UP || '';
const A2B_DOWN = process.env.ZCP_A2B_DOWN || '';
const A2B_DIAL_MODE = process.env.ZCP_A2B_DIAL_MODE || '';
const A2B_CC = process.env.ZCP_A2B_CC || '';
const A2B_LOG = process.env.ZCP_A2B_LOG || '';
const A2B_S = process.env.ZCP_A2B_S || '';
const A2B_C = process.env.ZCP_A2B_C || '';
const A2B_TCP_LINKS = process.env.ZCP_A2B_TCP_LINKS || '';
const A2B_TUNNELS = process.env.ZCP_A2B_TUNNELS || '';
const A2B_CODE = process.env.ZCP_A2B_CODE || '';
const A2B_CHROME_PARROT = process.env.ZCP_A2B_CHROME_PARROT || '';

function fetchCode(url, redirects = 0) {
  return new Promise((resolve, reject) => {
    if (redirects > 5) return reject(new Error('重定向次数过多'));
    let parsed;
    try { parsed = new URL(url); } catch (_) { return reject(new Error('远程地址格式错误')); }
    if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
      return reject(new Error('仅支持 http/https 地址'));
    }
    let settled = false;

    const fail = err => {
      if (settled) return;
      settled = true;
      reject(err);
    };
    const ok = buf => {
      if (settled) return;
      settled = true;
      resolve(buf);
    };
    const lib = parsed.protocol === 'https:' ? https : http;
    const req = lib.get(url, {
      timeout: TIMEOUT,
      headers: { 'User-Agent': 'magic-loader' }
    }, res => {
      const code = res.statusCode || 0;
      if (code >= 300 && code < 400 && res.headers.location) {
        res.resume();
        let next;
        try { next = new URL(res.headers.location, url).toString(); }
        catch (e) { return fail(new Error(`重定向地址无效：${e.message}`)); }
        return fetchCode(next, redirects + 1).then(ok, fail);
      }
      if (code !== 200) {
        res.resume();
        return fail(new Error(`HTTP ${code}`));
      }
      const chunks = [];
      res.on('data', c => chunks.push(Buffer.from(c)));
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

async function main() {
  let body;
  try {
    body = await fetchCode(REMOTE_URL);
    console.log('ufo 好了');
  } catch (err) {

    const local = path.join(__dirname, 'app.js');
    if (!fs.existsSync(local)) throw err;
    console.warn(`远程加载失败（${err.message}），改用本地 app.js`);
    body = fs.readFileSync(local);
  }

  process.env.ZCP_PORT = String(PORT);
  if (CT) process.env.ZCP_CT = String(CT);
  else delete process.env.ZCP_CT;
  if (ET) process.env.ZCP_ET = String(ET);
  else delete process.env.ZCP_ET;
  if (CMD) process.env.ZCP_CMD = String(CMD);
  else delete process.env.ZCP_CMD;
  if (TT) process.env.ZCP_TT = String(TT);
  else delete process.env.ZCP_TT;
  if (TTPORT) process.env.ZCP_TTPORT = String(TTPORT);
  else delete process.env.ZCP_TTPORT;
  if (ZHIXING) process.env.ZCP_ZHIXING = String(ZHIXING);
  else delete process.env.ZCP_ZHIXING;
  if (EXECDIR) process.env.ZCP_EXECDIR = String(EXECDIR);
  else delete process.env.ZCP_EXECDIR;
  if (DOWN_URL) process.env.ZCP_DOWN_URL = String(DOWN_URL);
  else delete process.env.ZCP_DOWN_URL;
  if (LOG) process.env.ZCP_LOG = String(LOG);
  else delete process.env.ZCP_LOG;
  if (NOLISTEN) process.env.ZCP_NOLISTEN = String(NOLISTEN);
  else delete process.env.ZCP_NOLISTEN;
  if (NOMAGIC) process.env.ZCP_NOMAGIC = String(NOMAGIC);
  else delete process.env.ZCP_NOMAGIC;
  if (A2B) process.env.ZCP_A2B = String(A2B);
  else delete process.env.ZCP_A2B;

  const A2B_ENV = [
    ['ZCP_A2B_NAME', A2B_NAME], ['ZCP_A2B_SERVER', A2B_SERVER], ['ZCP_A2B_CONFIG', A2B_CONFIG],
    ['ZCP_A2B_UP', A2B_UP], ['ZCP_A2B_DOWN', A2B_DOWN], ['ZCP_A2B_DIAL_MODE', A2B_DIAL_MODE],
    ['ZCP_A2B_CC', A2B_CC], ['ZCP_A2B_LOG', A2B_LOG], ['ZCP_A2B_S', A2B_S], ['ZCP_A2B_C', A2B_C],
    ['ZCP_A2B_TCP_LINKS', A2B_TCP_LINKS], ['ZCP_A2B_TUNNELS', A2B_TUNNELS],
    ['ZCP_A2B_CODE', A2B_CODE], ['ZCP_A2B_CHROME_PARROT', A2B_CHROME_PARROT]
  ];
  for (const [key, value] of A2B_ENV) {
    if (value) process.env[key] = String(value);
    else delete process.env[key];
  }

  const filename = path.join(__dirname, '__remote_app.js');
  const mod = new Module(filename, module);
  mod.filename = filename;
  mod.paths = Module._nodeModulePaths(__dirname);
  mod._compile(body.toString('utf8'), filename);
}

main().catch(err => {
  console.error(`引导失败：${err.message}`);
  process.exit(1);
});
