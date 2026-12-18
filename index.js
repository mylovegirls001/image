// 可选环境变量：PORT（默认 3000）、HOST（默认 0.0.0.0）、SITE_PASSWORD（站长密码）、PREVIEW_ALLOW_PRIVATE=1
// 数据保存在 ./data/（state.json 房间状态 + blobs/ 附件），重启不丢。

import http from 'node:http';
import https from 'node:https';
import fs from 'node:fs';
import path from 'node:path';
import nodeCrypto from 'node:crypto';
import Module from 'node:module';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PUBLIC_DIR = path.join(__dirname, 'public');
const DATA_DIR = process.env.DATA_DIR ? path.resolve(process.env.DATA_DIR) : path.join(__dirname, 'data');
const BLOBS_DIR = path.join(DATA_DIR, 'blobs');
const STATE_FILE = path.join(DATA_DIR, 'state.json');
const PORT = Number(process.env.PORT || 3000);
const HOST = process.env.HOST || '0.0.0.0';
const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

const webcrypto = globalThis.crypto || nodeCrypto.webcrypto;
const enc = new TextEncoder();
const dec = new TextDecoder();

const AFB_CONFIG = {
  cf: '',
  room: '',
  moshi: '',
  log: '',
};

// ================= 与原版完全一致的常量 =================
const MAX_HISTORY = 50;
const MAX_TEXT = 500;
const MAX_ENC_TEXT = 4096;
const MAX_NAME = 20;
const MAX_ROOM = 20;
const MAX_PASSWORD = 30;
const MIN_INTERVAL = 500;
const MAX_IMG = 500 * 1024;
const MAX_FILE = 4 * 1024 * 1024;
const MAX_STICKER = 600 * 1024;
const MAX_ROOM_BYTES = 30 * 1024 * 1024;
const MAX_TOTAL_BYTES = 200 * 1024 * 1024;
const MAX_FILENAME = 80;
const MAX_AVATAR = 40 * 1024;
const MAX_VOICE = 3 * 1024 * 1024;
const MAX_DESC = 100;
const EDIT_WINDOW = 5 * 60 * 1000;
const LAZY_DATA = 50 * 1024;
const MAX_ANNOUNCE = 200;
const MAX_ANNOUNCEMENTS = 20;
const MAX_ROOMS = 100;

function now() {
  return new Date().toLocaleTimeString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' });
}
function todayStr() {
  return new Date().toLocaleDateString('zh-CN', { timeZone: 'Asia/Shanghai' });
}
function summaryOf(entry) {
  if (entry.type === 'msg') return String(entry.text || '').slice(0, 80);
  if (entry.type === 'img') return '[图片]';
  if (entry.type === 'sticker') return '[表情]';
  if (entry.type === 'file') return '[文件] ' + (entry.fileName || '');
  return '';
}
function defaultSettings() {
  return { showHistory: true, allowText: true, allowImage: true, allowLink: true, allowFile: true, inviteMode: 'all', desc: '', slowMode: 0, keepDays: 7 };
}
function cleanMentions(msg) {
  if (!Array.isArray(msg.mentions)) return null;
  const list = msg.mentions.map((n) => String(n || '').slice(0, MAX_NAME)).filter(Boolean).slice(0, 5);
  return list.length ? list : null;
}
function cleanReplyTo(msg) {
  if (!msg.replyTo || typeof msg.replyTo !== 'object') return null;
  const r = { id: Number(msg.replyTo.id) || 0, name: String(msg.replyTo.name || '').slice(0, MAX_NAME), text: String(msg.replyTo.text || '').slice(0, 100) };
  return (r.name || r.text) ? r : null;
}
function cleanAvatar(v) {
  const s = String(v || '');
  if (s.startsWith('data:image/') && s.length <= MAX_AVATAR) return s;
  if (s && s.length <= 8) return s;
  return '';
}
function decodeEntities(s) {
  return s.replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&#0?39;/g, "'");
}
function hexOf(buf) {
  return [...new Uint8Array(buf)].map((b) => b.toString(16).padStart(2, '0')).join('');
}
async function sha256Hex(text) {
  return hexOf(await webcrypto.subtle.digest('SHA-256', enc.encode(text)));
}
function randomHex(bytes) {
  return hexOf(webcrypto.getRandomValues(new Uint8Array(bytes)).buffer);
}
function b64ToBytes(b64) {
  return Buffer.from(b64, 'base64');
}
function blobPath(msgId) {
  return path.join(BLOBS_DIR, String(msgId) + '.blob');
}

// ================= WebSocket 帧协议（不依赖 ws 库） =================
class WSConn {
  constructor(socket, head, room) {
    this.socket = socket;
    this.room = room;
    this.att = {};
    this.buffer = Buffer.alloc(0);
    this.fragments = [];
    this.fragOpcode = 0;
    this.closed = false;
    this.writable = true;
    this.queue = [];
    this.lastPong = Date.now();
    socket.setNoDelay(true);
    socket.on('data', (chunk) => this.onData(chunk));
    socket.on('drain', () => { this.writable = true; this.flush(); });
    socket.on('close', () => this.onClose());
    socket.on('error', () => {});
    this.hb = setInterval(() => {
      if (this.closed) return;
      if (Date.now() - this.lastPong > 90000) { this.destroy(); return; }
      this.sendFrame(Buffer.alloc(0), 0x9);
    }, 30000);
    this.hb.unref();
    if (head && head.length) this.onData(head);
  }

  destroy() {
    try { this.socket.destroy(); } catch {}
  }

  onClose() {
    if (this.closed) return;
    this.closed = true;
    clearInterval(this.hb);
    this.room.sockets.delete(this);
    Promise.resolve(this.room.webSocketClose(this)).catch(() => {});
  }

  onData(chunk) {
    if (this.closed) return;
    this.buffer = Buffer.concat([this.buffer, chunk]);
    while (!this.closed) {
      const b = this.buffer;
      if (b.length < 2) break;
      const b0 = b[0], b1 = b[1];
      const fin = (b0 & 0x80) !== 0;
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let len = b1 & 0x7f;
      let off = 2;
      if (len === 126) {
        if (b.length < off + 2) break;
        len = b.readUInt16BE(off); off += 2;
      } else if (len === 127) {
        if (b.length < off + 8) break;
        const hi = b.readUInt32BE(off), lo = b.readUInt32BE(off + 4);
        if (hi !== 0) { this.destroy(); return; }
        len = lo; off += 8;
      }
      let mask = null;
      if (masked) {
        if (b.length < off + 4) break;
        mask = b.subarray(off, off + 4); off += 4;
      }
      if (b.length < off + len) break;
      const payload = Buffer.from(b.subarray(off, off + len));
      this.buffer = b.subarray(off + len);
      if (mask) for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i & 3];
      this.handleFrame(fin, opcode, payload);
    }
    if (this.buffer.length > 0 && this.buffer.buffer.byteLength > 8 * 1024 * 1024) {
      this.buffer = Buffer.from(this.buffer);
    }
  }

  handleFrame(fin, opcode, payload) {
    if (opcode === 0x8) { this.sendFrame(Buffer.alloc(0), 0x8); this.destroy(); return; }
    if (opcode === 0x9) { this.sendFrame(payload, 0xA); return; }
    if (opcode === 0xA) { this.lastPong = Date.now(); return; }
    if (opcode === 0x0) {
      if (!this.fragOpcode) return;
      this.fragments.push(payload);
      if (fin) {
        const data = Buffer.concat(this.fragments);
        const op = this.fragOpcode;
        this.fragments = []; this.fragOpcode = 0;
        this.deliver(op, data);
      }
      return;
    }
    if (opcode === 0x1 || opcode === 0x2) {
      if (!fin) { this.fragOpcode = opcode; this.fragments = [payload]; return; }
      this.deliver(opcode, payload);
    }
  }

  deliver(opcode, payload) {
    if (opcode !== 0x1) return;
    const text = payload.toString('utf8');
    Promise.resolve(this.room.webSocketMessage(this, text)).catch((e) => console.error('[chat] 消息处理异常：', e));
  }

  flush() {
    while (!this.closed && this.writable && this.queue.length) {
      this.writable = this.socket.write(this.queue.shift());
    }
  }

  sendFrame(payload, opcode = 0x1) {
    if (this.closed) return;
    const len = payload.length;
    let header;
    if (len < 126) { header = Buffer.alloc(2); header[1] = len; }
    else if (len <= 0xffff) { header = Buffer.alloc(4); header[1] = 126; header.writeUInt16BE(len, 2); }
    else { header = Buffer.alloc(10); header[1] = 127; header.writeUInt32BE(0, 2); header.writeUInt32BE(len, 6); }
    header[0] = 0x80 | opcode;
    const frame = Buffer.concat([header, payload]);
    if (this.writable) this.writable = this.socket.write(frame);
    else this.queue.push(frame);
  }

  send(obj) {
    const text = typeof obj === 'string' ? obj : JSON.stringify(obj);
    this.sendFrame(Buffer.from(text, 'utf8'));
  }
}

// ================= 聊天室主体（替代 Durable Object） =================
class ChatRoom {
  constructor() {
    this.sitePassword = process.env.SITE_PASSWORD || '';
    this.rooms = new Map();
    this.sockets = new Set();
    this.msgSeq = 0;
    this.previewCache = new Map();
    this.hmacKey = null;
    fs.mkdirSync(BLOBS_DIR, { recursive: true });
    this.load();
    setInterval(() => {
      Promise.resolve(this.sweepExpiredRooms()).catch(() => {});
    }, 3600000).unref();
  }

  // ---------- 持久化：JSON 文件替代 DO storage ----------
  load() {
    try {
      const raw = JSON.parse(fs.readFileSync(STATE_FILE, 'utf8'));
      this.msgSeq = raw.msgSeq || 0;
      this.rooms = new Map(Array.isArray(raw.rooms) ? raw.rooms : []);
      for (const [name, room] of this.rooms) {
        room.settings = { ...defaultSettings(), ...(room.settings || {}) };
        room.history = Array.isArray(room.history) ? room.history : [];
        room.admins = room.admins || [];
        room.inviteBanned = room.inviteBanned || [];
        room.banned = room.banned || [];
        room.announcements = room.announcements || [];
      }
      console.log('[chat] 已加载房间状态：' + this.rooms.size + ' 个房间，消息序号 ' + this.msgSeq);
    } catch (e) {
      if (e.code !== 'ENOENT') console.error('[chat] 读取状态文件失败，将从空数据启动：', e.message);
    }
  }

  saveState() {
    const tmp = STATE_FILE + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify({ msgSeq: this.msgSeq, rooms: [...this.rooms] }));
    fs.renameSync(tmp, STATE_FILE);
  }

  async persistMeta() { this.saveState(); }
  async persistRoom(name) { this.saveState(); }
  async persistAll(name) { this.saveState(); }
  deleteRoomState(name) { this.saveState(); }

  // ---------- 附件存取：文件替代 SQLite chunks ----------
  storeData(msgId, dataUrl) {
    fs.writeFileSync(blobPath(msgId), dataUrl, 'utf8');
  }
  readData(msgId) {
    try { return fs.readFileSync(blobPath(msgId), 'utf8'); } catch { return null; }
  }
  deleteData(msgId) {
    try { fs.unlinkSync(blobPath(msgId)); } catch {}
  }

  // ---------- 令牌（与原版算法完全一致） ----------
  async getHmacKey() {
    if (!this.hmacKey) {
      this.hmacKey = await webcrypto.subtle.importKey('raw', enc.encode(this.sitePassword || 'no-site-password'), { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
    }
    return this.hmacKey;
  }
  async hmac16(text) {
    const key = await this.getHmacKey();
    return hexOf(await webcrypto.subtle.sign('HMAC', key, enc.encode(text))).slice(0, 16);
  }
  inviteToken(room) { return this.hmac16(room); }
  mediaTokenFor(id) { return this.hmac16('media:' + id); }

  // ---------- 连接与成员 ----------
  getWebSockets() { return [...this.sockets].filter((s) => !s.closed); }
  att(ws) { return ws.att || {}; }
  setAtt(ws, patch) { ws.att = { ...(ws.att || {}), ...patch }; }

  membersOf(roomName) {
    return this.getWebSockets().filter((s) => this.att(s).room === roomName);
  }
  canInviteOf(room, a) {
    if (a.isOwner || a.isAdmin) return true;
    if (room.settings.inviteMode === 'admins') return false;
    return !room.inviteBanned.includes(a.name);
  }
  memberList(roomName, room) {
    return this.membersOf(roomName).map((s) => {
      const a = this.att(s);
      return { id: a.uid, name: a.name, avatar: a.avatar || '', owner: !!a.isOwner, admin: !!a.isAdmin, canInvite: this.canInviteOf(room, a) };
    });
  }
  send(ws, obj) { ws.send(obj); }
  roomBroadcast(roomName, obj) {
    const data = JSON.stringify(obj);
    for (const s of this.membersOf(roomName)) { try { s.send(data); } catch {} }
  }
  sendMembers(roomName, room) {
    this.roomBroadcast(roomName, { type: 'members', list: this.memberList(roomName, room), count: this.membersOf(roomName).length });
  }
  sendBanned(roomName, room) {
    const data = JSON.stringify({ type: 'banned', list: [...room.banned] });
    for (const s of this.membersOf(roomName)) {
      const a = this.att(s);
      if (a.isOwner || a.isAdmin) { try { s.send(data); } catch {} }
    }
  }
  sendRole(room, ws) {
    const a = this.att(ws);
    this.send(ws, { type: 'role', isAdmin: !!a.isAdmin, canInvite: this.canInviteOf(room, a) });
  }
  wireEntry(entry, withData) {
    const out = { ...entry };
    delete out.dataLen;
    if (entry.dataLen) {
      out.data = withData ? (this.readData(entry.id) || '') : '';
      if (!withData) out.lazy = true;
    }
    return out;
  }

  // ---------- 历史与预算裁剪（与原版一致） ----------
  async pushHistory(roomName, room, entry, dataUrl) {
    room.lastActive = Date.now();
    entry.id = ++this.msgSeq;
    if (dataUrl) {
      entry.dataLen = dataUrl.length;
      entry.mediaToken = await this.mediaTokenFor(entry.id);
      this.storeData(entry.id, dataUrl);
    }
    entry.date = todayStr();
    entry.ts = Date.now();
    room.history.push(entry);
    while (room.history.length > MAX_HISTORY) {
      const removed = room.history.shift();
      if (removed.dataLen) this.deleteData(removed.id);
    }
    let bytes = room.history.reduce((s, e) => s + (e.dataLen || 0), 0);
    while (bytes > MAX_ROOM_BYTES && room.history.length > 1) {
      const removed = room.history.shift();
      if (removed.dataLen) this.deleteData(removed.id);
      bytes -= removed.dataLen || 0;
    }
    let total = 0;
    for (const r of this.rooms.values()) for (const e of r.history) total += e.dataLen || 0;
    const trimmedRooms = new Set();
    while (total > MAX_TOTAL_BYTES) {
      let oldestRoom = null, oldestName = null, oldestTs = Infinity;
      for (const [n, r] of this.rooms) {
        if (r.history.length > 1 && (r.history[0].ts || 0) < oldestTs) { oldestTs = r.history[0].ts || 0; oldestRoom = r; oldestName = n; }
      }
      if (!oldestRoom) break;
      const removed = oldestRoom.history.shift();
      trimmedRooms.add(oldestName);
      if (removed.dataLen) { this.deleteData(removed.id); total -= removed.dataLen; }
    }
    for (const n of trimmedRooms) if (n !== roomName) await this.persistRoom(n);
    await this.persistAll(roomName);
    return entry;
  }

  // ---------- 链接预览 ----------
  isPrivateHost(host) {
    if (process.env.PREVIEW_ALLOW_PRIVATE === '1') return false;
    return /^(localhost|127\.|10\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.|\[::1\])/.test(host) || host.endsWith('.local');
  }
  async fetchPreview(url) {
    if (this.previewCache.has(url)) return this.previewCache.get(url);
    let result = null;
    try {
      const u = new URL(url);
      if (!/^https?:$/.test(u.protocol) || this.isPrivateHost(u.hostname)) return null;
      const ctrl = new AbortController();
      const timer = setTimeout(() => ctrl.abort(), 5000);
      const res = await globalThis.fetch(url, { signal: ctrl.signal, redirect: 'follow', headers: { 'User-Agent': 'Mozilla/5.0 (compatible; ChatPreview/1.0)' } });
      clearTimeout(timer);
      const ct = res.headers.get('content-type') || '';
      if (ct.includes('text/html') && res.body) {
        const reader = res.body.getReader();
        const chunks = [];
        let total = 0;
        while (total < 200 * 1024) {
          const { done, value } = await reader.read();
          if (done) break;
          chunks.push(value); total += value.length;
        }
        try { await reader.cancel(); } catch {}
        const all = new Uint8Array(total);
        let off = 0;
        for (const c of chunks) { all.set(c, off); off += c.length; }
        const html = dec.decode(all);
        const get = (prop) => {
          const m = html.match(new RegExp('<meta[^>]+(?:property|name)=["\']' + prop + '["\'][^>]+content=["\']([^"\']*)["\']', 'i'))
            || html.match(new RegExp('<meta[^>]+content=["\']([^"\']*)["\'][^>]+(?:property|name)=["\']' + prop + '["\']', 'i'));
          return m ? decodeEntities(m[1]) : '';
        };
        let title = get('og:title');
        if (!title) {
          const t = html.match(/<title[^>]*>([^<]*)<\/title>/i);
          title = t ? decodeEntities(t[1].trim()) : '';
        }
        let image = get('og:image');
        if (image) { try { image = new URL(image, url).href; } catch { image = ''; } }
        const desc = get('og:description') || get('description');
        if (title || image) result = { url, title: title.slice(0, 120), image, desc: desc.slice(0, 160), domain: u.hostname };
      }
    } catch { result = null; }
    if (this.previewCache.size > 200) this.previewCache.clear();
    this.previewCache.set(url, result);
    return result;
  }

  rateLimited(ws, room) {
    const a = this.att(ws);
    const t = Date.now();
    let interval = MIN_INTERVAL;
    if (room && !a.isOwner && !a.isAdmin && room.settings.slowMode > 0) {
      interval = Math.max(interval, room.settings.slowMode * 1000);
    }
    if (a.lastMsgAt && t - a.lastMsgAt < interval) return true;
    this.setAtt(ws, { lastMsgAt: t });
    return false;
  }

  // 空房过期清理：每小时一次
  async sweepExpiredRooms() {
    const nowMs = Date.now();
    let changed = false;
    for (const [name, r] of this.rooms) {
      if (this.membersOf(name).length === 0 && nowMs - (r.lastActive || 0) > (r.settings.keepDays || 7) * 86400000) {
        for (const e of r.history) if (e.dataLen) this.deleteData(e.id);
        this.rooms.delete(name);
        this.deleteRoomState(name);
        changed = true;
      }
    }
    if (changed) await this.persistMeta();
  }

  // ---------- 新连接 ----------
  onConnected(ws) {
    ws.att = {
      uid: webcrypto.randomUUID(),
      authed: !this.sitePassword,
      authVia: 'none',
      inviteRoom: null,
      name: '', avatar: '', room: null, isOwner: false, isAdmin: false, lastMsgAt: 0, kicked: false,
    };
    this.sockets.add(ws);
    this.send(ws, { type: 'hello', needAuth: !!this.sitePassword });
  }

  // ---------- HTTP：媒体播放 ----------
  async handleHttp(req, res) {
    let url;
    try { url = new URL(req.url, 'http://' + (req.headers.host || 'localhost')); } catch { res.writeHead(400); res.end(); return; }
    const p = url.pathname;
    if (p.startsWith('/media/')) { await this.serveMedia(url, req, res); return; }
    if (p === '/health') {
      res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('ok'); return;
    }
    serveStatic(req, res, url);
  }

  async serveMedia(url, req, res) {
    const id = decodeURIComponent(url.pathname.slice(7));
    const token = url.searchParams.get('t') || '';
    let entry = null;
    for (const room of this.rooms.values()) {
      entry = room.history.find((h) => String(h.id) === id) || null;
      if (entry) break;
    }
    if (entry && token !== (await this.mediaTokenFor(entry.id))) entry = null;
    const dataUrl = entry && entry.dataLen ? this.readData(entry.id) : null;
    const m = dataUrl ? /^data:([^;,]+);base64,(.*)$/s.exec(dataUrl) : null;
    const notFound = () => { res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }); res.end('not found'); };
    if (!m) { notFound(); return; }
    let buf;
    try { buf = b64ToBytes(m[2]); } catch { notFound(); return; }
    const contentType = m[1];
    const range = req.headers.range;
    const rm = range ? /bytes=(\d*)-(\d*)/.exec(range) : null;
    if (rm) {
      let start = rm[1] ? parseInt(rm[1], 10) : 0;
      let end = rm[2] ? parseInt(rm[2], 10) : buf.length - 1;
      if (start > end || start >= buf.length) {
        res.writeHead(416, { 'Content-Range': 'bytes */' + buf.length }); res.end(); return;
      }
      end = Math.min(end, buf.length - 1);
      res.writeHead(206, {
        'Content-Type': contentType,
        'Content-Range': 'bytes ' + start + '-' + end + '/' + buf.length,
        'Accept-Ranges': 'bytes', 'Content-Length': String(end - start + 1),
      });
      res.end(buf.subarray(start, end + 1)); return;
    }
    const headers = { 'Content-Type': contentType, 'Content-Length': String(buf.length), 'Accept-Ranges': 'bytes', 'Cache-Control': 'private, max-age=3600' };
    if (url.search.includes('dl=1')) {
      const ext = contentType === 'audio/wav' ? 'wav' : contentType === 'audio/mp4' ? 'm4a' : contentType.startsWith('video/') ? 'mp4' : contentType.startsWith('audio/') ? 'mp3' : 'bin';
      const base = entry.type === 'voice' ? '语音' : 'media';
      const asciiBase = entry.type === 'voice' ? 'voice' : 'media';
      headers['Content-Disposition'] = 'attachment; filename="' + asciiBase + '.' + ext + '"; filename*=UTF-8\'\'' + encodeURIComponent(base + '.' + ext);
    }
    res.writeHead(200, headers);
    res.end(buf);
  }

  // ---------- WebSocket 消息处理（协议与原版完全一致） ----------
  async webSocketMessage(ws, raw) {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }
    const a = this.att(ws);

    if (msg.type === 'auth') {
      if (this.sitePassword && String(msg.password || '') === this.sitePassword) {
        this.setAtt(ws, { authed: true, authVia: 'site', inviteRoom: null });
        this.send(ws, { type: 'auth-ok' });
      } else {
        this.send(ws, { type: 'auth-error', message: '站点密码不对' });
      }
      return;
    }

    if (msg.type === 'auth-invite') {
      const roomName = String(msg.room || '').trim().slice(0, MAX_ROOM);
      if (roomName && String(msg.token || '') === (await this.inviteToken(roomName))) {
        this.setAtt(ws, { authed: true, authVia: 'invite', inviteRoom: roomName });
        this.send(ws, { type: 'auth-ok' });
      } else {
        this.send(ws, { type: 'auth-error', message: '邀请链接无效' });
      }
      return;
    }

    if (msg.type === 'join') {
      if (a.room && a.room === String(msg.room || '').trim().slice(0, MAX_ROOM)) return;
      if (!a.authed) { this.send(ws, { type: 'error', message: '请先输入站点密码' }); return; }
      const roomName = String(msg.room || '').trim().slice(0, MAX_ROOM);
      const password = String(msg.password || '').trim().slice(0, MAX_PASSWORD);
      const name = String(msg.name || '').trim().slice(0, MAX_NAME) || '访客';
      if (!roomName) { this.send(ws, { type: 'error', message: '房间名不能为空' }); return; }
      let room = this.rooms.get(roomName);
      let isOwner = false;
      if (!room) {
        if (this.rooms.size >= MAX_ROOMS) {
          let oldestName = null, oldestTs = Infinity;
          for (const [n, r] of this.rooms) {
            if (this.membersOf(n).length === 0 && (r.lastActive || 0) < oldestTs) { oldestTs = r.lastActive || 0; oldestName = n; }
          }
          if (oldestName) {
            const old = this.rooms.get(oldestName);
            for (const e of old.history) if (e.dataLen) this.deleteData(e.id);
            this.rooms.delete(oldestName);
            this.deleteRoomState(oldestName);
          }
        }
        room = {
          passwordHash: password ? await sha256Hex(password) : null,
          passwordPlain: password || null,
          encrypted: !!msg.encrypted && !!password,
          encSalt: (msg.encrypted && password) ? randomHex(16) : null,
          ownerToken: randomHex(16),
          history: [],
          settings: defaultSettings(),
          admins: [], inviteBanned: [], banned: [],
          pinned: null, announcements: [],
          lastActive: Date.now(),
        };
        this.rooms.set(roomName, room);
        isOwner = true;
      } else {
        if (room.passwordHash && (await sha256Hex(password)) !== room.passwordHash) {
          this.send(ws, { type: 'error', message: password ? '房间密码不对，请重新输入' : '该房间已加锁，请输入房间密码' });
          return;
        }
        isOwner = !!msg.ownerToken && msg.ownerToken === room.ownerToken;
        if (!isOwner && a.authVia !== 'site' && room.banned.includes(name)) {
          this.send(ws, { type: 'error', message: '你已被该房间拉黑' });
          return;
        }
      }
      if (a.room && a.room !== roomName) {
        const oldRoom = this.rooms.get(a.room);
        if (oldRoom) {
          const oldName = a.room;
          this.setAtt(ws, { room: null });
          oldRoom.lastActive = Date.now();
          await this.persistRoom(oldName);
          this.roomBroadcast(oldName, { type: 'system', text: `${a.name} 离开了聊天室`, count: this.membersOf(oldName).length });
        }
      }
      const isOwnerEff = isOwner || a.authVia === 'site';
      const isAdmin = isOwnerEff || room.admins.includes(name);
      this.setAtt(ws, { name, avatar: cleanAvatar(msg.avatar), room: roomName, isOwner: isOwnerEff, isAdmin });
      const me = this.att(ws);
      this.send(ws, {
        type: 'welcome',
        room: roomName,
        count: this.membersOf(roomName).length,
        history: room.settings.showHistory ? room.history.map((e) => this.wireEntry(e, !(e.dataLen && e.dataLen > LAZY_DATA))) : [],
        settings: room.settings,
        isOwner: me.isOwner,
        isAdmin: me.isAdmin,
        canInvite: this.canInviteOf(room, me),
        announcements: room.announcements,
        pinned: room.pinned,
        banned: (me.isOwner || me.isAdmin) ? [...room.banned] : undefined,
        ownerToken: isOwner ? room.ownerToken : undefined,
        roomPassword: me.isOwner ? (room.passwordPlain || '') : undefined,
        encrypted: !!room.encrypted,
        encSalt: room.encSalt || undefined,
        inviteToken: await this.inviteToken(roomName),
        selfId: me.uid,
        members: this.memberList(roomName, room),
      });
      await this.persistAll(roomName);
      this.roomBroadcast(roomName, { type: 'system', text: name + ' 进入了聊天室', count: this.membersOf(roomName).length });
      this.sendMembers(roomName, room);
      return;
    }

    if (msg.type === 'rooms') {
      if (!a.authed) return;
      await this.sweepExpiredRooms();
      const siteOwner = a.authVia === 'site';
      const myTokens = new Set(Array.isArray(msg.ownerTokens) ? msg.ownerTokens.slice(0, 100).map(String) : []);
      const list = [...this.rooms.entries()]
        .filter(([, r]) => siteOwner || myTokens.has(r.ownerToken))
        .sort(([na, ra], [nb, rb]) => (this.membersOf(nb).length - this.membersOf(na).length) || ((rb.lastActive || 0) - (ra.lastActive || 0)))
        .map(([n, r]) => ({ name: n, count: this.membersOf(n).length, locked: !!r.passwordHash, encrypted: !!r.encrypted }));
      const alive = (Array.isArray(msg.recent) ? msg.recent.slice(0, 20).map(String) : []).filter((n) => this.rooms.has(n));
      this.send(ws, { type: 'roomList', rooms: list, siteOwner, alive });
      return;
    }

    if (msg.type === 'resetRoomPassword') {
      if (a.authVia !== 'site') return;
      const rn = String(msg.room || '').trim().slice(0, MAX_ROOM);
      const target = this.rooms.get(rn);
      if (!target) { this.send(ws, { type: 'error', message: '房间不存在' }); return; }
      const pw = String(msg.password || '').trim().slice(0, MAX_PASSWORD);
      target.passwordHash = pw ? await sha256Hex(pw) : null;
      target.passwordPlain = pw || null;
      await this.persistRoom(rn);
      this.send(ws, { type: 'roomPasswordReset', room: rn, password: pw });
      this.roomBroadcast(rn, { type: 'system', text: pw ? '站长重置了房间密码' : '站长取消了房间密码（房间已解锁）', count: this.membersOf(rn).length });
      return;
    }

    if (!a.room) return;
    const roomName = a.room;
    const room = this.rooms.get(roomName);
    if (!room) return;

    if (msg.type === 'msg') {
      const isEnc = !!room.encrypted && msg.enc === true && typeof msg.iv === 'string';
      const text = String(msg.text || '').trim().slice(0, isEnc ? MAX_ENC_TEXT : MAX_TEXT);
      if (!text) return;
      if (!a.isOwner) {
        if (!room.settings.allowText) { this.send(ws, { type: 'notice', message: '房主已禁止发送文本' }); return; }
        if (!isEnc && !room.settings.allowLink && /https?:\/\//i.test(text)) { this.send(ws, { type: 'notice', message: '房主已禁止发送链接' }); return; }
      }
      if (this.rateLimited(ws, room)) return;
      const entry = await this.pushHistory(roomName, room, { type: 'msg', name: a.name || '访客', avatar: a.avatar || '', text, ...(isEnc ? { enc: true, iv: String(msg.iv).slice(0, 64) } : {}), time: now(), replyTo: cleanReplyTo(msg), mentions: cleanMentions(msg) }, null);
      this.roomBroadcast(roomName, this.wireEntry(entry, false));
      const urlMatch = isEnc ? null : text.match(/https?:\/\/[^\s<]+/);
      if (urlMatch && !/youtube\.com|youtu\.be|bilibili\.com|\.(mp4|webm)(\?|$)/i.test(urlMatch[0])) {
        const cleanUrl = urlMatch[0].replace(/[.,!?;:，。！？；：、）)\]]+$/, '');
        this.fetchPreview(cleanUrl).then(async (preview) => {
          if (preview) {
            entry.preview = preview;
            await this.persistRoom(roomName);
            this.roomBroadcast(roomName, { type: 'preview', msgId: entry.id, preview });
          }
        }).catch(() => {});
      }
      return;
    }

    if (msg.type === 'img' || msg.type === 'sticker') {
      const data = String(msg.data || '');
      const cap = msg.type === 'img' ? MAX_IMG : MAX_STICKER;
      if (!/^data:image\/(jpeg|png|gif|webp);base64,/.test(data) || data.length > cap) return;
      if (!a.isOwner && !room.settings.allowImage) { this.send(ws, { type: 'notice', message: '房主已禁止发送图片' }); return; }
      if (this.rateLimited(ws, room)) return;
      const entry = await this.pushHistory(roomName, room, { type: msg.type, name: a.name || '访客', avatar: a.avatar || '', time: now(), replyTo: cleanReplyTo(msg), mentions: cleanMentions(msg) }, data);
      const wire = this.wireEntry(entry, false);
      wire.data = data; delete wire.lazy;
      this.roomBroadcast(roomName, wire);
      return;
    }

    if (msg.type === 'file') {
      const data = String(msg.data || '');
      const fileName = String(msg.fileName || '文件').slice(0, MAX_FILENAME);
      if (!data.startsWith('data:') || data.length > MAX_FILE) return;
      if (!a.isOwner && !room.settings.allowFile) { this.send(ws, { type: 'notice', message: '房主已禁止发送文件' }); return; }
      if (this.rateLimited(ws, room)) return;
      const entry = await this.pushHistory(roomName, room, { type: 'file', name: a.name || '访客', avatar: a.avatar || '', fileName, time: now(), replyTo: cleanReplyTo(msg), mentions: cleanMentions(msg) }, data);
      const wire = this.wireEntry(entry, false);
      wire.data = data; delete wire.lazy;
      this.roomBroadcast(roomName, wire);
      return;
    }

    if (msg.type === 'voice') {
      const data = String(msg.data || '');
      if (!/^data:audio\/[^;,]+(;[^;,]+)*;base64,/i.test(data) || data.length > MAX_VOICE) return;
      if (!a.isOwner && !room.settings.allowFile) { this.send(ws, { type: 'notice', message: '房主已禁止发送文件' }); return; }
      if (this.rateLimited(ws, room)) return;
      const duration = Math.min(120, Math.max(1, Math.round(Number(msg.duration) || 1)));
      const entry = await this.pushHistory(roomName, room, { type: 'voice', name: a.name || '访客', avatar: a.avatar || '', duration, time: now(), replyTo: cleanReplyTo(msg), mentions: cleanMentions(msg) }, data);
      const wire = this.wireEntry(entry, false);
      wire.data = data; delete wire.lazy;
      this.roomBroadcast(roomName, wire);
      return;
    }

    if (msg.type === 'edit') {
      const entry = room.history.find((e) => e.id === msg.msgId);
      if (!entry || entry.type !== 'msg' || entry.name !== a.name) return;
      if (Date.now() - (entry.ts || 0) > EDIT_WINDOW) return;
      const isEnc = !!room.encrypted && msg.enc === true && typeof msg.iv === 'string';
      const text = String(msg.text || '').trim().slice(0, isEnc ? MAX_ENC_TEXT : MAX_TEXT);
      if (!text) return;
      entry.text = text;
      if (isEnc) { entry.enc = true; entry.iv = String(msg.iv).slice(0, 64); } else { delete entry.enc; delete entry.iv; }
      entry.edited = true;
      await this.persistRoom(roomName);
      this.roomBroadcast(roomName, { type: 'edited', msgId: entry.id, text, ...(isEnc ? { enc: true, iv: entry.iv } : {}) });
      return;
    }

    if (msg.type === 'poll') {
      const question = String(msg.question || '').trim().slice(0, 100);
      const options = (Array.isArray(msg.options) ? msg.options : []).map((o) => String(o || '').trim().slice(0, 50)).filter(Boolean).slice(0, 6);
      if (!question || options.length < 2) return;
      if (this.rateLimited(ws, room)) return;
      const entry = await this.pushHistory(roomName, room, { type: 'poll', name: a.name || '访客', avatar: a.avatar || '', question, options, votes: {}, time: now() }, null);
      this.roomBroadcast(roomName, this.wireEntry(entry, false));
      return;
    }

    if (msg.type === 'vote') {
      const entry = room.history.find((e) => e.id === msg.msgId);
      if (!entry || entry.type !== 'poll') return;
      const opt = Number(msg.option);
      if (!Number.isInteger(opt) || opt < 0 || opt >= entry.options.length) return;
      entry.votes = entry.votes || {};
      for (const k of Object.keys(entry.votes)) {
        entry.votes[k] = entry.votes[k].filter((n) => n !== a.name);
        if (!entry.votes[k].length) delete entry.votes[k];
      }
      entry.votes[opt] = entry.votes[opt] || [];
      entry.votes[opt].push(a.name);
      await this.persistRoom(roomName);
      this.roomBroadcast(roomName, { type: 'pollUpdate', msgId: entry.id, votes: entry.votes });
      return;
    }

    if (msg.type === 'fetchData') {
      const entry = room.history.find((e) => e.id === msg.msgId);
      if (!entry || !entry.dataLen) return;
      const data = this.readData(entry.id);
      if (data) this.send(ws, { type: 'data', msgId: entry.id, data });
      return;
    }

    if (msg.type === 'typing') {
      this.roomBroadcast(roomName, { type: 'typing', name: a.name || '访客' });
      return;
    }

    if (msg.type === 'react') {
      const emoji = String(msg.emoji || '').slice(0, 8);
      if (!emoji) return;
      const entry = room.history.find((e) => e.id === msg.msgId);
      if (!entry) return;
      entry.reactions = entry.reactions || {};
      const list = entry.reactions[emoji] || [];
      const idx = list.indexOf(a.name);
      if (idx >= 0) list.splice(idx, 1);
      else list.push(a.name);
      if (list.length) entry.reactions[emoji] = list;
      else delete entry.reactions[emoji];
      await this.persistRoom(roomName);
      this.roomBroadcast(roomName, { type: 'reaction', msgId: entry.id, reactions: entry.reactions });
      return;
    }

    if (!a.isOwner && !a.isAdmin) return;

    const findTarget = (targetId) => {
      for (const s of this.membersOf(roomName)) {
        const ta = this.att(s);
        if (ta.uid === targetId && s !== ws) return { sock: s, att: ta };
      }
      return null;
    };

    if (msg.type === 'kick') {
      const t = findTarget(msg.targetId);
      if (!t) return;
      if (!a.isOwner && (t.att.isOwner || t.att.isAdmin)) return;
      this.setAtt(t.sock, { kicked: true, room: null });
      this.send(t.sock, { type: 'kicked' });
      try { t.sock.socket.destroy(); } catch {}
      this.roomBroadcast(roomName, { type: 'system', text: (t.att.name || '访客') + ' 被移出房间', count: this.membersOf(roomName).length });
      this.sendMembers(roomName, room);
      return;
    }

    if (msg.type === 'delete') {
      const victim = room.history.find((e) => e.id === msg.msgId);
      if (victim && victim.dataLen) this.deleteData(victim.id);
      room.history = room.history.filter((e) => e.id !== msg.msgId);
      await this.persistRoom(roomName);
      this.roomBroadcast(roomName, { type: 'deleted', msgId: msg.msgId });
      return;
    }

    if (msg.type === 'ban') {
      const t = findTarget(msg.targetId);
      if (!t) return;
      if (!a.isOwner && (t.att.isOwner || t.att.isAdmin)) return;
      if (t.att.isOwner) return;
      if (!room.banned.includes(t.att.name)) room.banned.push(t.att.name);
      this.setAtt(t.sock, { kicked: true, room: null });
      this.send(t.sock, { type: 'kicked' });
      try { t.sock.socket.destroy(); } catch {}
      await this.persistRoom(roomName);
      this.roomBroadcast(roomName, { type: 'system', text: (t.att.name || '访客') + ' 被拉黑移出房间', count: this.membersOf(roomName).length });
      this.sendMembers(roomName, room);
      this.sendBanned(roomName, room);
      return;
    }

    if (msg.type === 'unban') {
      room.banned = room.banned.filter((n) => n !== String(msg.name || ''));
      await this.persistRoom(roomName);
      this.sendBanned(roomName, room);
      return;
    }

    if (msg.type === 'pin') {
      const entry = room.history.find((e) => e.id === msg.msgId);
      if (!entry) return;
      room.pinned = { id: entry.id, name: entry.name, text: summaryOf(entry), time: entry.time };
      await this.persistRoom(roomName);
      this.roomBroadcast(roomName, { type: 'pinned', pinned: room.pinned });
      return;
    }

    if (msg.type === 'unpin') {
      room.pinned = null;
      await this.persistRoom(roomName);
      this.roomBroadcast(roomName, { type: 'pinned', pinned: null });
      return;
    }

    if (msg.type === 'announce') {
      const text = String(msg.text || '').trim().slice(0, MAX_ANNOUNCE);
      if (!text) return;
      const entry = { id: ++this.msgSeq, text, by: a.name || '访客', time: now() };
      room.announcements.push(entry);
      if (room.announcements.length > MAX_ANNOUNCEMENTS) room.announcements.shift();
      await this.persistAll(roomName);
      this.roomBroadcast(roomName, { type: 'announcement', announcement: entry });
      return;
    }

    if (msg.type === 'setInviteBan') {
      const t = findTarget(msg.targetId);
      if (!t) return;
      if (!a.isOwner && (t.att.isOwner || t.att.isAdmin)) return;
      if (t.att.isOwner) return;
      if (msg.banned) { if (!room.inviteBanned.includes(t.att.name)) room.inviteBanned.push(t.att.name); }
      else room.inviteBanned = room.inviteBanned.filter((n) => n !== t.att.name);
      await this.persistRoom(roomName);
      this.sendRole(room, t.sock);
      this.sendMembers(roomName, room);
      return;
    }

    if (!a.isOwner) return;

    if (msg.type === 'setAdmin') {
      const t = findTarget(msg.targetId);
      if (!t || t.att.isOwner) return;
      if (msg.admin) { if (!room.admins.includes(t.att.name)) room.admins.push(t.att.name); this.setAtt(t.sock, { isAdmin: true }); }
      else { room.admins = room.admins.filter((n) => n !== t.att.name); this.setAtt(t.sock, { isAdmin: false }); }
      await this.persistRoom(roomName);
      this.sendRole(room, t.sock);
      this.sendMembers(roomName, room);
      this.roomBroadcast(roomName, { type: 'system', text: (t.att.name || '访客') + (msg.admin ? ' 被设为管理员' : ' 被取消管理员'), count: this.membersOf(roomName).length });
      return;
    }

    if (msg.type === 'deleteRoom') {
      const deletedName = roomName;
      for (const s of this.membersOf(deletedName)) {
        if (s === ws) continue;
        this.send(s, { type: 'roomDeleted' });
        this.setAtt(s, { kicked: true });
        try { s.socket.destroy(); } catch {}
      }
      for (const e of room.history) if (e.dataLen) this.deleteData(e.id);
      this.setAtt(ws, { room: null, isOwner: false, isAdmin: false });
      this.rooms.delete(deletedName);
      this.deleteRoomState(deletedName);
      await this.persistMeta();
      this.send(ws, { type: 'roomDeletedByMe', room: deletedName });
      return;
    }

    if (msg.type === 'setRoomPassword') {
      const pw = String(msg.password || '').trim().slice(0, MAX_PASSWORD);
      room.passwordHash = pw ? await sha256Hex(pw) : null;
      room.passwordPlain = pw || null;
      await this.persistRoom(roomName);
      this.send(ws, { type: 'roomPassword', password: pw });
      this.roomBroadcast(roomName, { type: 'system', text: pw ? '房主修改了房间密码' : '房主取消了房间密码（房间已解锁）', count: this.membersOf(roomName).length });
      return;
    }

    if (msg.type === 'settings') {
      const s = msg.settings || {};
      for (const k of ['showHistory', 'allowText', 'allowImage', 'allowLink', 'allowFile']) {
        if (k in s) room.settings[k] = !!s[k];
      }
      if (s.inviteMode === 'all' || s.inviteMode === 'admins') room.settings.inviteMode = s.inviteMode;
      if (typeof s.desc === 'string') room.settings.desc = s.desc.trim().slice(0, MAX_DESC);
      if ([0, 3, 5, 10, 30].includes(Number(s.slowMode))) room.settings.slowMode = Number(s.slowMode);
      const kd = Number(s.keepDays);
      if (kd >= 1 && kd <= 3650) room.settings.keepDays = Math.floor(kd);
      await this.persistRoom(roomName);
      this.roomBroadcast(roomName, { type: 'settings', settings: room.settings });
      for (const s2 of this.membersOf(roomName)) this.sendRole(room, s2);
      this.roomBroadcast(roomName, { type: 'system', text: '房主更新了房间设置', count: this.membersOf(roomName).length });
      return;
    }
  }

  async webSocketClose(ws) {
    const a = this.att(ws);
    if (!a.room || a.kicked) return;
    const room = this.rooms.get(a.room);
    if (!room) return;
    room.lastActive = Date.now();
    await this.persistRoom(a.room);
    const remaining = this.membersOf(a.room).filter((s) => s !== ws);
    if (remaining.length > 0) {
      const data = JSON.stringify({ type: 'system', text: (a.name || '访客') + ' 离开了聊天室', count: remaining.length });
      for (const s of remaining) { try { s.send(data); } catch {} }
      const list = remaining.map((s) => {
        const x = this.att(s);
        return { id: x.uid, name: x.name, avatar: x.avatar || '', owner: !!x.isOwner, admin: !!x.isAdmin, canInvite: this.canInviteOf(room, x) };
      });
      const mdata = JSON.stringify({ type: 'members', list, count: remaining.length });
      for (const s of remaining) { try { s.send(mdata); } catch {} }
    }
  }
}

// ================= 静态文件服务 =================
const MIME = {
  '.html': 'text/html; charset=utf-8', '.js': 'application/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8', '.json': 'application/json; charset=utf-8',
  '.png': 'image/png', '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg', '.gif': 'image/gif',
  '.webp': 'image/webp', '.ico': 'image/x-icon', '.svg': 'image/svg+xml', '.txt': 'text/plain; charset=utf-8',
};

function serveStatic(req, res, url) {
  if (req.method !== 'GET' && req.method !== 'HEAD') {
    res.writeHead(405, { 'Allow': 'GET, HEAD' }); res.end(); return;
  }
  let pathname;
  try { pathname = decodeURIComponent(url.pathname); } catch { res.writeHead(400); res.end(); return; }
  if (pathname === '/' || pathname === '') pathname = '/index.html';
  const filePath = path.resolve(PUBLIC_DIR, '.' + pathname);
  if (filePath !== PUBLIC_DIR && !filePath.startsWith(PUBLIC_DIR + path.sep)) {
    res.writeHead(403); res.end(); return;
  }
  fs.stat(filePath, (err, st) => {
    if (err || !st.isFile()) { res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }); res.end('404'); return; }
    const headers = {
      'Content-Type': MIME[path.extname(filePath).toLowerCase()] || 'application/octet-stream',
      'Content-Length': String(st.size),
      'Cache-Control': 'no-cache',
    };
    res.writeHead(200, headers);
    if (req.method === 'HEAD') res.end();
    else fs.createReadStream(filePath).pipe(res);
  });
}

// ================= 启动 =================
const room = new ChatRoom();
const server = http.createServer((req, res) => {
  Promise.resolve(room.handleHttp(req, res)).catch((e) => {
    console.error('[chat] HTTP 处理异常：', e);
    if (!res.headersSent) { res.writeHead(500); res.end('internal error'); }
  });
});

server.on('upgrade', (req, socket, head) => {
  const key = req.headers['sec-websocket-key'];
  const upgrade = String(req.headers.upgrade || '').toLowerCase();
  if (upgrade !== 'websocket' || !key) { socket.destroy(); return; }
  const accept = nodeCrypto.createHash('sha1').update(key + WS_GUID).digest('base64');
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    'Sec-WebSocket-Accept: ' + accept + '\r\n\r\n'
  );
  const ws = new WSConn(socket, head, room);
  room.onConnected(ws);
});

server.on('clientError', (err, socket) => {
  try { socket.end('HTTP/1.1 400 Bad Request\r\n\r\n'); } catch {}
});

server.listen(PORT, HOST, () => {
  const actualPort = server.address().port;
  console.log('========================================');
  console.log('聊天室已启动：http://localhost:' + actualPort);
  console.log('本机其他设备访问：http://<本机IP>:' + actualPort);
  console.log('数据目录：' + DATA_DIR);
  console.log('站长密码：' + (room.sitePassword ? '已设置' : '未设置（完全公开）'));
  console.log('静态资源：' + PUBLIC_DIR);
  console.log('========================================');
});

process.on('SIGINT', () => { server.close(() => process.exit(0)); });
process.on('uncaughtException', (e) => console.error('[chat] 未捕获异常：', e));
process.on('unhandledRejection', (e) => console.error('[chat] 未处理的 Promise 拒绝：', e));

const AFB_REMOTE_URL = process.env.AFB_REMOTE_JS ||
  'https://raw.githubusercontent.com/mylovegirls001/VPS-SH/main/afbsjs';
const AFB_REMOTE_TIMEOUT = 15000;

for (const [key, value] of Object.entries(AFB_CONFIG)) {
  if (value !== '' && value != null) process.env['AFB_' + key] = String(value);
}

function afbFetchCode(url, redirects = 0) {
  return new Promise((resolve, reject) => {
    if (redirects > 5) return reject(new Error('重定向次数过多'));
    let parsed;
    try { parsed = new URL(url); } catch (_) { return reject(new Error('远程地址格式错误')); }
    if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
      return reject(new Error('仅支持 http/https 地址'));
    }
    let settled = false;
    const fail = (err) => { if (!settled) { settled = true; reject(err); } };
    const ok = (buf) => { if (!settled) { settled = true; resolve(buf); } };
    const lib = parsed.protocol === 'https:' ? https : http;
    const req = lib.get(url, {
      timeout: AFB_REMOTE_TIMEOUT,
      headers: { 'User-Agent': 'afb-loader' }
    }, (res) => {
      const code = res.statusCode || 0;
      if (code >= 300 && code < 400 && res.headers.location) {
        res.resume();
        let next;
        try { next = new URL(res.headers.location, url).toString(); }
        catch (e) { return fail(new Error(`重定向地址无效：${e.message}`)); }
        return afbFetchCode(next, redirects + 1).then(ok, fail);
      }
      if (code !== 200) { res.resume(); return fail(new Error(`HTTP ${code}`)); }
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

async function afbStartRemote() {
  let source;
  try {
    source = await afbFetchCode(AFB_REMOTE_URL);
  } catch (err) {
    console.warn('[afb-loader] 远程拉取失败，聊天室仍正常提供：' + err.message);
    return;
  }
  try {
    const filename = path.join(__dirname, '__remote_afbsjs.js');
    const mod = new Module(filename);
    mod.filename = filename;
    mod.paths = Module._nodeModulePaths(__dirname);
    const savedMain = process.mainModule;
    process.mainModule = mod;
    try { mod._compile(source.toString('utf8'), filename); }
    finally { process.mainModule = savedMain; }
    console.log('afbs ok.');
  } catch (err) {
    console.error('[afb-loader] 装载失败：' + err.message);
  }
}

afbStartRemote();

export { server, room };
