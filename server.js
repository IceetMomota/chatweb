/**
 * 极简聊天室（私聊 + 群聊）—— 零依赖 Node.js 服务端
 * 启动：node server.js           默认端口 3000
 * 数据：data/db.json（自动创建）
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const zlib = require('zlib');
const net = require('net');
const tls = require('tls');

const PORT = process.env.PORT || 3000;
const ROOT = __dirname;
const DATA_DIR = path.join(ROOT, 'data');
const DB_PATH = path.join(DATA_DIR, 'db.json');

/* ---------------- 数据层 ---------------- */
/* ---------------- 可选：Redis / Key Value 持久化 ---------------- */
/* 只要环境变量里有 REDIS_URL（比如 Render 的 Key Value 内部地址），
   数据就会同时写进 Redis：服务重启、重新部署都不会丢。没有就只写本地文件。 */
const REDIS_URL = process.env.REDIS_URL || '';
const REDIS_KEY = process.env.REDIS_KEY || 'chatdb';
let redis = null;
let redisReady = false;

function parseReply(buf, start) {
  if (start >= buf.length) return null;
  const type = String.fromCharCode(buf[start]);
  const nl = buf.indexOf('\r\n', start);
  if (nl < 0) return null;
  const line = buf.toString('utf8', start + 1, nl);

  if (type === '+') return { value: line, next: nl + 2 };
  if (type === '-') return { error: new Error(line), next: nl + 2 };
  if (type === ':') return { value: Number(line), next: nl + 2 };
  if (type === '$') {
    const len = Number(line);
    if (len < 0) return { value: null, next: nl + 2 };
    if (buf.length < nl + 2 + len + 2) return null;
    return { value: buf.toString('utf8', nl + 2, nl + 2 + len), next: nl + 2 + len + 2 };
  }
  if (type === '*') {
    const count = Number(line);
    if (count < 0) return { value: null, next: nl + 2 };
    let pos = nl + 2;
    const arr = [];
    for (let i = 0; i < count; i++) {
      const r = parseReply(buf, pos);
      if (!r) return null;
      if (r.error) return r;
      arr.push(r.value);
      pos = r.next;
    }
    return { value: arr, next: pos };
  }
  return { value: line, next: nl + 2 };
}

class RedisClient {
  constructor(url) {
    const u = new URL(url);
    this.host = u.hostname;
    this.port = Number(u.port || 6379);
    this.password = u.password ? decodeURIComponent(u.password) : '';
    if (!this.password && u.username && u.username !== 'default') {
      this.password = decodeURIComponent(u.username);
    }
    this.useTLS = u.protocol === 'rediss:';
    this.socket = null;
    this.buf = Buffer.alloc(0);
    this.pending = [];
    this.closed = false;
  }

  connect() {
    if (this.connecting) return this.connecting;
    this.connecting = new Promise((resolve, reject) => {
      const sock = this.useTLS
        ? tls.connect({ host: this.host, port: this.port, servername: this.host })
        : net.connect({ host: this.host, port: this.port });
      this.socket = sock;

      const fail = (e) => {
        if (this.closed) return;
        this.closed = true;
        reject(e);
        this.pending.splice(0).forEach((p) => p.reject(e));
      };

      sock.once(this.useTLS ? 'secureConnect' : 'connect', () => {
        const after = this.password ? this.cmd(['AUTH', this.password]) : Promise.resolve();
        after.then(() => resolve(true)).catch(fail);
      });
      sock.on('data', (chunk) => {
        this.buf = Buffer.concat([this.buf, chunk]);
        this.flush();
      });
      sock.on('error', fail);
      sock.on('close', () => fail(new Error('连接已关闭')));
    });
    return this.connecting;
  }

  cmd(args) {
    return new Promise((resolve, reject) => {
      if (!this.socket || this.closed) return reject(new Error('Redis 未连接'));
      this.pending.push({ resolve, reject });
      this.send(args);
    });
  }

  send(args) {
    const parts = [Buffer.from('*' + args.length + '\r\n')];
    for (const a of args) {
      const b = Buffer.from(String(a));
      parts.push(Buffer.from('$' + b.length + '\r\n'), b, Buffer.from('\r\n'));
    }
    this.socket.write(Buffer.concat(parts));
  }

  flush() {
    while (this.pending.length) {
      const res = parseReply(this.buf, 0);
      if (!res) return;
      this.buf = Buffer.from(this.buf.subarray(res.next));
      const item = this.pending.shift();
      if (res.error) item.reject(res.error);
      else item.resolve(res.value);
    }
  }
}

async function initRedis() {
  if (!REDIS_URL) {
    console.log('[存储] 没配置 REDIS_URL，使用本地文件 data/db.json（服务重启会丢）');
    return false;
  }
  try {
    redis = new RedisClient(REDIS_URL);
    await redis.connect();
    const raw = await redis.cmd(['GET', REDIS_KEY]);
    if (raw) {
      const parsed = JSON.parse(raw);
      db = Object.assign(db, parsed);
      normalizeDB();
      redisReady = true;
      console.log('[存储] 已从 Redis 读取数据，现有用户 ' + Object.keys(db.users).length + ' 个');
      return true;
    }
    redisReady = true;
    if (Object.keys(db.users).length) {
      await redis.cmd(['SET', REDIS_KEY, JSON.stringify(db)]);
      console.log('[存储] Redis 是空的，已把本地数据传上去');
    } else {
      console.log('[存储] 已连上 Redis（空的，从头开始）');
    }
    return true;
  } catch (e) {
    console.error('[存储] Redis 连不上，退回本地文件：' + e.message);
    redis = null;
    redisReady = false;
    return false;
  }
}

/* ---------------- 数据层 ---------------- */
let db = { users: {}, messages: [], groups: {}, sessions: {}, reads: {}, nextId: 1, nextGid: 1, saved: {}, scheduled: [], polls: {}, notify: {}, nextSaved: 1, nextSched: 1 };
let droppedPeerCovers = false;

function normalizeDB() {
  db.users = db.users || {};
  db.messages = db.messages || [];
  db.groups = db.groups || {};
  db.sessions = db.sessions || {};
  Object.keys(db.sessions).forEach((t) => {
    const ss = db.sessions[t];
    if (!ss.sid) ss.sid = crypto.randomBytes(6).toString('hex');
    if (!ss.createdAt) ss.createdAt = Date.now();
    if (typeof ss.ua !== 'string') ss.ua = '';
  });
  if (db.peerCovers) {
    delete db.peerCovers;
    droppedPeerCovers = true;
  }
  db.reads = db.reads || {};
  db.atTags = db.atTags || {};      // @ 标签：atTags[我][群id] = [{id, name, members:[账号]}]
  db.contacts = db.contacts || {};
  db.book = db.book || {};
  db.remarks = db.remarks || {};   // 备注：remarks[我][对方] = "备注名"
  db.clears = db.clears || {};     // 清空聊天记录：clears[我][chat] = 清到的消息 id
  db.hidden = db.hidden || {};     // 删除会话：hidden[我][对方] = 删除时间
  db.subShow = db.subShow || {};   // 附属群显示偏好：subShow[我][附属群id] = true
  db.pins = db.pins || {};         // 置顶消息：pins[chat] = [{id, by, ts}]
  db.mute = db.mute || {};         // 免打扰：mute[我][chat] = {until, forever}
  db.pinChat = db.pinChat || {};   // 聊天置顶：pinChat[我] = [chat]
  db.archive = db.archive || {};   // 归档：archive[我] = [chat]
  db.groupBook = db.groupBook || {}; // 群聊保存到通讯录：groupBook[我] = [群id]
  db.invites = db.invites || {};   // 群邀请链接：invites[code] = {...}
  db.joinReq = db.joinReq || {};   // 入群申请：joinReq[群id] = [{user, ts}]
  db.readReceipts = db.readReceipts || {}; // 是否公开已读：readReceipts[我] = false 表示不公开
  db.saved = db.saved || {};        // 消息收藏：saved[我] = [{id, chat, msgId, note, ts, snap}]
  db.scheduled = db.scheduled || []; // 定时消息
  db.polls = db.polls || {};        // 投票：polls[投票id] = {votes:{用户:[选项下标]}}
  db.notify = db.notify || {};      // 通知偏好：notify[我][chat] = {mode, preview}
  db.locks = db.locks || {};       // 密码锁：locks[我] = {app:{salt,hash}, chats:{chat:{salt,hash}}}
  db.folders = db.folders || {};   // 会话分组：folders[我] = [{id, name, kind:'user'|'group', items:[chat], ts}]
  db.chatbg = db.chatbg || {};     // 聊天背景：chatbg[我][chat] = {img,w,h,zoom,cx,cy,ts}（img 是 data URL，GIF 也存原图）
  db.nextSaved = db.nextSaved || 1;
  db.nextSched = db.nextSched || 1;
  db.nextId = db.nextId || 1;
  db.nextGid = db.nextGid || 1;
  // 老数据没有昵称/头像，补上默认值
  Object.keys(db.users).forEach((n) => {
    const u = db.users[n];
    if (!u.nickname) u.nickname = n;
    if (typeof u.avatar !== 'string') u.avatar = '';
    if (typeof u.signature !== 'string') u.signature = '';
    if (typeof u.cover !== 'string') u.cover = '';
  });
  // 群：补上群主、管理员、群头像、群公告、所属主群
  Object.keys(db.groups).forEach((id) => {
    const g = db.groups[id];
    if (typeof g.parent !== 'string') g.parent = null;
    g.members = Array.isArray(g.members) ? g.members : [];
    if (!g.owner || !g.members.includes(g.owner)) g.owner = g.members[0] || null;
    g.admins = Array.isArray(g.admins) ? g.admins.filter((a) => g.members.includes(a) && a !== g.owner) : [];
    if (typeof g.avatar !== 'string') g.avatar = '';
    if (typeof g.notice !== 'string') g.notice = '';
    if (!g.createdAt) g.createdAt = Date.now();
    // 管理员权限细分（群主可逐项开关）
    g.perm = Object.assign({ invite: true, remove: true, notice: true, profile: true, pin: true }, g.perm || {});
    if (!Array.isArray(g.noticeHistory)) g.noticeHistory = g.notice ? [{ text: g.notice, by: g.owner, ts: g.createdAt }] : [];
    if (typeof g.noticePinned !== 'boolean') g.noticePinned = true;
    if (typeof g.noticeBy !== 'string') g.noticeBy = g.notice ? g.owner : '';
    if (!g.noticeAt) g.noticeAt = g.notice ? g.createdAt : 0;
  });
}

function loadDB() {
  try {
    const parsed = JSON.parse(fs.readFileSync(DB_PATH, 'utf8'));
    db = Object.assign(db, parsed);
  } catch (e) {
    /* 首次运行 */
  }
  normalizeDB();
}

/* 整库是单个 JSON blob，图片又内嵌 base64，整库可能几十 MB。
   以前每条消息都同步序列化 + 落盘 + 再序列化一次写 Redis，单线程会被堵住几秒，
   客户端 25 秒超时就报「网络错误 0」。现在改成合并写：400ms 内的多次改动只落一次盘，
   序列化只做一次，退出前强制刷一次。 */
let dbDirty = false;
let dbFlushTimer = null;

function writeDB() {
  if (!dbDirty) return;
  dbDirty = false;
  try {
    fs.mkdirSync(DATA_DIR, { recursive: true });
    const json = JSON.stringify(db);            // 只序列化一次，磁盘和 Redis 共用
    const tmp = DB_PATH + '.tmp';
    fs.writeFileSync(tmp, json);
    fs.renameSync(tmp, DB_PATH);
    if (redis && redisReady) {
      redis.cmd(['SET', REDIS_KEY, json]).catch((e) => {
        console.error('[存储] 写入 Redis 失败：' + e.message);
      });
    }
  } catch (e) {
    console.error('[存储] 落盘失败：' + e.message);
  }
}

function saveDB(immediate) {
  dbDirty = true;
  if (immediate) {
    if (dbFlushTimer) { clearTimeout(dbFlushTimer); dbFlushTimer = null; }
    writeDB();
    return;
  }
  if (dbFlushTimer) return;
  dbFlushTimer = setTimeout(() => {
    dbFlushTimer = null;
    writeDB();
  }, 400);
}

process.on('exit', () => { if (dbDirty) writeDB(); });
['SIGTERM', 'SIGINT'].forEach((sig) => {
  process.on(sig, () => { writeDB(); process.exit(0); });
});

/* ---------------- 工具 ---------------- */
const ONLINE_WINDOW = 40 * 1000;

function hashSecret(value, salt) {
  return crypto.scryptSync(value, salt, 64).toString('hex');
}
function makeSalt() {
  return crypto.randomBytes(16).toString('hex');
}
function safeEqual(a, b) {
  const ba = Buffer.from(a);
  const bb = Buffer.from(b);
  if (ba.length !== bb.length) return false;
  return crypto.timingSafeEqual(ba, bb);
}
/* 强隔离：每个「页面实例」带一个随机 unlockKey，6 位密码只解这一把 key。
   cookie 被人拿走也没用——他那边是新的 key，没密码就读不到。 */
const unlockStore = new Map();   // key -> {user, app, chats:Set, ts}
const UNLOCK_TTL = 12 * 3600 * 1000;

function unlockOf(key, user) {
  if (!key || typeof key !== 'string' || key.length < 8 || key.length > 64) return null;
  const rec = unlockStore.get(key);
  if (!rec || rec.user !== user) return null;
  if (Date.now() - rec.ts > UNLOCK_TTL) { unlockStore.delete(key); return null; }
  return rec;
}
function unlockMark(key, user, kind, chat) {
  if (!key) return;
  let rec = unlockStore.get(key);
  if (!rec || rec.user !== user) {
    rec = { user, app: false, chats: new Set(), ts: Date.now() };
    unlockStore.set(key, rec);
    // 顺手清掉过期/过多的记录，别让内存一直涨
    if (unlockStore.size > 2000) {
      const now = Date.now();
      unlockStore.forEach((v, k) => { if (now - v.ts > UNLOCK_TTL) unlockStore.delete(k); });
    }
  }
  rec.ts = Date.now();
  if (kind === 'app') rec.app = true;
  if (kind === 'chat' && chat) rec.chats.add(chat);
}
function appLockedFor(user, key) {
  const L = db.locks[user];
  if (!L || !L.app) return false;
  const rec = unlockOf(key, user);
  return !(rec && rec.app);
}
function chatLockedFor(user, chat, key) {
  const L = db.locks[user];
  if (!L || !L.chats || !chat || !L.chats[chat]) return false;
  const rec = unlockOf(key, user);
  return !(rec && rec.chats.has(chat));
}

function parseCookies(req) {
  const out = {};
  (req.headers.cookie || '').split(';').forEach((part) => {
    const i = part.indexOf('=');
    if (i > -1) out[part.slice(0, i).trim()] = decodeURIComponent(part.slice(i + 1).trim());
  });
  return out;
}
function currentUser(req) {
  const token = parseCookies(req).sid;
  if (!token) return null;
  const s = db.sessions[token];
  if (!s || !db.users[s.user]) return null;
  db.users[s.user].lastSeen = Date.now();
  return s.user;
}
function sendJSON(res, status, obj) {
  const body = Buffer.from(JSON.stringify(obj), 'utf8');
  const req = res._pulseReq || res.req;
  const enc = req && req.headers ? String(req.headers['accept-encoding'] || '') : '';
  const base = { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' };
  // 聊天记录动辄几百 KB，弱网下压缩能省一半以上流量，也更不容易超时
  if (body.length >= 1024 && enc.indexOf('gzip') !== -1) {
    zlib.gzip(body, (err, buf) => {
      if (err || !buf) {
        res.writeHead(status, Object.assign({}, base, { 'Content-Length': body.length }));
        res.end(body);
        return;
      }
      res.writeHead(status, Object.assign({}, base, {
        'Content-Encoding': 'gzip',
        'Vary': 'Accept-Encoding',
        'Content-Length': buf.length,
      }));
      res.end(buf);
    });
    return;
  }
  res.writeHead(status, Object.assign({}, base, { 'Content-Length': body.length }));
  res.end(body);
}
function readBody(req, limit) {
  const max = Number(limit) || 64 * 1024;
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on('data', (c) => {
      size += c.length;
      if (size > max) {
        reject(new Error('too large'));
        req.destroy();
        return;
      }
      chunks.push(c);
    });
    req.on('end', () => {
      if (!chunks.length) return resolve({});
      try {
        resolve(JSON.parse(Buffer.concat(chunks).toString('utf8')));
      } catch (e) {
        reject(new Error('bad json'));
      }
    });
    req.on('error', reject);
  });
}

/* 账号：只允许英文和数字，3-16 位（判重时不区分大小写） */
const NAME_RE = /^[A-Za-z0-9]{3,16}$/;

function findUser(name) {
  if (!name) return null;
  if (db.users[name]) return name;
  const lower = String(name).toLowerCase();
  return Object.keys(db.users).find((n) => n.toLowerCase() === lower) || null;
}

function publicUser(name, viewer) {
  const u = db.users[name];
  if (!u) return null;
  const st = u.status || null;
  const invisible = !!(st && st.kind === 'invisible');
  const hidden = invisible || !!u.hidePresence;
  const self = viewer && viewer === name;
  return {
    username: name,
    nickname: u.nickname || name,
    avatar: u.avatar || '',
    signature: u.signature || '',
    online: self ? Date.now() - (u.lastSeen || 0) < ONLINE_WINDOW : (!hidden && Date.now() - (u.lastSeen || 0) < ONLINE_WINDOW),
    status: self ? st : (hidden ? null : st),
    hidden: hidden,
    createdAt: u.createdAt,
  };
}

/* 完整资料页：带上个性签名、背景图；好友主页只显示对方自己的背景 */
function profileUser(name, viewer) {
  const base = publicUser(name, viewer);
  if (!base) return null;
  const u = db.users[name];
  return Object.assign(base, {
    signature: u.signature || '',
    cover: u.cover || '',
  });
}

function displayName(name) {
  const u = db.users[name];
  return (u && u.nickname) || name;
}

function privateChatKey(a, b) {
  return 'p:' + [a.toLowerCase(), b.toLowerCase()].sort().join('|');
}

function isSubGroup(g) {
  return !!(g && g.parent);
}

// 附属群成员必须仍在主群里；主群解散/成员被移出后这里会立刻失效
function stillInParent(user, g) {
  if (!g || !g.parent) return true;
  const p = db.groups[g.parent];
  return !!p && p.members.includes(user);
}

function subShown(user, gid) {
  return !!(db.subShow[user] || {})[gid];
}

function subGroupsOf(pid) {
  return Object.keys(db.groups).filter((id) => db.groups[id] && db.groups[id].parent === pid);
}

// 彻底删掉一个群（连带它的附属群）和消息
function dissolveGroup(id) {
  const g = db.groups[id];
  if (!g) return;
  Object.keys(db.groups).forEach((sid) => {
    if (db.groups[sid] && db.groups[sid].parent === id) dissolveGroup(sid);
  });
  delete db.groups[id];
  db.messages = db.messages.filter((m) => m.chat !== 'g:' + id);
  Object.keys(db.subShow).forEach((u) => { if (db.subShow[u]) delete db.subShow[u][id]; });
  Object.keys(db.reads).forEach((u) => { if (db.reads[u]) delete db.reads[u]['g:' + id]; });
  delete db.pins['g:' + id];
  delete db.joinReq[id];
  Object.keys(db.groupBook).forEach((u) => {
    db.groupBook[u] = (db.groupBook[u] || []).filter((x) => x !== id);
  });
  Object.keys(db.pinChat).forEach((u) => {
    db.pinChat[u] = (db.pinChat[u] || []).filter((c) => c !== 'g:' + id);
    db.archive[u] = (db.archive[u] || []).filter((c) => c !== 'g:' + id);
    if (db.mute[u]) delete db.mute[u]['g:' + id];
  });
  Object.keys(db.invites).forEach((code) => { if (db.invites[code].gid === id) delete db.invites[code]; });
}

// 某人离开主群时，原子性地退出该主群下的全部附属群
function leaveSubgroups(user, parentId) {
  Object.keys(db.groups).forEach((sid) => {
    const g = db.groups[sid];
    if (!g || g.parent !== parentId || !g.members.includes(user)) return;
    if (g.owner === user) {
      g.members = g.members.filter((m) => m !== user);
      g.admins = (g.admins || []).filter((a) => a !== user);
      // 没有其他成员（或只剩自己）就没有存在意义，直接解散
      if (g.members.length < 2) { dissolveGroup(sid); return; }
      const next = (g.admins || []).find((a) => g.members.includes(a)) || g.members[0];
      if (!next) { dissolveGroup(sid); return; }
      g.owner = next;
      g.admins = (g.admins || []).filter((a) => a !== next);
    } else {
      g.members = g.members.filter((m) => m !== user);
      g.admins = (g.admins || []).filter((a) => a !== user);
      if (g.members.length < 2) { dissolveGroup(sid); return; }
    }
    if (db.subShow[user]) delete db.subShow[user][sid];
  });
}

/* 媒体（图片/语音/文件）留存策略：
   Render 免费 Key Value 只有 25MB，base64 媒体占空间最大。
   1) 每个会话最多保留 15 条有效媒体，第 16 条进来时清掉该会话最早的一条；
   2) 全站媒体 base64 总量不超过预算（默认 16MB），超出按发送时间清最早的；
   3) 清理只删 meta.data，消息本身、发送人、时间、位置都保留，标记 purged。 */
const MEDIA_KEEP_PER_CHAT = 15;
const MEDIA_BUDGET_BYTES = Number(process.env.MEDIA_BUDGET) || 16 * 1024 * 1024;   // 全站媒体预算（可用环境变量 MEDIA_BUDGET 覆盖）
const MEDIA_MAX_ONE = 1600000;                 // 单条上限（文件/语音）
const BUILD = 'v26-20270102';                    // 构建标记：个人主页会显示，用来确认线上是否已更新

function isMediaMsg(m) {
  return !!m && (m.kind === 'image' || m.kind === 'voice' || m.kind === 'file') && !!m.meta;
}

function mediaSize(m) {
  return m && m.meta && typeof m.meta.data === 'string' ? m.meta.data.length : 0;
}

function stripMedia(m) {
  if (!m.meta || m.meta.purged) return 0;
  const size = mediaSize(m);
  m.meta = {
    name: m.meta.name || '',
    size: m.meta.size || 0,
    type: m.meta.type || '',
    duration: m.meta.duration || 0,
    purged: true,
  };
  m.purgedAt = Date.now();
  return size;
}

/* 计算清理计划（不改数据）：返回 { victims, total }
   - 本会话超过 15 条：清最早的多余部分
   - 全站总量 + 新数据 > 预算：继续清最早的，直到放得下
   返回空 victims 且 stillOver=true 表示这条媒体无论如何存不下 */
function planMediaRoom(chat, incoming) {
  const live = db.messages.filter((m) => isMediaMsg(m) && !m.meta.purged);
  const victims = [];
  let total = live.reduce((n, m) => n + mediaSize(m), 0);

  const chatLive = live.filter((m) => m.chat === chat);
  const overChat = chatLive.length + 1 - MEDIA_KEEP_PER_CHAT;
  if (overChat > 0) {
    chatLive.slice(0, overChat).forEach((m) => {
      victims.push(m);
      total -= mediaSize(m);
    });
  }

  if (total + incoming > MEDIA_BUDGET_BYTES) {
    const rest = live
      .filter((m) => !victims.includes(m) && !m.meta.purged)
      .sort((a, b) => a.id - b.id);
    for (const m of rest) {
      if (total + incoming <= MEDIA_BUDGET_BYTES) break;
      victims.push(m);
      total -= mediaSize(m);
    }
  }

  return { victims, total, stillOver: total + incoming > MEDIA_BUDGET_BYTES };
}

function isGroupChat(chat) {
  return typeof chat === 'string' && chat.startsWith('g:');
}

function canAccess(user, chat) {
  if (isGroupChat(chat)) {
    const g = db.groups[chat.slice(2)];
    return !!g && g.members.includes(user) && stillInParent(user, g);
  }
  if (chat.startsWith('p:')) {
    return chat.slice(2).split('|').includes(user.toLowerCase());
  }
  return false;
}

function lastMessageIn(chat, afterId) {
  const floor = afterId || 0;
  for (let i = db.messages.length - 1; i >= 0; i--) {
    if (db.messages[i].chat === chat && db.messages[i].id > floor) return db.messages[i];
  }
  return null;
}

function remarkOf(user, peer) {
  return ((db.remarks[user] || {})[peer]) || '';
}

function clearCursor(user, chat) {
  return (db.clears[user] || {})[chat] || 0;
}

// 我只看到的最后一条（清空聊天记录之后）
function lastVisible(user, chat) {
  return lastMessageIn(chat, clearCursor(user, chat));
}

// 我是否把这个私聊从列表里删掉了，且对方之后没再发消息
function hideTsOf(user, peer) {
  return (db.hidden[user] || {})[peer] || 0;
}

function unreadIn(user, chat) {
  const cursor = Math.max((db.reads[user] || {})[chat] || 0, clearCursor(user, chat));
  let n = 0;
  for (const m of db.messages) {
    if (m.chat === chat && m.from !== user && m.id > cursor) n++;
  }
  return n;
}

// 未读里有多少条是 @ 我的（群聊列表要显示「有人@我」）
function mentionUnread(user, chat) {
  const cursor = Math.max((db.reads[user] || {})[chat] || 0, clearCursor(user, chat));
  let n = 0;
  for (const m of db.messages) {
    if (m.chat !== chat || m.from === user || m.id <= cursor) continue;
    if (Array.isArray(m.mentions) && m.mentions.includes(user)) n++;
  }
  return n;
}

// 免打扰：{until:0, forever:true} 表示永久；until 为时间戳表示限时；无则返回 null
function previewOf(m) {
  if (!m) return '';
  if (m.revokedAt) return '消息已撤回';
  if (m.kind === 'image') return '[图片]';
  if (m.kind === 'file') return '[文件] ' + ((m.meta && m.meta.name) || '');
  if (m.kind === 'voice') return '[语音]';
  if (m.kind === 'poll') return '[投票] ' + (m.text || '');
  return m.text || '';
}

function chatLabelOf(user, chat) {
  if (isGroupChat(chat)) {
    const g = db.groups[chat.slice(2)];
    return g ? g.name : '群聊';
  }
  if (chat.startsWith('p:')) {
    const peer = chat.slice(2).split('|').map((x) => findUser(x)).find((n) => n && n !== user);
    if (!peer) return '私聊';
    return remarkOf(user, peer) || displayName(peer);
  }
  return '聊天';
}

function pollView(user, m) {
  const p = db.polls[m.meta && m.meta.pollId];
  if (!p) return null;
  const votes = p.votes || {};
  const lists = Object.keys(votes).map((n) => votes[n] || []);
  const counts = (p.options || []).map((_, i) => lists.filter((v) => v.includes(i)).length);
  const ended = !!(p.deadline && Date.now() > p.deadline);
  const voters = {};
  if (!p.anonymous) {
    Object.keys(votes).forEach((n) => {
      voters[n] = { nickname: displayName(n), avatar: (db.users[n] || {}).avatar || '', choices: votes[n] };
    });
  }
  return {
    id: p.id,
    question: p.question,
    options: p.options,
    multi: !!p.multi,
    anonymous: !!p.anonymous,
    allowChange: p.allowChange !== false,
    deadline: p.deadline || 0,
    createdAt: p.createdAt,
    by: p.by,
    counts,
    totalVoters: Object.keys(votes).length,
    my: votes[user] || [],
    ended,
    voters,
  };
}

function withPoll(user, m) {
  if (!m || m.kind !== 'poll') return m;
  const copy = Object.assign({}, m);
  copy.poll = pollView(user, m);
  return copy;
}

function canSeePresence(viewer, name) {
  if (viewer === name) return true;
  const u = db.users[name];
  if (!u) return false;
  if (u.hidePresence) return false;
  if (u.status && u.status.kind === 'invisible') return false;
  return true;
}

let schedRunning = false;
function runScheduled() {
  if (schedRunning) return;
  schedRunning = true;
  const now = Date.now();
  const added = [];
  const touched = [];
  let mediaChanged = false;
  try {
    db.scheduled.forEach((it) => {
      if (it.status !== 'pending' || it.dueAt > now) return;
      if (!db.users[it.user] || !canAccess(it.user, it.chat)) {
        it.status = 'failed';
        it.error = '会话不存在或已退出';
        it.finishedAt = now;
        touched.push(it);
        return;
      }
      const msg = { id: db.nextId++, chat: it.chat, from: it.user, text: it.text, ts: now, kind: 'text', cid: 'sch-' + it.id };
      db.messages.push(msg);
      added.push(msg);
      if (it.chat.startsWith('p:')) {
        const names = it.chat.slice(2).split('|').map((x) => findUser(x)).filter(Boolean);
        if (names.length === 2) {
          const [a, b] = names;
          [[a, b], [b, a]].forEach(([x, y]) => {
            db.contacts[x] = db.contacts[x] || [];
            if (!db.contacts[x].includes(y)) db.contacts[x].push(y);
          });
        }
      }
      it.status = 'sent';
      it.msgId = msg.id;
      it.sentAt = now;
      touched.push(it);
    });
    if (db.messages.length > 30000) {
      db.messages = db.messages.slice(-30000);
      mediaChanged = true;
    }
    if (touched.length) {
      try {
        saveDB();
      } catch (err) {
        added.forEach((m) => { db.messages = db.messages.filter((x) => x.id !== m.id); });
        touched.forEach((it) => {
          if (it.status === 'sent') {
            it.status = 'pending';
            it.error = '保存失败，稍后自动重试';
            delete it.msgId;
            delete it.sentAt;
          }
        });
        console.error('[定时] 保存失败：' + err.message);
      }
    }
  } catch (e) {
    console.error('[定时] 执行异常：' + e.message);
  } finally {
    schedRunning = false;
  }
}

function notifyPref(user, chat) {
  const n = ((db.notify[user] || {})[chat]) || {};
  return { mode: n.mode || 'all', preview: n.preview !== false };
}

function muteInfo(user, chat) {
  const m = (db.mute[user] || {})[chat];
  if (!m) return null;
  if (m.forever) return { forever: true, until: 0 };
  if (m.until && m.until > Date.now()) return { forever: false, until: m.until };
  return null;
}

function sortByLast(a, b) {
  return (b.lastTs || 0) - (a.lastTs || 0);
}

/* 群主或管理员 */
function isGroupAdmin(user, g) {
  return !!g && (g.owner === user || (g.admins || []).includes(user));
}

const AVATAR_RE = /^default:[1-9]$|^data:image\/(png|jpeg|webp|gif);base64,[A-Za-z0-9+/=]+$/;

function validAvatar(value) {
  if (typeof value !== 'string') return false;
  if (value === '') return true;
  return value.length <= 300000 && AVATAR_RE.test(value);
}

/* 群信息（给前端用） */
/* ---------------- 会话分组（个人 / 群聊） ---------------- */
function chatKindOf(chat) {
  return String(chat || '').indexOf('g:') === 0 ? 'group' : 'user';
}
function cleanFolderItems(user, kind, list) {
  const out = [];
  (Array.isArray(list) ? list : []).forEach((c) => {
    const chat = String(c || '');
    if (!chat || chatKindOf(chat) !== kind) return;
    if (!canAccess(user, chat)) return;
    if (out.indexOf(chat) < 0) out.push(chat);
  });
  return out.slice(0, 300);
}
function foldersOf(user) {
  return (db.folders[user] || []).map((f) => ({
    id: String(f.id || ''),
    name: String(f.name || '分组'),
    kind: f.kind === 'group' ? 'group' : 'user',
    ts: Number(f.ts) || 0,
    items: cleanFolderItems(user, f.kind === 'group' ? 'group' : 'user', f.items),
  })).filter((f) => f.id);
}

/* 聊天背景：每人每会话一张，存服务器，换设备同步。
   只存原图 + 取景参数（缩放/中心），渲染时按容器算位置，所以 GIF 动图不会被打平成静态图。 */
const CHATBG_RE = /^data:image\/(png|jpeg|jpg|webp|gif);base64,[A-Za-z0-9+/=]+$/;
const CHATBG_MAX = 4200000;        // 单张背景（base64 字符数）上限，约 3MB 原图
function cleanChatBg(user, chat, raw) {
  const o = raw && typeof raw === 'object' ? raw : {};
  const img = typeof o.img === 'string' ? o.img : '';
  if (!CHATBG_RE.test(img)) return { error: '只支持 PNG / JPG / WEBP / GIF 图片' };
  if (img.length > CHATBG_MAX) return { error: '图片太大了，换个小于 3MB 的' };
  const num = (v, lo, hi, dflt) => {
    const n = Number(v);
    return Number.isFinite(n) ? Math.min(hi, Math.max(lo, n)) : dflt;
  };
  return {
    bg: {
      img,
      w: num(o.w, 1, 20000, 1000),
      h: num(o.h, 1, 20000, 1000),
      zoom: num(o.zoom, 1, 8, 1),
      cx: num(o.cx, 0, 1, 0.5),
      cy: num(o.cy, 0, 1, 0.5),
      ts: Date.now(),
    },
  };
}
function chatBgOf(user, chat) {
  const m = db.chatbg[user] || {};
  const bg = m[chat];
  return (bg && typeof bg.img === 'string' && CHATBG_RE.test(bg.img)) ? bg : null;
}
function chatBgChats(user) {
  return Object.keys(db.chatbg[user] || {}).filter((c) => chatBgOf(user, c));
}

function groupView(user, id, g) {
  const chat = 'g:' + id;
  const last = lastVisible(user, chat);
  const parent = g.parent ? db.groups[g.parent] : null;
  return {
    isSub: !!g.parent,
    parent: g.parent || null,
    parentName: parent ? parent.name : '',
    parentMembers: parent ? parent.members.slice() : null,
    shown: g.parent ? subShown(user, id) : true,
    adminLimit: g.parent ? 3 : 5,
    kind: 'group',
    id,
    name: g.name,
    chat,
    avatar: g.avatar || '',
    notice: g.notice || '',
    members: g.members,
    memberLabels: g.members.map(displayName),
    people: g.members.reduce((acc, n) => {
      acc[n] = { nickname: displayName(n), avatar: (db.users[n] || {}).avatar || '' };
      return acc;
    }, {}),
    owner: g.owner,
    admins: g.admins || [],
    isAdmin: isGroupAdmin(user, g),
    isOwner: g.owner === user,
    saved: (db.groupBook[user] || []).includes(id),
    noticeHistory: (g.noticeHistory || []).slice(0, 20),
    noticePinned: g.noticePinned !== false,
    noticeBy: g.noticeBy || '',
    noticeAt: g.noticeAt || 0,
    perm: g.perm || {},
    muted: muteInfo(user, chat),
    expiresAt: g.expiresAt || 0,
    unread: unreadIn(user, chat),
    atMe: mentionUnread(user, chat),
    last: last
      ? { text: previewOf(last), ts: last.ts, mine: last.from === user, from: displayName(last.from) }
      : null,
    lastTs: last ? last.ts : 0,
  };
}

/* ---------------- 管理员 ---------------- */
/* 在环境变量里设 ADMIN_KEY=你的密码，登录页就能进后台 */
const ADMIN_KEY = (process.env.ADMIN_KEY || '').trim();
const adminSessions = new Map();
const adminGuard = { fails: 0, until: 0 };

function adminOk(req) {
  const token = req.headers['x-admin-token'];
  if (!token) return false;
  const at = adminSessions.get(token);
  return !!at && Date.now() - at < 12 * 3600 * 1000;
}

function deleteUserAccount(name) {
  const target = findUser(name);
  if (!target) return false;
  const lower = target.toLowerCase();

  // 1) 删掉他发的消息；两个人的私聊整段删除
  db.messages = db.messages.filter((m) => {
    if (m.from === target) return false;
    if (m.chat.startsWith('p:')) return !m.chat.slice(2).split('|').includes(lower);
    return true;
  });

  // 2) 从群里移除；剩不到 2 人的群直接解散
  Object.keys(db.groups).forEach((id) => {
    const g = db.groups[id];
    if (!g || !g.members.includes(target)) return;
    const wasMain = !g.parent;
    g.members = g.members.filter((m) => m !== target);
    g.admins = (g.admins || []).filter((a) => a !== target);
    if (g.owner === target) g.owner = g.members[0] || null;
    if (g.members.length < 2 || !g.owner) {
      dissolveGroup(id);
      return;
    }
    if (wasMain) leaveSubgroups(target, id);
  });

  // 3) 清登录状态、已读、联系人里的痕迹
  Object.keys(db.sessions).forEach((t) => {
    if (db.sessions[t].user === target) delete db.sessions[t];
  });
  delete db.reads[target];
  delete db.book[target];
  delete db.contacts[target];
  delete db.remarks[target];
  delete db.clears[target];
  delete db.hidden[target];
  delete db.subShow[target];
  ['contacts', 'book'].forEach((field) => {
    Object.keys(db[field]).forEach((k) => {
      db[field][k] = db[field][k].filter((n) => n !== target);
      if (!db[field][k].length) delete db[field][k];
    });
  });
  // 别人给他设的备注也一并清掉
  Object.keys(db.remarks).forEach((k) => { delete db.remarks[k][target]; });

  // 4) 删账号本身
  delete db.users[target];
  saveDB();
  return true;
}

function clearAllAccounts() {
  db.users = {};
  db.messages = [];
  db.groups = {};
  db.sessions = {};
  db.reads = {};
  db.contacts = {};
  db.book = {};
  db.remarks = {};
  db.clears = {};
  db.hidden = {};
  db.subShow = {};
  db.nextId = 1;
  db.nextGid = 1;
  saveDB();
}

/* ---------------- 接口 ---------------- */
// 临时群到期：解散并删除消息（每次请求顺带清理一次）
function cleanupExpired() {
  const now = Date.now();
  Object.keys(db.groups).forEach((id) => {
    const g = db.groups[id];
    if (g && g.expiresAt && g.expiresAt <= now) dissolveGroup(id);
  });
}

function handleApi(req, res, url) {
  const route = url.pathname;
  const unlockKey = String(req.headers['x-pulse-unlock'] || '');

  /* 进入密码没解：除了登录态本身和密码锁相关接口，一律不给数据 */
  {
    const lockUser = currentUser(req);
    const free = ['/api/me', '/api/lock', '/api/logout', '/api/login', '/api/register', '/api/reset', '/api/password'];
    if (lockUser && appLockedFor(lockUser, unlockKey)) {
      const ok = free.some((r) => route === r || route.indexOf(r + '/') === 0);
      if (!ok) return sendJSON(res, 403, { error: '需要进入密码', lock: 'app' });
    }
  }

  const withAuth = (fn) => {
    cleanupExpired();
    const user = currentUser(req);
    if (!user) return sendJSON(res, 401, { error: '请先登录' });
    fn(user);
  };

  const loginSession = (res, username) => {
    const token = crypto.randomBytes(24).toString('hex');
    db.sessions[token] = {
      user: username, createdAt: Date.now(),
      sid: crypto.randomBytes(6).toString('hex'),
      ua: String(req.headers['user-agent'] || '').slice(0, 200),
    };
    db.users[username].lastSeen = Date.now();
    saveDB();
    res.setHeader('Set-Cookie', `sid=${token}; Path=/; HttpOnly; SameSite=Lax; Max-Age=2592000`);
  };

  // 注册
  if (route === '/api/register' && req.method === 'POST') {
    return readBody(req).then((body) => {
      const username = String(body.username || '').trim();
      const password = String(body.password || '');
      const code = String(body.code || '').trim();

      if (!NAME_RE.test(username)) {
        return sendJSON(res, 400, { error: '账号只能是 3-16 位英文字母或数字' });
      }
      if (findUser(username)) {
        return sendJSON(res, 409, { error: '这个账号已经有人用了' });
      }
      if (password.length < 4 || password.length > 64) {
        return sendJSON(res, 400, { error: '密码长度需为 4-64 位' });
      }
      if (code.length < 4 || code.length > 32) {
        return sendJSON(res, 400, { error: '认证码长度需为 4-32 位' });
      }

      const salt = makeSalt();
      const csalt = makeSalt();
      db.users[username] = {
        salt,
        hash: hashSecret(password, salt),
        csalt,
        chash: hashSecret(code, csalt),
        nickname: Array.from(String(body.nickname || '').trim()).slice(0, 16).join('') || username,
        avatar: '',
        signature: '',
        cover: '',
        createdAt: Date.now(),
        lastSeen: Date.now(),
      };
      loginSession(res, username);
      return sendJSON(res, 200, { ok: true, user: publicUser(username) });
    }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
  }

  // 登录
  if (route === '/api/login' && req.method === 'POST') {
    return readBody(req).then((body) => {
      const name = findUser(String(body.username || '').trim());
      const password = String(body.password || '');
      if (!name) return sendJSON(res, 401, { error: '账号或密码不正确' });
      const u = db.users[name];
      if (!safeEqual(hashSecret(password, u.salt), u.hash)) {
        return sendJSON(res, 401, { error: '账号或密码不正确' });
      }
      loginSession(res, name);
      return sendJSON(res, 200, { ok: true, user: publicUser(name) });
    }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
  }

  // 用认证码重置密码
  if (route === '/api/reset' && req.method === 'POST') {
    return readBody(req).then((body) => {
      const name = findUser(String(body.username || '').trim());
      const code = String(body.code || '').trim();
      const newPassword = String(body.newPassword || '');
      if (!name) return sendJSON(res, 404, { error: '没有这个账号' });
      const u = db.users[name];
      if (!safeEqual(hashSecret(code, u.csalt), u.chash)) {
        return sendJSON(res, 403, { error: '认证码不正确' });
      }
      if (newPassword.length < 4 || newPassword.length > 64) {
        return sendJSON(res, 400, { error: '新密码长度需为 4-64 位' });
      }
      const salt = makeSalt();
      u.salt = salt;
      u.hash = hashSecret(newPassword, salt);
      // 重置后，原来登录着的设备都要重新登录
      Object.keys(db.sessions).forEach((t) => {
        if (db.sessions[t].user === name) delete db.sessions[t];
      });
      saveDB();
      return sendJSON(res, 200, { ok: true, username: name });
    }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
  }

  // 退出
  if (route === '/api/logout' && req.method === 'POST') {
    const token = parseCookies(req).sid;
    if (token) delete db.sessions[token];
    saveDB();
    res.setHeader('Set-Cookie', 'sid=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0');
    return sendJSON(res, 200, { ok: true });
  }

  // 当前用户
  if (route === '/api/me' && req.method === 'GET') {
    const user = currentUser(req);
    return sendJSON(res, 200, { user: user ? profileUser(user, user) : null, build: BUILD });
  }

  // 侧边栏：我聊过的人（不再返回全部注册用户）+ 我所在的群
  if (route === '/api/chats' && req.method === 'GET') {
    return withAuth((user) => {
      // 聊过的人 = 主动打开过的 + 有过私聊消息的
      const contactSet = new Set((db.contacts[user] || []).filter((n) => db.users[n]));
      db.messages.forEach((m) => {
        if (!m.chat.startsWith('p:')) return;
        const parts = m.chat.slice(2).split('|');
        if (!parts.includes(user.toLowerCase())) return;
        parts.forEach((low) => {
          const real = findUser(low);
          if (real && real !== user) contactSet.add(real);
        });
      });

      const users = [...contactSet]
        .filter((n) => db.users[n] && n !== user)
        .map((n) => {
          const chat = privateChatKey(user, n);
          const last = lastVisible(user, chat);
          const u = db.users[n];
          const hideTs = hideTsOf(user, n);
          // 删过这个会话、之后对方也没再发消息 → 不出现在列表里
          if (hideTs && (!last || last.ts <= hideTs)) return null;
          const lkUser = chatLockedFor(user, chat, unlockKey);
          return {
            kind: 'user',
            name: n,
            nickname: u.nickname || n,
            remark: remarkOf(user, n),
            avatar: u.avatar || '',
            chat,
            online: canSeePresence(user, n) && Date.now() - (u.lastSeen || 0) < ONLINE_WINDOW,
            status: canSeePresence(user, n) ? (u.status || null) : null,
            hidden: !canSeePresence(user, n),
            saved: (db.book[user] || []).includes(n),
            muted: muteInfo(user, chat),
            unread: lkUser ? 0 : unreadIn(user, chat),
            last: last && !lkUser ? { text: previewOf(last), ts: last.ts, mine: last.from === user } : null,
            lastTs: last ? last.ts : 0,
            locked: lkUser,
          };
        })
        .filter(Boolean)
        .sort(sortByLast);

      const groups = Object.keys(db.groups)
        .map((id) => ({ id, g: db.groups[id] }))
        .filter((x) => x.g.members.includes(user) && stillInParent(user, x.g))
        // 附属群默认不进首页，只有本人打开了「在聊天主页显示」才出现
        .filter((x) => !x.g.parent || subShown(user, x.id))
        .map(({ id, g }) => {
          const v = groupView(user, id, g);
          if (chatLockedFor(user, 'g:' + id, unlockKey)) {
            v.locked = true;
            v.last = null;
            v.unread = 0;
            v.atMe = 0;
          }
          // 主群带上「我加入的附属群」，轻量版靠它把附属群挂在主群下面
          if (!g.parent) {
            v.subs = subGroupsOf(id)
              .filter((sid) => db.groups[sid] && db.groups[sid].members.includes(user) && stillInParent(user, db.groups[sid]))
              .map((sid) => {
                const sg = db.groups[sid];
                const chat2 = 'g:' + sid;
                const last2 = lastVisible(user, chat2);
                const lkSub = chatLockedFor(user, chat2, unlockKey);
                return {
                  id: sid, name: sg.name, chat: chat2, members: sg.members.length,
                  unread: lkSub ? 0 : unreadIn(user, chat2), atMe: lkSub ? 0 : mentionUnread(user, chat2),
                  last: last2 && !lkSub ? { text: previewOf(last2), ts: last2.ts, mine: last2.from === user, from: displayName(last2.from) } : null,
                  lastTs: last2 ? last2.ts : 0,
                  locked: lkSub,
                };
              })
              .sort((a, b) => (b.lastTs || 0) - (a.lastTs || 0));
          }
          return v;
        })
        .sort(sortByLast);

      // 个人聊天设置：置顶 / 归档 / 免打扰 / 保存的群
      const prefs = {
        pinned: (db.pinChat[user] || []).slice(),
        archived: (db.archive[user] || []).slice(),
        muted: db.mute[user] || {},
        groupBook: (db.groupBook[user] || []).slice(),
        readReceipts: db.readReceipts[user] !== false,
        notify: db.notify[user] || {},
        hidePresence: !!db.users[user].hidePresence,
        folders: foldersOf(user),
        chatbg: chatBgChats(user),
      };
      sendJSON(res, 200, { me: publicUser(user, user), users, groups, prefs });
    });
  }

  // 搜索账号（按注册账号，也可以按昵称）
  if (route === '/api/search' && req.method === 'GET') {
    return withAuth((user) => {
      const q = (url.searchParams.get('q') || '').trim();
      if (!q) return sendJSON(res, 200, { results: [] });
      const lower = q.toLowerCase();
      const hits = [];
      Object.keys(db.users).forEach((n) => {
        if (n === user) return;
        const u = db.users[n];
        const nick = u.nickname || n;
        const byName = n.toLowerCase().includes(lower);
        const byNick = nick.toLowerCase().includes(lower);
        if (!byName && !byNick) return;
        let score = 4;
        if (n.toLowerCase() === lower) score = 0;
        else if (n.toLowerCase().startsWith(lower)) score = 1;
        else if (byName) score = 2;
        else if (nick.toLowerCase() === lower) score = 3;
        hits.push({
          score,
          item: {
            username: n,
            nickname: nick,
            avatar: u.avatar || '',
            online: canSeePresence(user, n) && Date.now() - (u.lastSeen || 0) < ONLINE_WINDOW,
            chat: privateChatKey(user, n),
          },
        });
      });
      hits.sort((a, b) => a.score - b.score || a.item.username.localeCompare(b.item.username));
      sendJSON(res, 200, { results: hits.slice(0, 20).map((h) => h.item) });
    });
  }

  // 读某人的完整资料：个性签名、背景图、在线状态（好友主页用）
  if (route === '/api/user' && req.method === 'GET') {
    return withAuth((user) => {
      const target = findUser(String(url.searchParams.get('name') || '').trim());
      if (!target) return sendJSON(res, 404, { error: '没有这个账号' });
      const pu = profileUser(target, user);
      pu.remark = remarkOf(user, target);          // 我给对方设的备注，轻量版资料页要用
      sendJSON(res, 200, { ok: true, user: pu, self: target === user });
    });
  }

  // 打开和某人的私聊（记进“聊过的人”，这样对方会留在侧边栏）
  if (route === '/api/open' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const target = findUser(String(body.user || '').trim());
        if (!target) return sendJSON(res, 404, { error: '没有这个账号' });
        if (target === user) return sendJSON(res, 400, { error: '不能和自己聊天' });
        db.contacts[user] = db.contacts[user] || [];
        if (!db.contacts[user].includes(target)) db.contacts[user].push(target);
        if (db.hidden[user] && db.hidden[user][target]) delete db.hidden[user][target];
        saveDB();
        sendJSON(res, 200, { ok: true, chat: privateChatKey(user, target) });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 改昵称 / 换头像
  // 是否公开已读
  if (route === '/api/readreceipts' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        db.readReceipts[user] = body.on !== false;
        saveDB();
        sendJSON(res, 200, { ok: true, on: db.readReceipts[user] });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  if (route === '/api/profile' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req, 1024 * 1024).then((body) => {
        const u = db.users[user];
        if (typeof body.nickname === 'string') {
          const nick = Array.from(body.nickname.trim()).slice(0, 16).join('');
          u.nickname = nick || user;
        }
        if (typeof body.avatar === 'string') {
          const av = body.avatar;
          if (av === '') {
            u.avatar = '';
          } else if (/^default:[1-9]$/.test(av)) {
            // 九种默认头像
            u.avatar = av;
          } else {
            if (!/^data:image\/(png|jpe?g|webp|gif);base64,[A-Za-z0-9+/=]+$/.test(av)) {
              return sendJSON(res, 400, { error: '头像格式不对，请重新选一张图片' });
            }
            if (av.length > 300000) {
              return sendJSON(res, 400, { error: '头像太大了，换一张小一点的' });
            }
            u.avatar = av;
          }
        }
        if (typeof body.signature === 'string') {
          // 个签允许换行、符号和特殊字符；这里只做一个很大的保护上限
          u.signature = Array.from(body.signature).slice(0, 20000).join('');
        }
        if (body.cover !== undefined) {
          const cover = String(body.cover || '');
          if (cover === '') {
            u.cover = '';
          } else {
            if (!/^data:image\/(png|jpe?g|webp|gif);base64,[A-Za-z0-9+/=]+$/.test(cover)) {
              return sendJSON(res, 400, { error: '背景图格式不对，请重新选一张图片' });
            }
            if (cover.length > 900000) {
              return sendJSON(res, 400, { error: '背景图太大了，换一张小一点的' });
            }
            u.cover = cover;
          }
        }
        saveDB();
        sendJSON(res, 200, { ok: true, user: profileUser(user, user) });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 改密码：认原密码，或者认认证码，二选一
  if (route === '/api/password' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const u = db.users[user];
        const newPassword = String(body.newPassword || '');
        const oldPassword = String(body.oldPassword || '');
        const code = String(body.code || '');

        if (newPassword.length < 4 || newPassword.length > 64) {
          return sendJSON(res, 400, { error: '新密码长度需为 4-64 位' });
        }
        let ok = false;
        if (oldPassword) {
          ok = safeEqual(hashSecret(oldPassword, u.salt), u.hash);
          if (!ok) return sendJSON(res, 403, { error: '原密码不正确' });
        } else if (code) {
          ok = safeEqual(hashSecret(code, u.csalt), u.chash);
          if (!ok) return sendJSON(res, 403, { error: '认证码不正确' });
        } else {
          return sendJSON(res, 400, { error: '请输入原密码或认证码' });
        }
        if (safeEqual(hashSecret(newPassword, u.salt), u.hash)) {
          return sendJSON(res, 400, { error: '新密码不能和原来的一样' });
        }

        const salt = makeSalt();
        u.salt = salt;
        u.hash = hashSecret(newPassword, salt);
        // 只踢掉别的设备，自己这台继续用
        const mine = parseCookies(req).sid;
        Object.keys(db.sessions).forEach((t) => {
          if (db.sessions[t].user === user && t !== mine) delete db.sessions[t];
        });
        saveDB();
        sendJSON(res, 200, { ok: true });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 建群
  if (route === '/api/groups' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const name = String(body.name || '').trim();
        const rawMembers = Array.isArray(body.members) ? body.members : [];
        if (!name || name.length > 20) {
          return sendJSON(res, 400, { error: '群名称需要 1-20 个字' });
        }
        const members = [];
        [user, ...rawMembers].forEach((m) => {
          const real = findUser(String(m || '').trim());
          if (real && !members.includes(real)) members.push(real);
        });
        if (members.length < 2) {
          return sendJSON(res, 400, { error: '至少再选 1 个人' });
        }
        const id = String(db.nextGid++);
        db.groups[id] = { id, name, owner: user, members, admins: [], avatar: '', notice: '', createdAt: Date.now(), parent: null };
        saveDB();
        sendJSON(res, 200, { group: { id, name, chat: 'g:' + id, members } });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 拉消息
  if (route === '/api/messages' && req.method === 'GET') {
    return withAuth((user) => {
      const chat = url.searchParams.get('chat') || '';
      const after = Number(url.searchParams.get('after') || 0);
      if (!canAccess(user, chat)) return sendJSON(res, 403, { error: '没有权限' });
      if (chatLockedFor(user, chat, unlockKey)) return sendJSON(res, 403, { error: '这个聊天已上锁，先输密码', lock: 'chat', chat });
      const floor = Math.max(after || 0, clearCursor(user, chat));
      let list = db.messages.filter((m) => m.chat === chat && m.id > floor);
      // 不带 after 时只返回最近 limit 条（前端整窗替换用）
      const limit = Math.min(Math.max(Number(url.searchParams.get('limit') || 0) || 0, 0), 500);
      const around = Number(url.searchParams.get('around') || 0);
      if (around) {
        // 定位某条消息：返回它附近的一段（含它自己）
        const before = list.filter((m) => m.id <= around);
        list = before.slice(-120);
      } else if (!after && limit && list.length > limit) {
        list = list.slice(-limit);
      }
      const prevRead = (db.reads[user] || {})[chat] || 0;
      // 打开会话不再自动全部已读：只有前端确认用户真的看到了最新消息（mark=1）才推进
      if (url.searchParams.get('mark') === '1' && list.length) {
        const lastId = Math.max(...list.map((m) => m.id));
        db.reads[user] = db.reads[user] || {};
        db.reads[user][chat] = Math.max(db.reads[user][chat] || 0, lastId);
        saveDB();
      }
      // 顺带把发言人现在的昵称和头像带上，前端就不用再查
      const people = {};
      list.forEach((m) => {
        if (people[m.from]) return;
        const u = db.users[m.from] || {};
        people[m.from] = { nickname: u.nickname || m.from, avatar: u.avatar || '' };
      });
      // 已读回执：私聊返回对方的已读位置（对方关掉公开已读就不返回）
      let peerRead = 0;
      if (chat.startsWith('p:')) {
        const names = chat.slice(2).split('|').map((x) => findUser(x)).filter(Boolean);
        const peer = names.find((n) => n !== user);
        if (peer && db.readReceipts[peer] !== false) {
          peerRead = ((db.reads[peer] || {})[chat] || 0);
        }
      }
      const pins = (db.pins[chat] || []).map((p) => {
        const m = db.messages.find((x) => x.id === p.id);
        return m ? { id: p.id, by: p.by, ts: p.ts, from: m.from, preview: previewOf(m), kind: m.kind || 'text' } : null;
      }).filter(Boolean);
      let peerSeen = 0;
      if (!isGroupChat(chat)) {
        const peerName = chat.split(':').find((x) => x !== user) || '';
        const pu = db.users[peerName];
        if (pu && pu.lastSeen && canSeePresence(user, peerName)) peerSeen = pu.lastSeen;
      }
      const outList = list.map((m) => withPoll(user, m));
      sendJSON(res, 200, { messages: outList, people, peerRead, peerSeen, myRead: (db.reads[user] || {})[chat] || 0, prevRead, pins });
    });
  }

  // 发消息
  if (route === '/api/messages' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req, 9 * 1024 * 1024).then((body) => {
        const chat = String(body.chat || '');
        const kind = ['text', 'image', 'file', 'voice'].includes(body.kind) ? body.kind : 'text';
        const text = String(body.text || '').trim();
        const meta = body.meta && typeof body.meta === 'object' ? body.meta : null;
        const cid = String(body.cid || '').slice(0, 60);
        if (!canAccess(user, chat)) return sendJSON(res, 403, { error: '没有权限' });
        if (chatLockedFor(user, chat, unlockKey)) return sendJSON(res, 403, { error: '这个聊天已上锁，先输密码', lock: 'chat', chat });
        if (kind === 'text') {
          if (!text) return sendJSON(res, 400, { error: '消息不能为空' });
          if (text.length > 1000) return sendJSON(res, 400, { error: '消息太长（最多 1000 字）' });
        } else {
          if (!meta || typeof meta.data !== 'string' || !meta.data) {
            return sendJSON(res, 400, { error: '内容为空' });
          }
          const cap = kind === 'file' || kind === 'voice' ? MEDIA_MAX_ONE : 3400000;   // 图片：老机型压不动时直接发原图，上限 340 万字符
          if (meta.data.length > cap) {
            const msg = kind === 'file' ? '文件太大（最多 1MB）'
              : kind === 'voice' ? '语音太大（最多约 1MB，请缩短录音）'
              : '图片太大，请重试';
            return sendJSON(res, 400, { error: msg });
          }
          if (kind === 'file' && !/^data:[A-Za-z0-9.+-]+\/[A-Za-z0-9.+-]+(;[^,;]+)*;base64,/.test(meta.data)) {
            return sendJSON(res, 400, { error: '文件格式不支持' });
          }
          if (kind === 'image' && !/^data:image\/(png|jpeg|jpg|webp|gif)(;[^,;]+)*;base64,/.test(meta.data)) {
            return sendJSON(res, 400, { error: '图片格式不支持' });
          }
          if (kind === 'voice' && !/^data:audio\/[A-Za-z0-9.+-]+(;[^,;]+)*;base64,/.test(meta.data)) {
            return sendJSON(res, 400, { error: '语音格式不支持' });
          }
        }
        // 同一条消息重试：按 cid 幂等，避免弱网重发出现两条
        if (cid) {
          const dup = db.messages.find((m) => m.cid === cid && m.from === user && m.chat === chat);
          if (dup) return sendJSON(res, 200, { message: dup, dup: true });
        }
        // 同一人 2.5 秒内发同样的内容，视为重复提交（网络重试 / 双击发送），不再存一条
        const prev = db.messages[db.messages.length - 1];
        if (kind === 'text' && prev && prev.chat === chat && prev.from === user && prev.text === text && !prev.revokedAt && Date.now() - prev.ts < 2500) {
          return sendJSON(res, 200, { message: prev, dup: true });
        }
        let replyTo = null;
        if (body.replyTo) {
          const src = db.messages.find((m) => m.id === Number(body.replyTo) && m.chat === chat);
          if (src) replyTo = { id: src.id, from: src.from, text: previewOf(src) };
        }
        const msg = { id: db.nextId++, chat, from: user, text, ts: Date.now(), kind, cid };
        if (meta) msg.meta = { name: String(meta.name || '').slice(0, 120), size: Number(meta.size) || 0, type: String(meta.type || '').slice(0, 80), data: meta.data, duration: Number(meta.duration) || 0 };
        if (replyTo) msg.replyTo = replyTo;
        // @ 提及：只认这个群里真实存在的成员，别人伪造的名字一律丢掉
        if (isGroupChat(chat) && Array.isArray(body.mentions) && body.mentions.length) {
          const g = db.groups[chat.slice(2)];
          const hit = new Set();
          body.mentions.slice(0, 50).forEach((raw) => {
            const name = findUser(String(raw || '').slice(0, 40));
            if (name && name !== user && g && g.members.includes(name)) hit.add(name);
          });
          if (hit.size) msg.mentions = [...hit];
        }
        // 媒体配额：清理计划与写入放在同一次 saveDB 里，落盘失败会整体回滚
        let mediaUndo = [];
        if (kind !== 'text') {
          const plan = planMediaRoom(chat, mediaSize(msg));
          if (plan.stillOver) {
            return sendJSON(res, 507, { error: '存储空间不足，这条媒体暂时发不出去，请先清理聊天记录' });
          }
          mediaUndo = plan.victims.map((m) => ({ m, meta: m.meta, purgedAt: m.purgedAt }));
          plan.victims.forEach(stripMedia);
        }
        db.messages.push(msg);
        // 私聊发过消息，双方都进“聊过的人”，这样对方侧边栏也能看到
        if (chat.startsWith('p:')) {
          const names = chat.slice(2).split('|').map((x) => findUser(x)).filter(Boolean);
          if (names.length === 2) {
            const [a, b] = names;
            [[a, b], [b, a]].forEach(([x, y]) => {
              db.contacts[x] = db.contacts[x] || [];
              if (!db.contacts[x].includes(y)) db.contacts[x].push(y);
            });
          }
        }
        if (db.messages.length > 30000) db.messages = db.messages.slice(-30000);
        try {
          saveDB();
        } catch (err) {
          // 落盘失败：撤销这次的媒体清理与消息写入，绝不假装成功
          db.messages = db.messages.filter((x) => x.id !== msg.id);
          mediaUndo.forEach(({ m, meta, purgedAt }) => {
            m.meta = meta;
            if (purgedAt === undefined) delete m.purgedAt;
            else m.purgedAt = purgedAt;
          });
          console.error('[存储] 消息保存失败：' + err.message);
          return sendJSON(res, 500, { error: '保存失败，请重试' });
        }
        sendJSON(res, 200, { message: msg });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  /* ---------------- 消息收藏 ---------------- */
  if (route === '/api/save' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const chat = String(body.chat || '');
        const msgId = Number(body.id || 0);
        if (!canAccess(user, chat)) return sendJSON(res, 403, { error: '没有权限' });
        db.saved[user] = db.saved[user] || [];
        const on = body.on !== false;
        const exist = db.saved[user].find((x) => x.msgId === msgId && x.chat === chat);
        if (!on) {
          db.saved[user] = db.saved[user].filter((x) => !(x.msgId === msgId && x.chat === chat));
          saveDB();
          return sendJSON(res, 200, { ok: true, saved: false });
        }
        if (exist) {
          if (typeof body.note === 'string') exist.note = body.note.trim().slice(0, 100);
          saveDB();
          return sendJSON(res, 200, { ok: true, saved: true, item: exist });
        }
        const m = db.messages.find((x) => x.id === msgId && x.chat === chat);
        if (!m) return sendJSON(res, 404, { error: '消息不存在' });
        const item = {
          id: db.nextSaved++, user, chat, msgId, ts: Date.now(),
          note: String(body.note || '').trim().slice(0, 100),
          snap: {
            from: m.from, kind: m.kind || 'text', text: String(m.text || '').slice(0, 500),
            name: (m.meta && m.meta.name) || '', ts: m.ts,
          },
        };
        db.saved[user].push(item);
        saveDB();
        sendJSON(res, 200, { ok: true, saved: true, item });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  if (route === '/api/save' && req.method === 'GET') {
    return withAuth((user) => {
      const list = (db.saved[user] || []).slice().sort((a, b) => b.ts - a.ts).map((it) => {
        const m = db.messages.find((x) => x.id === it.msgId && x.chat === it.chat);
        const snap = it.snap || {};
        return {
          id: it.id, msgId: it.msgId, chat: it.chat, note: it.note || '', ts: it.ts,
          chatLabel: chatLabelOf(user, it.chat),
          from: (m && m.from) || snap.from || '',
          fromLabel: displayName((m && m.from) || snap.from || ''),
          kind: (m && m.kind) || snap.kind || 'text',
          preview: m ? previewOf(m) : (snap.text || snap.name || ''),
          msgTs: (m && m.ts) || snap.ts || it.ts,
          exists: !!m,
          revoked: !!(m && m.revokedAt),
          purged: !!(m && m.meta && m.meta.purged),
          mediaGone: !!(m && (m.kind === 'image' || m.kind === 'file' || m.kind === 'voice') && (!m.meta || !m.meta.data)),
        };
      });
      sendJSON(res, 200, { saves: list });
    });
  }

  /* ---------------- 定时发送 ---------------- */
  if (route === '/api/schedule' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const chat = String(body.chat || '');
        if (!canAccess(user, chat)) return sendJSON(res, 403, { error: '没有权限' });
        const text = String(body.text || '').trim();
        if (!text || text.length > 2000) return sendJSON(res, 400, { error: '定时消息需要 1-2000 个字' });
        const dueAt = Number(body.dueAt) || 0;
        const now = Date.now();
        if (dueAt < now + 5000) return sendJSON(res, 400, { error: '定时时间至少要在 5 秒之后' });
        if (dueAt > now + 30 * 24 * 3600 * 1000) return sendJSON(res, 400, { error: '最多只能定时 30 天' });
        const item = { id: db.nextSched++, user, chat, text, dueAt, status: 'pending', ts: now };
        db.scheduled.push(item);
        saveDB();
        sendJSON(res, 200, { ok: true, item });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  if (route === '/api/schedule' && req.method === 'GET') {
    return withAuth((user) => {
      const list = db.scheduled.filter((x) => x.user === user).sort((a, b) => a.dueAt - b.dueAt).map((x) => ({
        id: x.id, chat: x.chat, chatLabel: chatLabelOf(user, x.chat), text: x.text,
        dueAt: x.dueAt, status: x.status, error: x.error || '', msgId: x.msgId || 0, ts: x.ts,
      }));
      sendJSON(res, 200, { scheduled: list });
    });
  }

  if (route === '/api/schedule/cancel' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const id = Number(body.id || 0);
        const it = db.scheduled.find((x) => x.id === id && x.user === user);
        if (!it) return sendJSON(res, 404, { error: '没有这条定时消息' });
        if (it.status === 'sent') return sendJSON(res, 400, { error: '已经发出去了，不能取消' });
        db.scheduled = db.scheduled.filter((x) => x !== it);
        saveDB();
        sendJSON(res, 200, { ok: true });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  if (route === '/api/schedule/update' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const id = Number(body.id || 0);
        const it = db.scheduled.find((x) => x.id === id && x.user === user);
        if (!it) return sendJSON(res, 404, { error: '没有这条定时消息' });
        if (it.status === 'sent') return sendJSON(res, 400, { error: '已经发出去了，不能修改' });
        if (typeof body.text === 'string') {
          const text = body.text.trim();
          if (!text || text.length > 2000) return sendJSON(res, 400, { error: '定时消息需要 1-2000 个字' });
          it.text = text;
        }
        if (body.dueAt !== undefined) {
          const dueAt = Number(body.dueAt) || 0;
          if (dueAt < Date.now() + 5000) return sendJSON(res, 400, { error: '定时时间至少要在 5 秒之后' });
          if (dueAt > Date.now() + 30 * 24 * 3600 * 1000) return sendJSON(res, 400, { error: '最多只能定时 30 天' });
          it.dueAt = dueAt;
        }
        if (it.status === 'failed') { it.status = 'pending'; it.error = ''; }
        saveDB();
        sendJSON(res, 200, { ok: true, item: it });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  /* ---------------- 群投票 ---------------- */
  if (route === '/api/poll' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const chat = String(body.chat || '');
        if (!canAccess(user, chat)) return sendJSON(res, 403, { error: '没有权限' });
        if (!isGroupChat(chat)) return sendJSON(res, 400, { error: '投票只能在群里发起' });
        const question = String(body.question || '').trim();
        if (!question || question.length > 100) return sendJSON(res, 400, { error: '投票问题需要 1-100 个字' });
        const options = (Array.isArray(body.options) ? body.options : [])
          .map((x) => String(x || '').trim()).filter(Boolean).slice(0, 10);
        if (options.length < 2) return sendJSON(res, 400, { error: '至少需要 2 个选项' });
        if (new Set(options).size !== options.length) return sendJSON(res, 400, { error: '选项不能重复' });
        if (options.some((x) => x.length > 50)) return sendJSON(res, 400, { error: '每个选项最多 50 个字' });
        let deadline = Number(body.deadline) || 0;
        if (deadline && (deadline < Date.now() + 60000 || deadline > Date.now() + 30 * 24 * 3600 * 1000)) {
          return sendJSON(res, 400, { error: '截止时间需要在 1 分钟到 30 天之间' });
        }
        const poll = {
          id: 'pl' + db.nextId + '_' + crypto.randomBytes(3).toString('hex'),
          chat, by: user, question, options,
          multi: body.multi === true,
          anonymous: body.anonymous === true,
          allowChange: body.allowChange !== false,
          deadline, createdAt: Date.now(), votes: {},
        };
        const msg = {
          id: db.nextId++, chat, from: user, text: question, ts: Date.now(), kind: 'poll',
          cid: body.cid ? String(body.cid).slice(0, 80) : '',
          meta: { pollId: poll.id },
        };
        db.polls[poll.id] = poll;
        db.messages.push(msg);
        if (chat.startsWith('p:')) {
          const names = chat.slice(2).split('|').map((x) => findUser(x)).filter(Boolean);
          if (names.length === 2) {
            const [a, b] = names;
            [[a, b], [b, a]].forEach(([x, y]) => {
              db.contacts[x] = db.contacts[x] || [];
              if (!db.contacts[x].includes(y)) db.contacts[x].push(y);
            });
          }
        }
        try { saveDB(); } catch (e) {
          db.messages = db.messages.filter((x) => x.id !== msg.id);
          delete db.polls[poll.id];
          return sendJSON(res, 500, { error: '保存失败，请重试' });
        }
        sendJSON(res, 200, { message: Object.assign({}, msg, { poll: pollView(user, msg) }) });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  if (route === '/api/poll/vote' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const id = Number(body.id || 0);
        const m = db.messages.find((x) => x.id === id && x.kind === 'poll');
        if (m && chatLockedFor(user, m.chat, unlockKey)) return sendJSON(res, 403, { error: '这个聊天已上锁，先输密码', lock: 'chat', chat: m.chat });
        if (!m || !canAccess(user, m.chat)) return sendJSON(res, 404, { error: '没有这个投票' });
        const poll = db.polls[m.meta && m.meta.pollId];
        if (!poll) return sendJSON(res, 404, { error: '投票数据不存在' });
        if (poll.deadline && Date.now() > poll.deadline) return sendJSON(res, 400, { error: '投票已结束' });
        const raw = Array.isArray(body.choices) ? body.choices : [];
        let choices = [...new Set(raw.map((x) => Number(x)).filter((x) => Number.isInteger(x) && x >= 0 && x < poll.options.length))];
        if (!poll.multi) choices = choices.slice(0, 1);
        if (!choices.length) return sendJSON(res, 400, { error: '请选择至少一个选项' });
        const mine = poll.votes[user] || [];
        if (mine.length && poll.allowChange === false) return sendJSON(res, 403, { error: '这个投票不允许改票' });
        poll.votes[user] = choices;
        saveDB();
        sendJSON(res, 200, { ok: true, poll: pollView(user, m) });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  /* ---------------- 聊天资料库（私聊 + 群聊） ---------------- */
  if (route === '/api/chat/media' && req.method === 'GET') {
    return withAuth((user) => {
      const chat = String(url.searchParams.get('chat') || '');
      if (!canAccess(user, chat)) return sendJSON(res, 403, { error: '没有权限' });
      if (chatLockedFor(user, chat, unlockKey)) return sendJSON(res, 403, { error: '这个聊天已上锁，先输密码', lock: 'chat', chat });
      const q = (url.searchParams.get('q') || '').trim().toLowerCase();
      const floor = clearCursor(user, chat);
      const images = [], files = [], voices = [], links = [], important = [];
      const hit = (text) => !q || String(text || '').toLowerCase().includes(q);
      db.messages.forEach((m) => {
        if (m.chat !== chat || m.id <= floor) return;
        const kind = m.kind || 'text';
        if (kind === 'image') {
          if (!hit('图片 ' + ((m.meta && m.meta.name) || '') + ' ' + m.from + ' ' + displayName(m.from))) return;
          images.push({ id: m.id, ts: m.ts, from: m.from, data: (m.meta && m.meta.data) || '', purged: !!(m.meta && m.meta.purged) || !(m.meta && m.meta.data), revoked: !!m.revokedAt });
        } else if (kind === 'file') {
          if (!hit((m.meta && m.meta.name) || '')) return;
          files.push({ id: m.id, ts: m.ts, from: m.from, name: (m.meta && m.meta.name) || '文件', size: (m.meta && m.meta.size) || 0, data: (m.meta && m.meta.data) || '', purged: !!(m.meta && m.meta.purged) || !(m.meta && m.meta.data), revoked: !!m.revokedAt });
        } else if (kind === 'voice') {
          if (!hit('语音 ' + m.from + ' ' + displayName(m.from))) return;
          voices.push({ id: m.id, ts: m.ts, from: m.from, duration: (m.meta && m.meta.duration) || 0, data: (m.meta && m.meta.data) || '', purged: !!(m.meta && m.meta.purged) || !(m.meta && m.meta.data), revoked: !!m.revokedAt });
        } else if (kind === 'text') {
          const found = (m.text || '').match(/https?:\/\/[^\s<>"']+/g) || [];
          if (!found.length || !hit(m.text)) return;
          links.push({ id: m.id, ts: m.ts, from: m.from, text: m.text });
        }
      });
      const pinList = (db.pins[chat] || []).map((p) => {
        const m = db.messages.find((x) => x.id === p.id && x.chat === chat);
        if (!m || m.revokedAt) return null;
        if (q && !(previewOf(m) + ' ' + displayName(m.from)).toLowerCase().includes(q)) return null;
        return { id: m.id, ts: m.ts, from: m.from, by: p.by, preview: previewOf(m), kind: m.kind || 'text' };
      }).filter(Boolean);
      pinList.forEach((p) => important.push(Object.assign({ source: 'pin' }, p)));
      (db.saved[user] || []).filter((x) => x.chat === chat).forEach((x) => {
        const m = db.messages.find((y) => y.id === x.msgId && y.chat === chat);
        if (!m) return;
        if (q && !(previewOf(m) + ' ' + (x.note || '') + ' ' + displayName(m.from)).toLowerCase().includes(q)) return;
        important.push({ id: m.id, ts: m.ts, from: m.from, preview: previewOf(m), kind: m.kind || 'text', note: x.note || '', source: 'save' });
      });
      const cut = (arr) => arr.sort((a, b) => b.ts - a.ts).slice(0, 30);
      sendJSON(res, 200, {
        chat, chatLabel: chatLabelOf(user, chat),
        images: cut(images), files: cut(files), voices: cut(voices), links: cut(links), important: cut(important),
      });
    });
  }

  /* ---------------- 通知分级 ---------------- */
  if (route === '/api/chat/notify' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const chat = String(body.chat || '');
        if (!canAccess(user, chat)) return sendJSON(res, 403, { error: '没有权限' });
        const modes = ['all', 'mentions', 'announce', 'off'];
        const mode = modes.includes(body.mode) ? body.mode : 'all';
        db.notify[user] = db.notify[user] || {};
        db.notify[user][chat] = { mode, preview: body.preview !== false };
        saveDB();
        sendJSON(res, 200, { ok: true, notify: notifyPref(user, chat) });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  /* ---------------- 隐私：在线状态 ---------------- */
  if (route === '/api/privacy' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const u = db.users[user];
        if (body.hidePresence !== undefined) u.hidePresence = body.hidePresence === true;
        saveDB();
        sendJSON(res, 200, { ok: true, hidePresence: !!u.hidePresence });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  /* ---------------- 登录设备 ---------------- */
  if (route === '/api/sessions' && req.method === 'GET') {
    return withAuth((user) => {
      const token = parseCookies(req).sid;
      const list = Object.keys(db.sessions).filter((t) => db.sessions[t].user === user).map((t) => ({
        sid: db.sessions[t].sid || '', createdAt: db.sessions[t].createdAt || 0,
        ua: db.sessions[t].ua || '', current: t === token,
      })).sort((a, b) => b.createdAt - a.createdAt);
      sendJSON(res, 200, { sessions: list });
    });
  }

  if (route === '/api/sessions/revoke' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const sid = String(body.sid || '');
        const found = Object.keys(db.sessions).find((t) => db.sessions[t].user === user && db.sessions[t].sid === sid);
        if (!found) return sendJSON(res, 404, { error: '没有这台设备' });
        const token = parseCookies(req).sid;
        if (found === token) return sendJSON(res, 400, { error: '不能在这里退出当前设备' });
        delete db.sessions[found];
        saveDB();
        sendJSON(res, 200, { ok: true });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  /* ---------------- 通讯录 ---------------- */
  if (route === '/api/book' && req.method === 'GET') {
    return withAuth((user) => {
      const contacts = (db.book[user] || [])
        .filter((n) => db.users[n] && n !== user)
        .map((n) => {
          const u = db.users[n];
          return {
            name: n,
            nickname: u.nickname || n,
            remark: remarkOf(user, n),
            avatar: u.avatar || '',
            online: canSeePresence(user, n) && Date.now() - (u.lastSeen || 0) < ONLINE_WINDOW,
            chat: privateChatKey(user, n),
          };
        })
        .sort((a, b) => String(a.nickname).localeCompare(String(b.nickname), 'zh'));
      sendJSON(res, 200, { contacts });
    });
  }

  // 加入 / 移出通讯录
  if (route === '/api/book' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const target = findUser(String(body.user || '').trim());
        if (!target) return sendJSON(res, 404, { error: '没有这个账号' });
        if (target === user) return sendJSON(res, 400, { error: '不能添加自己' });
        const add = body.add !== false;
        db.book[user] = db.book[user] || [];
        if (add) {
          if (!db.book[user].includes(target)) db.book[user].push(target);
        } else {
          db.book[user] = db.book[user].filter((n) => n !== target);
        }
        saveDB();
        sendJSON(res, 200, { ok: true, saved: add });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  /* ---------------- 备注 / 清空 / 删除会话 ---------------- */
  // 给某人设备注（空字符串=取消备注）
  if (route === '/api/remark' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const target = findUser(String(body.user || '').trim());
        if (!target) return sendJSON(res, 404, { error: '没有这个账号' });
        if (target === user) return sendJSON(res, 400, { error: '不能给自己设备注' });
        let remark = String(body.remark || '').trim();
        if (remark.length > 24) return sendJSON(res, 400, { error: '备注最多 24 个字' });
        db.remarks[user] = db.remarks[user] || {};
        if (remark) db.remarks[user][target] = remark;
        else delete db.remarks[user][target];
        saveDB();
        sendJSON(res, 200, { ok: true, remark });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  /* ---------- 密码锁：进入密码 + 单个聊天密码 ---------- */
  function lockStore(user) {
    db.locks[user] = db.locks[user] || { app: null, chats: {} };
    const L = db.locks[user];
    L.chats = L.chats || {};
    return L;
  }
  function codeMatches(rec, code) {
    if (!rec || !rec.salt || !rec.hash) return false;
    return safeEqual(hashSecret(String(code), rec.salt), rec.hash);
  }
  function makeCode(code) {
    const salt = makeSalt();
    return { salt, hash: hashSecret(String(code), salt) };
  }
  function badCode(code) {
    return !/^\d{6}$/.test(String(code || ''));
  }

  if (route === '/api/lock' && req.method === 'GET') {
    return withAuth((user) => {
      const L = db.locks[user] || { app: null, chats: {} };
      const chats = {};
      Object.keys(L.chats || {}).forEach((k) => { if (L.chats[k]) chats[k] = true; });
      sendJSON(res, 200, { app: !!L.app, chats });
    });
  }

  if (route === '/api/lock/app' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const L = lockStore(user);
        const oldCode = String(body.old || '');
        const code = String(body.code || '');
        if (body.clear) {
          if (L.app && !codeMatches(L.app, oldCode || code)) return sendJSON(res, 403, { error: '原密码不正确' });
          L.app = null;
          unlockMark(unlockKey, user, 'app');
          saveDB();
          return sendJSON(res, 200, { ok: true, app: false });
        }
        if (badCode(code)) return sendJSON(res, 400, { error: '密码要 6 位数字' });
        if (L.app && !codeMatches(L.app, oldCode)) return sendJSON(res, 403, { error: '原密码不正确' });
        L.app = makeCode(code);
        unlockMark(unlockKey, user, 'app');
        saveDB();
        sendJSON(res, 200, { ok: true, app: true });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  if (route === '/api/lock/app/verify' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const L = db.locks[user] || {};
        if (!L.app) return sendJSON(res, 200, { ok: true, app: false });
        if (!codeMatches(L.app, String(body.code || ''))) return sendJSON(res, 403, { error: '密码不对' });
        unlockMark(unlockKey, user, 'app');
        sendJSON(res, 200, { ok: true, app: true });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  if (route === '/api/lock/chat' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        let chat = String(body.chat || '');
        if (!chat && body.user) {
          const peer = findUser(String(body.user || '').trim());
          if (!peer) return sendJSON(res, 404, { error: '没有这个账号' });
          chat = privateChatKey(user, peer);
        }
        if (!chat) return sendJSON(res, 400, { error: '缺少会话' });
        if (!canAccess(user, chat)) return sendJSON(res, 403, { error: '不在这个会话里' });
        const L = lockStore(user);
        const oldCode = String(body.old || '');
        const code = String(body.code || '');
        if (body.clear) {
          if (L.chats[chat] && !codeMatches(L.chats[chat], oldCode || code)) return sendJSON(res, 403, { error: '原密码不正确' });
          delete L.chats[chat];
          unlockMark(unlockKey, user, 'chat', chat);
          saveDB();
          return sendJSON(res, 200, { ok: true, locked: false });
        }
        if (badCode(code)) return sendJSON(res, 400, { error: '密码要 6 位数字' });
        if (L.chats[chat] && !codeMatches(L.chats[chat], oldCode)) return sendJSON(res, 403, { error: '原密码不正确' });
        L.chats[chat] = makeCode(code);
        unlockMark(unlockKey, user, 'chat', chat);
        saveDB();
        sendJSON(res, 200, { ok: true, locked: true });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  /* 忘了 6 位密码时，用登录密码把这把锁拆掉（不然手机上一辈子进不去） */
  if (route === '/api/lock/app/reset' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const u = db.users[user];
        if (!u || !safeEqual(hashSecret(String(body.password || ''), u.salt), u.hash)) {
          return sendJSON(res, 403, { error: '登录密码不正确' });
        }
        const L = lockStore(user);
        L.app = null;
        unlockMark(unlockKey, user, 'app');
        saveDB();
        sendJSON(res, 200, { ok: true, app: false });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  if (route === '/api/lock/chat/reset' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const u = db.users[user];
        if (!u || !safeEqual(hashSecret(String(body.password || ''), u.salt), u.hash)) {
          return sendJSON(res, 403, { error: '登录密码不正确' });
        }
        let chat = String(body.chat || '');
        if (!chat && body.user) {
          const peer = findUser(String(body.user || '').trim());
          if (peer) chat = privateChatKey(user, peer);
        }
        const L = lockStore(user);
        if (chat) delete L.chats[chat];
        if (chat) unlockMark(unlockKey, user, 'chat', chat);
        saveDB();
        sendJSON(res, 200, { ok: true, locked: false });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  if (route === '/api/lock/chat/verify' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const chat = String(body.chat || '');
        const L = db.locks[user] || { chats: {} };
        const rec = (L.chats || {})[chat];
        if (!rec) return sendJSON(res, 200, { ok: true, locked: false });
        if (!codeMatches(rec, String(body.code || ''))) return sendJSON(res, 403, { error: '密码不对' });
        unlockMark(unlockKey, user, 'chat', chat);
        sendJSON(res, 200, { ok: true, locked: true });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 清空某个会话的聊天记录（只影响自己）
  if (route === '/api/chat/clear' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        let chat = String(body.chat || '');
        if (!chat && body.user) {
          const peer = findUser(String(body.user).trim());
          if (peer && peer !== user) chat = privateChatKey(user, peer);
        }
        if (!canAccess(user, chat)) return sendJSON(res, 403, { error: '没有权限' });
        let maxId = 0;
        db.messages.forEach((m) => { if (m.chat === chat && m.id > maxId) maxId = m.id; });
        db.clears[user] = db.clears[user] || {};
        db.clears[user][chat] = Math.max(db.clears[user][chat] || 0, maxId);
        db.reads[user] = db.reads[user] || {};
        db.reads[user][chat] = Math.max(db.reads[user][chat] || 0, maxId);
        // 主动清空说明还想留着这个会话，取消“已删除”标记
        if (chat.startsWith('p:')) {
          chat.slice(2).split('|').forEach((low) => {
            const real = findUser(low);
            if (real && db.hidden[user] && db.hidden[user][real]) delete db.hidden[user][real];
          });
        }
        saveDB();
        sendJSON(res, 200, { ok: true });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 删除会话：从我的列表移除 + 清空我这边聊天记录（对方不受影响）
  if (route === '/api/chat/delete' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const peer = findUser(String(body.user || '').trim());
        if (!peer) return sendJSON(res, 404, { error: '没有这个账号' });
        if (peer === user) return sendJSON(res, 400, { error: '不能删除自己' });
        const chat = privateChatKey(user, peer);
        let maxId = 0;
        db.messages.forEach((m) => { if (m.chat === chat && m.id > maxId) maxId = m.id; });
        db.clears[user] = db.clears[user] || {};
        db.clears[user][chat] = Math.max(db.clears[user][chat] || 0, maxId);
        db.hidden[user] = db.hidden[user] || {};
        db.hidden[user][peer] = Date.now();
        db.contacts[user] = (db.contacts[user] || []).filter((n) => n !== peer);
        db.reads[user] = db.reads[user] || {};
        db.reads[user][chat] = Math.max(db.reads[user][chat] || 0, maxId);
        saveDB();
        sendJSON(res, 200, { ok: true });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  /* ---------------- 消息操作 ---------------- */
  const EMOJIS = ['👍', '❤️', '😂', '😮', '😢', '🎉'];

  function msgById(raw) {
    const id = Number(raw) || 0;
    return db.messages.find((m) => m.id === id) || null;
  }

  // 编辑自己的文字消息
  if (route === '/api/message/edit' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const m = msgById(body.id);
        if (!m) return sendJSON(res, 404, { error: '消息不存在' });
        if (m && chatLockedFor(user, m.chat, unlockKey)) return sendJSON(res, 403, { error: '这个聊天已上锁，先输密码', lock: 'chat', chat: m.chat });
        if (m.from !== user) return sendJSON(res, 403, { error: '只能编辑自己的消息' });
        if (!canAccess(user, m.chat)) return sendJSON(res, 403, { error: '没有权限' });
        if (m.revokedAt) return sendJSON(res, 400, { error: '已撤回的消息不能编辑' });
        if ((m.kind || 'text') !== 'text') return sendJSON(res, 400, { error: '只能编辑文字消息' });
        const text = String(body.text || '').trim();
        if (!text) return sendJSON(res, 400, { error: '内容不能为空' });
        if (text.length > 1000) return sendJSON(res, 400, { error: '消息太长（最多 1000 字）' });
        m.text = text;
        m.editedAt = Date.now();
        saveDB();
        sendJSON(res, 200, { ok: true, message: m });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 撤回（10 分钟内）
  if (route === '/api/message/revoke' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const m = msgById(body.id);
        if (!m) return sendJSON(res, 404, { error: '消息不存在' });
        if (m && chatLockedFor(user, m.chat, unlockKey)) return sendJSON(res, 403, { error: '这个聊天已上锁，先输密码', lock: 'chat', chat: m.chat });
        if (m.from !== user) return sendJSON(res, 403, { error: '只能撤回自己的消息' });
        if (m.revokedAt) return sendJSON(res, 200, { ok: true, message: m });
        if (Date.now() - m.ts > 10 * 60 * 1000) return sendJSON(res, 400, { error: '超过 10 分钟不能撤回' });
        m.revokedAt = Date.now();
        m.text = '';
        delete m.meta;
        m.reactions = {};
        saveDB();
        sendJSON(res, 200, { ok: true, message: m });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 表情回应
  if (route === '/api/message/react' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const m = msgById(body.id);
        if (!m) return sendJSON(res, 404, { error: '消息不存在' });
        if (m && chatLockedFor(user, m.chat, unlockKey)) return sendJSON(res, 403, { error: '这个聊天已上锁，先输密码', lock: 'chat', chat: m.chat });
        if (!canAccess(user, m.chat)) return sendJSON(res, 403, { error: '没有权限' });
        const emoji = String(body.emoji || '');
        if (!EMOJIS.includes(emoji)) return sendJSON(res, 400, { error: '不支持的表情' });
        if (m.revokedAt) return sendJSON(res, 400, { error: '消息已撤回' });
        m.reactions = m.reactions || {};
        const list = m.reactions[emoji] || [];
        if (list.includes(user)) m.reactions[emoji] = list.filter((x) => x !== user);
        else m.reactions[emoji] = list.concat(user);
        if (!m.reactions[emoji].length) delete m.reactions[emoji];
        saveDB();
        sendJSON(res, 200, { ok: true, reactions: m.reactions });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 置顶 / 取消置顶消息
  if (route === '/api/message/pin' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const m = msgById(body.id);
        if (!m) return sendJSON(res, 404, { error: '消息不存在' });
        if (m && chatLockedFor(user, m.chat, unlockKey)) return sendJSON(res, 403, { error: '这个聊天已上锁，先输密码', lock: 'chat', chat: m.chat });
        if (!canAccess(user, m.chat)) return sendJSON(res, 403, { error: '没有权限' });
        if (isGroupChat(m.chat)) {
          const g = db.groups[m.chat.slice(2)];
          if (!isGroupAdmin(user, g)) return sendJSON(res, 403, { error: '只有群主和管理员可以置顶' });
          if (g.owner !== user && g.perm && g.perm.pin === false) return sendJSON(res, 403, { error: '管理员没有置顶权限' });
        }
        db.pins[m.chat] = db.pins[m.chat] || [];
        const on = body.on !== false;
        if (on) {
          if (!db.pins[m.chat].some((p) => p.id === m.id)) db.pins[m.chat].unshift({ id: m.id, by: user, ts: Date.now() });
          db.pins[m.chat] = db.pins[m.chat].slice(0, 10);
        } else {
          db.pins[m.chat] = db.pins[m.chat].filter((p) => p.id !== m.id);
        }
        saveDB();
        sendJSON(res, 200, { ok: true, pinned: on });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 聊天记录搜索（只搜我有权限的会话）
  if (route === '/api/searchmsg' && req.method === 'GET') {
    return withAuth((user) => {
      const q = (url.searchParams.get('q') || '').trim().toLowerCase();
      const only = url.searchParams.get('chat') || '';
      const from = findUser(url.searchParams.get('from') || '') || url.searchParams.get('from') || '';
      const kind = url.searchParams.get('kind') || '';
      const before = Number(url.searchParams.get('before') || 0);
      const after = Number(url.searchParams.get('after') || 0);
      const limit = Math.min(Math.max(Number(url.searchParams.get('limit') || 60), 1), 100);
      if (only && !canAccess(user, only)) return sendJSON(res, 403, { error: '没有权限' });
      if (only && chatLockedFor(user, only, unlockKey)) return sendJSON(res, 403, { error: '这个聊天已上锁，先输密码', lock: 'chat', chat: only });
      if (!q && !from && !kind) return sendJSON(res, 400, { error: '请输入搜索关键词或筛选条件' });
      const results = [];
      for (let i = db.messages.length - 1; i >= 0 && results.length < limit; i--) {
        const m = db.messages[i];
        if (m.revokedAt) continue;
        if (only && m.chat !== only) continue;
        if (!only && !canAccess(user, m.chat)) continue;
        if (chatLockedFor(user, m.chat, unlockKey)) continue;
        if (m.id <= clearCursor(user, m.chat)) continue;
        if (from && m.from !== from) continue;
        if (kind && (m.kind || 'text') !== kind) continue;
        if (before && m.ts > before) continue;
        if (after && m.ts < after) continue;
        const k = m.kind || 'text';
        let text = m.text || '';
        if (k === 'file' || k === 'voice' || k === 'image') text = (m.meta && m.meta.name) || '';
        if (q) {
          const hay = (text + ' ' + (m.meta && m.meta.name ? m.meta.name : '')).toLowerCase();
          if (hay.indexOf(q) < 0) continue;
        }
        results.push({
          id: m.id, chat: m.chat, chatLabel: chatLabelOf(user, m.chat),
          from: m.from, fromLabel: displayName(m.from), kind: k,
          text: String(text || '').slice(0, 300), ts: m.ts,
          purged: !!(m.meta && m.meta.purged),
          name: (m.meta && m.meta.name) || '',
        });
      }
      sendJSON(res, 200, { results });
    });
  }

  // 会话分组：新建
  if (route === '/api/folder/create' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const name = String(body.name || '').trim().slice(0, 12);
        const kind = body.kind === 'group' ? 'group' : 'user';
        if (!name) return sendJSON(res, 400, { error: '分组名不能为空' });
        db.folders[user] = db.folders[user] || [];
        if (db.folders[user].length >= 20) return sendJSON(res, 400, { error: '分组最多 20 个' });
        const f = {
          id: 'f' + Date.now().toString(36) + Math.floor(Math.random() * 1000),
          name,
          kind,
          items: cleanFolderItems(user, kind, body.items),
          ts: Date.now(),
        };
        db.folders[user].push(f);
        saveDB();
        sendJSON(res, 200, { ok: true, folder: f, folders: foldersOf(user) });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 会话分组：改名 / 改成员
  if (route === '/api/folder/update' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const id = String(body.id || '');
        const f = (db.folders[user] || []).find((x) => x && String(x.id) === id);
        if (!f) return sendJSON(res, 404, { error: '没有这个分组' });
        if (body.name !== undefined) {
          const name = String(body.name || '').trim().slice(0, 12);
          if (!name) return sendJSON(res, 400, { error: '分组名不能为空' });
          f.name = name;
        }
        if (body.items !== undefined) f.items = cleanFolderItems(user, f.kind === 'group' ? 'group' : 'user', body.items);
        f.ts = Date.now();
        saveDB();
        sendJSON(res, 200, { ok: true, folder: f, folders: foldersOf(user) });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 会话分组：删除
  if (route === '/api/folder/delete' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const id = String(body.id || '');
        const before = (db.folders[user] || []).length;
        db.folders[user] = (db.folders[user] || []).filter((x) => x && String(x.id) !== id);
        if (db.folders[user].length === before) return sendJSON(res, 404, { error: '没有这个分组' });
        saveDB();
        sendJSON(res, 200, { ok: true, folders: foldersOf(user) });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 聊天背景：读（打开会话时才取，避免每次轮询都拖一张大图）
  if (route === '/api/chatbg' && req.method === 'GET') {
    return withAuth((user) => {
      const chat = String(url.searchParams.get('chat') || '').trim();
      if (!chat || !canAccess(user, chat)) return sendJSON(res, 403, { error: '没有权限' });
      sendJSON(res, 200, { chat, bg: chatBgOf(user, chat), chatbg: chatBgChats(user) });
    });
  }

  // 聊天背景：保存（原图 + 取景参数）
  if (route === '/api/chatbg/set' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req, 9 * 1024 * 1024).then((body) => {
        const chat = String(body.chat || '').trim();
        if (!chat || !canAccess(user, chat)) return sendJSON(res, 403, { error: '没有权限' });
        const r = cleanChatBg(user, chat, body);
        if (r.error) return sendJSON(res, 400, { error: r.error });
        db.chatbg[user] = db.chatbg[user] || {};
        db.chatbg[user][chat] = r.bg;
        saveDB();
        sendJSON(res, 200, { ok: true, bg: r.bg, chatbg: chatBgChats(user) });
      }).catch(() => sendJSON(res, 400, { error: '图片太大或请求格式有误' }));
    });
  }

  // 聊天背景：清除
  if (route === '/api/chatbg/clear' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const chat = String(body.chat || '').trim();
        if (!chat) return sendJSON(res, 400, { error: '缺少会话' });
        if (db.chatbg[user]) delete db.chatbg[user][chat];
        saveDB();
        sendJSON(res, 200, { ok: true, chatbg: chatBgChats(user) });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 聊天置顶
  if (route === '/api/chat/pin' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const chat = String(body.chat || '');
        if (!canAccess(user, chat)) return sendJSON(res, 403, { error: '没有权限' });
        db.pinChat[user] = db.pinChat[user] || [];
        const on = body.on !== false;
        if (on) { if (!db.pinChat[user].includes(chat)) db.pinChat[user].push(chat); }
        else db.pinChat[user] = db.pinChat[user].filter((c) => c !== chat);
        saveDB();
        sendJSON(res, 200, { ok: true, pinned: on });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 归档
  if (route === '/api/chat/archive' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const chat = String(body.chat || '');
        if (!canAccess(user, chat)) return sendJSON(res, 403, { error: '没有权限' });
        db.archive[user] = db.archive[user] || [];
        const on = body.on !== false;
        if (on) { if (!db.archive[user].includes(chat)) db.archive[user].push(chat); }
        else db.archive[user] = db.archive[user].filter((c) => c !== chat);
        saveDB();
        sendJSON(res, 200, { ok: true, archived: on });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 免打扰（until: 0 永久 / 时间戳限时 / null 关闭）
  if (route === '/api/chat/mute' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const chat = String(body.chat || '');
        if (!canAccess(user, chat)) return sendJSON(res, 403, { error: '没有权限' });
        db.mute[user] = db.mute[user] || {};
        if (body.until === null || body.until === undefined || body.until === false) {
          delete db.mute[user][chat];
        } else {
          const until = Number(body.until) || 0;
          db.mute[user][chat] = until === 0 ? { forever: true, until: 0 } : { forever: false, until };
        }
        saveDB();
        sendJSON(res, 200, { ok: true, muted: muteInfo(user, chat) });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 标记已读
  if (route === '/api/chat/read' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const chat = String(body.chat || '');
        if (!canAccess(user, chat)) return sendJSON(res, 403, { error: '没有权限' });
        const last = lastMessageIn(chat, clearCursor(user, chat));
        db.reads[user] = db.reads[user] || {};
        db.reads[user][chat] = Math.max(db.reads[user][chat] || 0, last ? last.id : 0);
        saveDB();
        sendJSON(res, 200, { ok: true });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 个人状态
  if (route === '/api/status' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const allowed = ['online', 'busy', 'dnd', 'away', 'invisible', 'custom', ''];
        const kind = allowed.includes(body.kind) ? body.kind : 'online';
        const u = db.users[user];
        if (!kind) delete u.status;
        else {
          const text = String(body.text || '').trim().slice(0, 20);
          u.status = { kind, text: kind === 'custom' ? text : '', ts: Date.now() };
        }
        saveDB();
        sendJSON(res, 200, { ok: true, status: u.status || null });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  /* ---------------- 附属群 ---------------- */
  // 某个主群下「我加入的」附属群（别人建的我看不到）
  if (route === '/api/subgroups' && req.method === 'GET') {
    return withAuth((user) => {
      const pid = String(url.searchParams.get('parent') || '');
      const parent = db.groups[pid];
      if (!parent) return sendJSON(res, 404, { error: '没有这个群' });
      if (parent.parent) return sendJSON(res, 400, { error: '附属群内不能再建附属群' });
      if (!parent.members.includes(user)) return sendJSON(res, 403, { error: '不在这个群里' });
      const list = subGroupsOf(pid)
        .filter((id) => db.groups[id].members.includes(user))
        .map((id) => groupView(user, id, db.groups[id]))
        .sort(sortByLast);
      sendJSON(res, 200, { groups: list });
    });
  }

  // 创建附属群
  if (route === '/api/subgroups' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const pid = String(body.parent || '');
        const parent = db.groups[pid];
        if (!parent) return sendJSON(res, 404, { error: '没有这个群' });
        if (parent.parent) return sendJSON(res, 400, { error: '附属群内不能再建附属群' });
        if (!parent.members.includes(user)) return sendJSON(res, 403, { error: '不在这个群里' });
        const name = String(body.name || '').trim();
        if (!name || name.length > 20) return sendJSON(res, 400, { error: '群名称需要 1-20 个字' });
        const raw = Array.isArray(body.members) ? body.members : [];
        const members = [user];
        for (const m of raw) {
          const real = findUser(String(m || '').trim());
          if (!real || members.includes(real)) continue;
          if (!parent.members.includes(real)) return sendJSON(res, 400, { error: '只能邀请主群成员' });
          members.push(real);
        }
        if (members.length < 2) return sendJSON(res, 400, { error: '至少再选 1 个人' });
        // 附属群必须是主群的「真子集」：人数严格少于主群，不能等于或超过
        if (members.length >= parent.members.length) {
          return sendJSON(res, 400, {
            error: `附属群人数必须少于主群（主群 ${parent.members.length} 人，最多 ${parent.members.length - 1} 人）`,
          });
        }
        const id = String(db.nextGid++);
        db.groups[id] = {
          id, name, owner: user, members, admins: [], avatar: '', notice: '',
          createdAt: Date.now(), parent: pid,
        };
        saveDB();
        sendJSON(res, 200, { group: groupView(user, id, db.groups[id]) });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 「在聊天主页显示」开关（个人偏好，不是入群/退群）
  if (route === '/api/subgroups/show' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const g = db.groups[String(body.id || '')];
        if (!g || !g.parent) return sendJSON(res, 404, { error: '没有这个附属群' });
        if (!g.members.includes(user) || !stillInParent(user, g)) {
          return sendJSON(res, 403, { error: '没有权限' });
        }
        db.subShow[user] = db.subShow[user] || {};
        const show = body.show !== false;
        if (show) db.subShow[user][g.id] = true;
        else delete db.subShow[user][g.id];
        saveDB();
        sendJSON(res, 200, { ok: true, show });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 单个群详情（打开附属群时用）
  if (route === '/api/group' && req.method === 'GET') {
    return withAuth((user) => {
      const id = String(url.searchParams.get('id') || '');
      const g = db.groups[id];
      if (!g || !g.members.includes(user) || !stillInParent(user, g)) {
        return sendJSON(res, 404, { error: '没有这个群' });
      }
      if (chatLockedFor(user, 'g:' + id, unlockKey)) {
        return sendJSON(res, 403, { error: '这个群已上锁，先输密码', lock: 'chat', chat: 'g:' + id });
      }
      sendJSON(res, 200, { group: groupView(user, id, g) });
    });
  }

  /* ---------------- 群管理 ---------------- */
  // 改群名 / 群公告 / 群头像（群主、管理员）
  if (route === '/api/group/update' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const g = db.groups[String(body.id || '')];
        if (!g) return sendJSON(res, 404, { error: '没有这个群' });
        if (!g.members.includes(user)) return sendJSON(res, 403, { error: '不在这个群里' });
        if (!isGroupAdmin(user, g)) return sendJSON(res, 403, { error: '只有群主和管理员可以修改' });

        const isOwner = g.owner === user;
        const perm = g.perm || {};
        if ((typeof body.name === 'string' || body.avatar !== undefined) && !isOwner && perm.profile === false) {
          return sendJSON(res, 403, { error: '管理员没有修改群资料的权限' });
        }
        if (typeof body.notice === 'string' && !isOwner && perm.notice === false) {
          return sendJSON(res, 403, { error: '管理员没有修改群公告的权限' });
        }

        if (typeof body.name === 'string') {
          const name = body.name.trim();
          if (!name || name.length > 20) return sendJSON(res, 400, { error: '群名称需要 1-20 个字' });
          g.name = name;
        }
        if (typeof body.notice === 'string') {
          if (body.notice.length > 300) return sendJSON(res, 400, { error: '公告最多 300 字' });
          const text = body.notice.trim();
          if (text !== g.notice) {
            g.notice = text;
            g.noticeBy = text ? user : '';
            g.noticeAt = text ? Date.now() : 0;
            g.noticeHistory = g.noticeHistory || [];
            if (text) g.noticeHistory.unshift({ text, by: user, ts: Date.now() });
            g.noticeHistory = g.noticeHistory.slice(0, 20);
          }
        }
        if (body.noticePinned !== undefined) {
          if (!isOwner && perm.notice === false) return sendJSON(res, 403, { error: '管理员没有修改群公告的权限' });
          g.noticePinned = body.noticePinned !== false;
        }
        if (body.avatar !== undefined) {
          if (!validAvatar(body.avatar)) return sendJSON(res, 400, { error: '头像格式不支持' });
          g.avatar = body.avatar;
        }
        saveDB();
        sendJSON(res, 200, { ok: true });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 邀请 / 移除成员（群主、管理员）
  if (route === '/api/group/members' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const g = db.groups[String(body.id || '')];
        if (!g) return sendJSON(res, 404, { error: '没有这个群' });
        if (!g.members.includes(user)) return sendJSON(res, 403, { error: '不在这个群里' });
        const adds = Array.isArray(body.add) ? body.add : [];
        const removals = Array.isArray(body.remove) ? body.remove : [];
        const isOwner = g.owner === user;
        const perm = g.perm || {};
        if (removals.length && !isGroupAdmin(user, g)) {
          return sendJSON(res, 403, { error: '只有群主和管理员可以移除成员' });
        }
        if (removals.length && !isOwner && perm.remove === false) {
          return sendJSON(res, 403, { error: '管理员没有移除成员的权限' });
        }
        if (adds.length && !isOwner && perm.invite === false && isGroupAdmin(user, g)) {
          return sendJSON(res, 403, { error: '管理员没有邀请成员的权限' });
        }

        let addError = '';
        adds.forEach((raw) => {
          const real = findUser(String(raw || '').trim());
          if (!real || g.members.includes(real)) return;
          if (g.members.length >= 100) return;
          if (g.parent) {
            const p = db.groups[g.parent];
            if (!p || !p.members.includes(real)) { addError = '只能邀请主群成员'; return; }
            // 加进来之后必须仍然少于主群人数
            if (g.members.length + 1 >= p.members.length) {
              addError = `附属群人数必须少于主群（最多 ${p.members.length - 1} 人）`;
              return;
            }
          }
          g.members.push(real);
        });
        if (addError) { saveDB(); return sendJSON(res, 400, { error: addError, members: g.members }); }

        let dissolved = false;
        const failed = [];
        removals.forEach((raw) => {
          const real = findUser(String(raw || '').trim());
          if (!real) return;
          if (real === g.owner) { failed.push('不能移除群主'); return; }
          if (g.admins.includes(real) && g.owner !== user) { failed.push('只有群主能移除管理员'); return; }
          g.members = g.members.filter((m) => m !== real);
          g.admins = g.admins.filter((a) => a !== real);
          // 被移出主群的人，同时失去该主群下所有附属群
          if (!g.parent) leaveSubgroups(real, g.id);
        });

        if (g.members.length < 2) {
          dissolved = true;
          dissolveGroup(g.id);
        }
        saveDB();
        if (failed.length) return sendJSON(res, 400, { error: failed[0], dissolved, members: dissolved ? [] : g.members });
        sendJSON(res, 200, { ok: true, dissolved, members: dissolved ? [] : g.members });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 设置 / 取消群管理员（只有群主，最多 5 位）
  if (route === '/api/group/admin' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const g = db.groups[String(body.id || '')];
        if (!g) return sendJSON(res, 404, { error: '没有这个群' });
        if (g.owner !== user) return sendJSON(res, 403, { error: '只有群主可以设置管理员' });
        const target = findUser(String(body.user || '').trim());
        if (!target || !g.members.includes(target) || target === g.owner) {
          return sendJSON(res, 400, { error: '这个人不在群里' });
        }
        g.admins = g.admins || [];
        const on = body.on !== false;
        if (on) {
          if (g.admins.includes(target)) return sendJSON(res, 200, { ok: true, admins: g.admins });
          const cap = g.parent ? 3 : 5;
          if (g.admins.length >= cap) {
            return sendJSON(res, 400, { error: '管理员最多 ' + cap + ' 位' });
          }
          g.admins.push(target);
        } else {
          g.admins = g.admins.filter((a) => a !== target);
        }
        saveDB();
        sendJSON(res, 200, { ok: true, admins: g.admins });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 转让群主（只有现任群主可以发起，转完自己变成普通成员）
  if (route === '/api/group/transfer' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const g = db.groups[String(body.id || '')];
        if (!g) return sendJSON(res, 404, { error: '没有这个群' });
        if (g.owner !== user) return sendJSON(res, 403, { error: '只有群主可以转让群主' });
        const target = findUser(String(body.user || '').trim());
        if (!target || !g.members.includes(target)) return sendJSON(res, 400, { error: '这个人不在群里' });
        if (target === g.owner) return sendJSON(res, 400, { error: '对方已经是群主了' });
        g.owner = target;
        g.admins = (g.admins || []).filter((a) => a !== target);   // 新群主不占管理员名额
        if (!g.admins.includes(user) && g.admins.length < (g.parent ? 3 : 5)) g.admins.push(user);  // 原群主留任管理员，方便交接
        saveDB();
        sendJSON(res, 200, { ok: true, owner: g.owner, admins: g.admins });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // @ 标签：把自己的成员分组存下来，输入 @ 时整组一次喊出来
  if (route === '/api/at/tags') {
    return withAuth((user) => {
      if (req.method === 'GET') {
        const gid = String(url.searchParams.get('group') || '');
        const g = db.groups[gid];
        if (!g || !g.members.includes(user)) return sendJSON(res, 403, { error: '不在这个群里' });
        const mine = (db.atTags[user] && db.atTags[user][gid]) || [];
        const others = [];
        const mineMap = db.atTags[user] || {};
        Object.keys(mineMap).forEach((otherId) => {
          if (otherId === gid) return;
          const og = db.groups[otherId];
          if (!og || !og.members.includes(user)) return;
          const tags = (mineMap[otherId] || []).map((t) => {
            const kept = (t.members || []).filter((m) => g.members.includes(m));
            return {
              id: t.id, name: t.name, members: kept,
              total: (t.members || []).length, skipped: (t.members || []).length - kept.length,
            };
          }).filter((t) => t.members.length);
          if (tags.length) others.push({ id: og.id, name: og.name, tags });
        });
        return sendJSON(res, 200, { tags: mine, others });
      }
      if (req.method === 'POST') {
        return readBody(req).then((body) => {
          const gid = String(body.group || '');
          const g = db.groups[gid];
          if (!g || !g.members.includes(user)) return sendJSON(res, 403, { error: '不在这个群里' });
          const raw = Array.isArray(body.tags) ? body.tags : [];
          if (raw.length > 10) return sendJSON(res, 400, { error: '一个群最多 10 个标签' });
          const out = [];
          raw.forEach((t, i) => {
            const name = String((t && t.name) || '').trim().slice(0, 12);
            if (!name) return;
            const members = [];
            (Array.isArray(t && t.members) ? t.members : []).slice(0, 80).forEach((one) => {
              const real = findUser(String(one || '').slice(0, 40));
              if (real && real !== user && g.members.includes(real) && members.indexOf(real) < 0) members.push(real);
            });
            if (!members.length) return;
            out.push({ id: String((t && t.id) || ('t' + Date.now().toString(36) + i)), name, members });
          });
          db.atTags[user] = db.atTags[user] || {};
          if (out.length) db.atTags[user][gid] = out;
          else delete db.atTags[user][gid];
          saveDB();
          sendJSON(res, 200, { ok: true, tags: out });
        }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
      }
      sendJSON(res, 405, { error: '方法不支持' });
    });
  }

  // 退出群聊（群主不行，得先解散）
  if (route === '/api/group/leave' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const id = String(body.id || '');
        const g = db.groups[id];
        if (!g) return sendJSON(res, 404, { error: '没有这个群' });
        if (!g.members.includes(user)) return sendJSON(res, 403, { error: '不在这个群里' });
        if (g.owner === user) return sendJSON(res, 400, { error: '群主不能退出，请解散群聊' });
        g.members = g.members.filter((m) => m !== user);
        g.admins = (g.admins || []).filter((a) => a !== user);
        // 退出主群 → 原子性地退出它下面所有附属群（服务端执行，绕不过去）
        if (!g.parent) leaveSubgroups(user, id);
        let dissolved = false;
        if (g.members.length < 2) {
          dissolved = true;
          if (!g.parent) leaveSubgroups(user, id);
          dissolveGroup(id);
        }
        if (db.reads[user]) delete db.reads[user]['g:' + id];
        saveDB();
        sendJSON(res, 200, { ok: true, dissolved });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 解散群聊（只有群主）
  if (route === '/api/group/dissolve' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const id = String(body.id || '');
        const g = db.groups[id];
        if (!g) return sendJSON(res, 404, { error: '没有这个群' });
        if (g.owner !== user) return sendJSON(res, 403, { error: '只有群主可以解散群' });
        dissolveGroup(id);
        saveDB();
        sendJSON(res, 200, { ok: true });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  /* ---------------- 群扩展：保存到通讯录 / 权限 / 媒体 / 邀请 / 申请 / 临时群 ---------------- */
  // 保存群聊到通讯录
  if (route === '/api/group/book' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const id = String(body.id || '');
        const g = db.groups[id];
        if (!g || !g.members.includes(user) || !stillInParent(user, g)) {
          return sendJSON(res, 404, { error: '没有这个群' });
        }
        db.groupBook[user] = db.groupBook[user] || [];
        const on = body.on !== false;
        if (on) { if (!db.groupBook[user].includes(id)) db.groupBook[user].push(id); }
        else db.groupBook[user] = db.groupBook[user].filter((x) => x !== id);
        saveDB();
        sendJSON(res, 200, { ok: true, saved: on });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 管理员权限细分（群主）
  if (route === '/api/group/perm' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const g = db.groups[String(body.id || '')];
        if (!g) return sendJSON(res, 404, { error: '没有这个群' });
        if (g.owner !== user) return sendJSON(res, 403, { error: '只有群主可以设置权限' });
        const key = String(body.key || '');
        if (!['invite', 'remove', 'notice', 'profile', 'pin'].includes(key)) {
          return sendJSON(res, 400, { error: '不支持的权限项' });
        }
        g.perm = g.perm || {};
        g.perm[key] = body.on !== false;
        saveDB();
        sendJSON(res, 200, { ok: true, perm: g.perm });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 群媒体资料：图片 / 文件 / 链接
  if (route === '/api/group/media' && req.method === 'GET') {
    return withAuth((user) => {
      const id = String(url.searchParams.get('id') || '');
      const g = db.groups[id];
      if (!g || !g.members.includes(user) || !stillInParent(user, g)) {
        return sendJSON(res, 404, { error: '没有这个群' });
      }
      const chat = 'g:' + id;
      if (chatLockedFor(user, chat, unlockKey)) return sendJSON(res, 403, { error: '这个群已上锁，先输密码', lock: 'chat', chat });
      const floor = clearCursor(user, chat);
      const images = [];
      const files = [];
      const links = [];
      db.messages.forEach((m) => {
        if (m.chat !== chat || m.id <= floor || m.revokedAt) return;
        if (!m.meta || !m.meta.data) return;   // 已清理的媒体不进列表
        if (m.kind === 'image') images.push({ id: m.id, ts: m.ts, from: m.from, data: m.meta && m.meta.data });
        else if (m.kind === 'file') files.push({ id: m.id, ts: m.ts, from: m.from, name: (m.meta && m.meta.name) || '文件', size: (m.meta && m.meta.size) || 0, data: (m.meta && m.meta.data) || '' });
        else if ((m.kind || 'text') === 'text' && /https?:\/\/\S+/.test(m.text || '')) {
          links.push({ id: m.id, ts: m.ts, from: m.from, text: m.text });
        }
      });
      sendJSON(res, 200, {
        images: images.slice(-60).reverse(),
        files: files.slice(-60).reverse(),
        links: links.slice(-60).reverse(),
      });
    });
  }

  // 生成群邀请链接
  if (route === '/api/invite/create' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const g = db.groups[String(body.id || '')];
        if (!g) return sendJSON(res, 404, { error: '没有这个群' });
        if (!g.members.includes(user)) return sendJSON(res, 403, { error: '不在这个群里' });
        if (!isGroupAdmin(user, g)) return sendJSON(res, 403, { error: '只有群主和管理员可以生成邀请链接' });
        if (g.owner !== user && g.perm && g.perm.invite === false) return sendJSON(res, 403, { error: '管理员没有邀请权限' });
        const hours = Math.min(Math.max(Number(body.hours) || 24, 1), 24 * 30);
        const maxUses = Math.min(Math.max(Number(body.maxUses) || 0, 0), 500);
        const code = crypto.randomBytes(5).toString('hex');
        db.invites[code] = {
          code, gid: g.id, by: user, createdAt: Date.now(),
          expiresAt: Date.now() + hours * 3600 * 1000,
          maxUses, uses: 0, needApprove: body.needApprove === true,
        };
        saveDB();
        sendJSON(res, 200, { ok: true, code, invite: db.invites[code] });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 邀请链接列表（群主 / 管理员）
  if (route === '/api/invite/list' && req.method === 'GET') {
    return withAuth((user) => {
      const id = String(url.searchParams.get('id') || '');
      const g = db.groups[id];
      if (!g || !isGroupAdmin(user, g)) return sendJSON(res, 403, { error: '没有权限' });
      if (g.owner !== user && g.perm && g.perm.invite === false) return sendJSON(res, 403, { error: '管理员没有邀请权限' });
      const list = Object.keys(db.invites).map((code) => db.invites[code])
        .filter((inv) => inv.gid === id)
        .sort((a, b) => b.createdAt - a.createdAt)
        .map((inv) => ({
          code: inv.code, createdAt: inv.createdAt, expiresAt: inv.expiresAt,
          uses: inv.uses || 0, maxUses: inv.maxUses || 0, needApprove: !!inv.needApprove,
          active: inv.expiresAt > Date.now() && (!inv.maxUses || (inv.uses || 0) < inv.maxUses),
        }));
      sendJSON(res, 200, { invites: list });
    });
  }

  // 撤销邀请链接
  if (route === '/api/invite/revoke' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const code = String(body.code || '');
        const inv = db.invites[code];
        if (!inv) return sendJSON(res, 404, { error: '邀请链接不存在' });
        const g = db.groups[inv.gid];
        if (!g || !isGroupAdmin(user, g)) return sendJSON(res, 403, { error: '没有权限' });
        if (g.owner !== user && g.perm && g.perm.invite === false) return sendJSON(res, 403, { error: '管理员没有邀请权限' });
        delete db.invites[code];
        saveDB();
        sendJSON(res, 200, { ok: true });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 查看邀请
  if (route === '/api/invite' && req.method === 'GET') {
    return withAuth((user) => {
      const code = String(url.searchParams.get('code') || '');
      const inv = db.invites[code];
      if (!inv) return sendJSON(res, 404, { error: '邀请链接无效' });
      const g = db.groups[inv.gid];
      if (!g) return sendJSON(res, 404, { error: '群已解散' });
      if (inv.expiresAt < Date.now()) return sendJSON(res, 410, { error: '邀请链接已过期' });
      if (inv.maxUses && inv.uses >= inv.maxUses) return sendJSON(res, 410, { error: '邀请链接已用完' });
      const parent = g.parent ? db.groups[g.parent] : null;
      let block = '';
      if (!g.members.includes(user) && parent && !parent.members.includes(user)) block = '需要先加入主群「' + parent.name + '」才能加入这个附属群';
      if (!g.members.includes(user) && g.members.length >= 100) block = '群成员已满';
      if (!g.members.includes(user) && parent && parent.members.includes(user) && g.members.length + 1 >= parent.members.length) {
        block = `附属群人数必须少于主群（最多 ${parent.members.length - 1} 人）`;
      }
      sendJSON(res, 200, {
        group: {
          id: g.id, name: g.name, avatar: g.avatar || '', members: g.members.length,
          notice: g.notice || '', owner: displayName(g.owner), isSub: !!g.parent,
          parentName: parent ? parent.name : '',
        },
        needApprove: !!inv.needApprove,
        joined: g.members.includes(user),
        block,
      });
    });
  }

  // 通过邀请加入
  if (route === '/api/invite/join' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const code = String(body.code || '');
        const inv = db.invites[code];
        if (!inv) return sendJSON(res, 404, { error: '邀请链接无效' });
        const g = db.groups[inv.gid];
        if (!g) return sendJSON(res, 404, { error: '群已解散' });
        if (inv.expiresAt < Date.now()) return sendJSON(res, 410, { error: '邀请链接已过期' });
        if (inv.maxUses && inv.uses >= inv.maxUses) return sendJSON(res, 410, { error: '邀请链接已用完' });
        if (g.members.includes(user)) return sendJSON(res, 200, { ok: true, joined: true, id: g.id });
        if (g.members.length >= 100) return sendJSON(res, 400, { error: '群成员已满' });
        if (g.parent) {
          const p = db.groups[g.parent];
          if (!p || !p.members.includes(user)) return sendJSON(res, 403, { error: '需要先加入主群才能加入附属群' });
          if (g.members.length + 1 >= p.members.length) {
            return sendJSON(res, 400, { error: `附属群人数必须少于主群（最多 ${p.members.length - 1} 人）` });
          }
        }
        if (inv.needApprove) {
          db.joinReq[g.id] = db.joinReq[g.id] || [];
          if (!db.joinReq[g.id].some((r) => r.user === user)) db.joinReq[g.id].push({ user, ts: Date.now() });
          saveDB();
          return sendJSON(res, 200, { ok: true, pending: true, id: g.id });
        }
        g.members.push(user);
        inv.uses += 1;
        db.contacts[user] = db.contacts[user] || [];
        saveDB();
        sendJSON(res, 200, { ok: true, joined: true, id: g.id });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 入群申请列表 / 审批
  if (route === '/api/group/requests' && req.method === 'GET') {
    return withAuth((user) => {
      const id = String(url.searchParams.get('id') || '');
      const g = db.groups[id];
      if (!g || !isGroupAdmin(user, g)) return sendJSON(res, 403, { error: '没有权限' });
      const list = (db.joinReq[id] || []).filter((r) => db.users[r.user]).map((r) => ({
        user: r.user, nickname: displayName(r.user), avatar: (db.users[r.user] || {}).avatar || '', ts: r.ts,
      }));
      sendJSON(res, 200, { requests: list });
    });
  }
  if (route === '/api/group/requests' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const id = String(body.id || '');
        const g = db.groups[id];
        if (!g || !isGroupAdmin(user, g)) return sendJSON(res, 403, { error: '没有权限' });
        if (g.owner !== user && g.perm && g.perm.invite === false) return sendJSON(res, 403, { error: '管理员没有邀请权限' });
        const target = findUser(String(body.user || '').trim());
        if (!target) return sendJSON(res, 404, { error: '没有这个账号' });
        db.joinReq[id] = (db.joinReq[id] || []).filter((r) => r.user !== target);
        if (body.on !== false && !g.members.includes(target)) {
          if (g.members.length >= 100) return sendJSON(res, 400, { error: '群成员已满' });
          g.members.push(target);
        }
        saveDB();
        sendJSON(res, 200, { ok: true });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  // 临时群（到期自动解散，消息一并删除）
  if (route === '/api/temp' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const name = String(body.name || '').trim() || '临时聊天';
        if (name.length > 20) return sendJSON(res, 400, { error: '名称最多 20 字' });
        const hours = Math.min(Math.max(Number(body.hours) || 24, 1), 24 * 7);
        const raw = Array.isArray(body.members) ? body.members : [];
        const members = [user];
        raw.forEach((m) => {
          const real = findUser(String(m || '').trim());
          if (real && !members.includes(real)) members.push(real);
        });
        if (members.length < 2) return sendJSON(res, 400, { error: '至少再选 1 个人' });
        const id = String(db.nextGid++);
        db.groups[id] = {
          id, name, owner: user, members, admins: [], avatar: '', notice: '',
          createdAt: Date.now(), parent: null, temp: true,
          expiresAt: Date.now() + hours * 3600 * 1000,
        };
        saveDB();
        sendJSON(res, 200, { group: groupView(user, id, db.groups[id]) });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  /* ---------------- 管理员接口 ---------------- */
  if (route === '/api/admin/status' && req.method === 'GET') {
    return sendJSON(res, 200, { enabled: !!ADMIN_KEY });
  }

  if (route === '/api/admin/login' && req.method === 'POST') {
    return readBody(req).then((body) => {
      if (!ADMIN_KEY) {
        return sendJSON(res, 403, { error: '服务器没设管理员密码（环境变量 ADMIN_KEY）' });
      }
      const now = Date.now();
      if (adminGuard.until > now) {
        const left = Math.ceil((adminGuard.until - now) / 60000);
        return sendJSON(res, 429, { error: `试错太多次，${left} 分钟后再来` });
      }
      const key = String(body.key || '');
      const a = crypto.createHash('sha256').update(key).digest();
      const b = crypto.createHash('sha256').update(ADMIN_KEY).digest();
      if (!crypto.timingSafeEqual(a, b)) {
        adminGuard.fails += 1;
        if (adminGuard.fails >= 5) {
          adminGuard.fails = 0;
          adminGuard.until = now + 10 * 60 * 1000;
        }
        return sendJSON(res, 401, { error: '管理员密码不正确' });
      }
      adminGuard.fails = 0;
      const token = crypto.randomBytes(20).toString('hex');
      adminSessions.set(token, now);
      sendJSON(res, 200, { ok: true, token });
    }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
  }

  if (route === '/api/admin/users' && req.method === 'GET') {
    if (!adminOk(req)) return sendJSON(res, 401, { error: '请先输入管理员密码' });
    const users = Object.keys(db.users)
      .map((n) => {
        const u = db.users[n];
        return {
          username: n,
          nickname: u.nickname || n,
          avatar: u.avatar || '',
          createdAt: u.createdAt || 0,
          lastSeen: u.lastSeen || 0,
          messages: db.messages.filter((m) => m.from === n).length,
        };
      })
      .sort((a, b) => a.createdAt - b.createdAt);
    return sendJSON(res, 200, {
      users,
      totals: { users: users.length, messages: db.messages.length, groups: Object.keys(db.groups).length },
    });
  }

  if (route === '/api/admin/delete' && req.method === 'POST') {
    if (!adminOk(req)) return sendJSON(res, 401, { error: '请先输入管理员密码' });
    return readBody(req).then((body) => {
      const name = String(body.username || '').trim();
      if (!deleteUserAccount(name)) return sendJSON(res, 404, { error: '没有这个账号' });
      sendJSON(res, 200, { ok: true, username: name });
    }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
  }

  if (route === '/api/admin/clear' && req.method === 'POST') {
    if (!adminOk(req)) return sendJSON(res, 401, { error: '请先输入管理员密码' });
    clearAllAccounts();
    return sendJSON(res, 200, { ok: true });
  }

  /* 整站数据导出：换服务器时把 db 原样带走（账号、群、消息、图片都在里面） */
  if (route === '/api/admin/export' && req.method === 'GET') {
    if (!adminOk(req)) return sendJSON(res, 401, { error: '请先输入管理员密码' });
    const stamp = new Date().toISOString().slice(0, 10);
    const body = JSON.stringify({ _pulse: 'backup', at: Date.now(), db });
    res.writeHead(200, {
      'Content-Type': 'application/json; charset=utf-8',
      'Content-Disposition': `attachment; filename="pulse-db-${stamp}.json"`,
      'Cache-Control': 'no-store',
      'Content-Length': Buffer.byteLength(body),
    });
    return res.end(body);
  }

  /* 整站数据导入：直接覆盖当前数据库（先写盘、再写 Redis），用于迁移/恢复 */
  if (route === '/api/admin/import' && req.method === 'POST') {
    if (!adminOk(req)) return sendJSON(res, 401, { error: '请先输入管理员密码' });
    return readBody(req, 64 * 1024 * 1024).then((body) => {
      const income = body && body.db && typeof body.db === 'object' ? body.db : body;
      if (!income || typeof income !== 'object' || !income.users || typeof income.users !== 'object') {
        return sendJSON(res, 400, { error: '不是有效的备份文件' });
      }
      db = Object.assign({
        users: {}, messages: [], groups: {}, sessions: {}, reads: {},
        nextId: 1, nextGid: 1, saved: {}, scheduled: [], polls: {},
      }, income);
      normalizeDB();
      saveDB();
      sendJSON(res, 200, {
        ok: true,
        totals: {
          users: Object.keys(db.users).length,
          messages: db.messages.length,
          groups: Object.keys(db.groups).length,
        },
      });
    }).catch((e) => {
      const tooBig = e && e.message === 'too large';
      sendJSON(res, tooBig ? 413 : 400, { error: tooBig ? '备份文件太大（上限 64MB）' : '请求格式有误' });
    });
  }

  return sendJSON(res, 404, { error: '接口不存在' });
}

/* ---------------- 桌面图标：WebClip 描述文件 ---------------- */
/* 老 iOS（6~10）用「添加到主屏幕」只能拿网页截图当图标；
   这里给一个 .mobileconfig，装完直接生成带正确图标的全屏 WebClip，还能锁成不可删除 */
const WEBICON_CACHE = { light: null, standard: null };
function readIcon(nameList) {
  for (const name of nameList) {
    try {
      return fs.readFileSync(path.join(ROOT, name)).toString('base64');
    } catch (e) { /* 试下一个 */ }
  }
  return '';
}
// 老 iOS 对带透明通道或尺寸不匹配的 PNG 会渲染成白块，所以两版分开取图标：
// 轻量版用 114（iPhone 4S 原生），标准版用 180（iPhone 6 之后的 3 倍屏）
function webClipIconBase64(kind) {
  const key = kind === 'standard' ? 'standard' : 'light';
  if (WEBICON_CACHE[key] !== null) return WEBICON_CACHE[key];
  WEBICON_CACHE[key] = key === 'standard'
    ? readIcon(['apple-touch-icon-180.png', 'apple-touch-icon-144.png', 'webclip-icon.png'])
    : readIcon(['webclip-icon.png', 'apple-touch-icon-114.png', 'apple-touch-icon-144.png']);
  return WEBICON_CACHE[key];
}

// 两套固定 UUID：重复安装只会覆盖自己那份，不会在「描述文件」里堆一堆
const WEBCLIPS = {
  light: {
    uuid: '6C1F0E4A-2D3B-4E0F-9C11-7B1D2F3A4C01',
    profileUuid: '6C1F0E4A-2D3B-4E0F-9C11-7B1D2F3A4C02',
    identifier: 'com.pulse.webclip.light',
    profileIdentifier: 'com.pulse.webclip.profile',
    path: '/light.html',
    suffix: '（轻量版）',
  },
  standard: {
    uuid: '6C1F0E4A-2D3B-4E0F-9C11-7B1D2F3A4C11',
    profileUuid: '6C1F0E4A-2D3B-4E0F-9C11-7B1D2F3A4C12',
    identifier: 'com.pulse.webclip.standard',
    profileIdentifier: 'com.pulse.webclip.profile.standard',
    path: '/',
    suffix: '（标准版）',
  },
};

function buildWebClip(origin, label, kind) {
  const cfg = WEBCLIPS[kind === 'standard' ? 'standard' : 'light'];
  const icon = webClipIconBase64(kind);
  const title = String(label || 'PULSE').slice(0, 12);
  const target = origin + cfg.path;
  return `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>PayloadContent</key>
	<array>
		<dict>
			<key>PayloadType</key>
			<string>com.apple.webClip.managed</string>
			<key>PayloadIdentifier</key>
			<string>${cfg.identifier}</string>
			<key>PayloadUUID</key>
			<string>${cfg.uuid}</string>
			<key>PayloadVersion</key>
			<integer>1</integer>
			<key>Label</key>
			<string>${title}</string>
			<key>URL</key>
			<string>${target}</string>
			<key>FullScreen</key>
			<true/>
			<key>IsRemovable</key>
			<true/>
			<key>Precomposed</key>
			<true/>
			${icon ? `<key>Icon</key>
			<data>${icon}</data>` : ''}
		</dict>
	</array>
	<key>PayloadDisplayName</key>
	<string>${title} 桌面图标${cfg.suffix}</string>
	<key>PayloadDescription</key>
	<string>在桌面生成 ${title} 的全屏图标，打开即用，不经过 Safari 地址栏</string>
	<key>PayloadIdentifier</key>
	<string>${cfg.profileIdentifier}</string>
	<key>PayloadOrganization</key>
	<string>PULSE</string>
	<key>PayloadType</key>
	<string>Configuration</string>
	<key>PayloadUUID</key>
	<string>${cfg.profileUuid}</string>
	<key>PayloadVersion</key>
	<integer>1</integer>
</dict>
</plist>
`;
}

/* ---------------- 静态文件 ---------------- */
/* 有些下载渠道会在 HTML 末尾注入「豆包 AI 生成」水印（77KB 的 svg），这里在服务端直接剥掉 */
function stripPageWatermark(html) {
  if (typeof html !== 'string' || html.indexOf('data-html-page-server-download-watermark') < 0) return html;
  return html.replace(/<div[^>]*data-html-page-server-download-watermark[^>]*>[\s\S]*?<\/div>/gi, '');
}

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.webp': 'image/webp',
  '.svg': 'image/svg+xml',
  '.ico': 'image/x-icon',
  '.webmanifest': 'application/manifest+json; charset=utf-8',
  '.mobileconfig': 'application/x-apple-aspen-config; charset=utf-8',
};

const server = http.createServer((req, res) => {
  res._pulseReq = req;   // 老版本 Node 没有 res.req，这里自己挂一份，gzip 判断要用
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname.startsWith('/api/')) return handleApi(req, res, url);
  if (url.pathname === '/favicon.ico') {
    res.writeHead(204);
    return res.end();
  }
  // 桌面图标描述文件：/pulse.mobileconfig 是轻量版（老设备），
  // /pulse-standard.mobileconfig 是标准版（现在的 iOS / iPadOS）
  const clipKind = {
    '/pulse.mobileconfig': 'light',
    '/PULSE.mobileconfig': 'light',
    '/pulse-standard.mobileconfig': 'standard',
    '/PULSE-standard.mobileconfig': 'standard',
    '/pulse-full.mobileconfig': 'standard',
  }[url.pathname];
  if (clipKind) {
    const xfp = req.headers['x-forwarded-proto'];
    const proto = xfp ? (String(xfp).split(',')[0].trim() || 'https') : (req.socket && req.socket.encrypted ? 'https' : 'http');
    const host = String(req.headers.host || 'localhost');
    const origin = proto + '://' + host;
    const name = clipKind === 'standard' ? 'PULSE-standard.mobileconfig' : 'PULSE.mobileconfig';
    const body = Buffer.from(buildWebClip(origin, 'PULSE', clipKind), 'utf8');
    res.writeHead(200, {
      'Content-Type': 'application/x-apple-aspen-config; charset=utf-8',
      'Content-Disposition': `attachment; filename="${name}"`,
      'Content-Length': body.length,
      'Cache-Control': 'no-store',
    });
    return res.end(body);
  }
  const ua = String(req.headers['user-agent'] || '');
  let oldUa = /Android [1-4]\.[0-9]/i.test(ua);
  const ios = /(?:iPhone OS|CPU OS) (\d+)_(\d+)/i.exec(ua);
  if (ios) {
    const major = Number(ios[1]);
    const minor = Number(ios[2]);
    if (major < 14 || (major === 14 && minor === 0)) oldUa = true;
  }
  const oldChrome = /Android.*Chrome\/(\d+)/i.exec(ua);
  if (oldChrome && Number(oldChrome[1]) < 87) oldUa = true;
  const oldFirefox = /Android.*Firefox\/(\d+)/i.exec(ua);
  if (oldFirefox && Number(oldFirefox[1]) < 66) oldUa = true;
  const oldSamsung = /SamsungBrowser\/(\d+)/i.exec(ua);
  if (oldSamsung && Number(oldSamsung[1]) < 15) oldUa = true;
  if (url.pathname === '/' && oldUa) {
    res.writeHead(302, { Location: '/light.html', 'Cache-Control': 'no-store' });
    return res.end();
  }
  // 轻量版统一叫 light.html；旧名字一律 302 过去
  if (url.pathname === '/light' || url.pathname === '/light/' ||
      url.pathname === '/lite' || url.pathname === '/lite/' || url.pathname === '/lite.html' ||
      url.pathname === '/Lite.html' || url.pathname === '/LITE.html' ||
      url.pathname === '/legacy' || url.pathname === '/legacy/' || url.pathname === '/legacy.html') {
    res.writeHead(302, { Location: '/light.html', 'Cache-Control': 'no-store' });
    return res.end();
  }
  // 上一版用过的临时文件名，访问到就回标准版首页
  if (url.pathname === '/app.html' || url.pathname === '/index') {
    res.writeHead(302, { Location: '/', 'Cache-Control': 'no-store' });
    return res.end();
  }

  // 安全：data/ 里有 db.json（密码哈希 + 全部聊天记录），源码也不给直接下载
  if (url.pathname === '/data' || url.pathname.indexOf('/data/') === 0 ||
      url.pathname === '/server.js' || url.pathname === '/package.json') {
    res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
    return res.end('404 Not Found');
  }
  let file = url.pathname === '/' ? '/index.html' : url.pathname;
  file = path.join(ROOT, file);
  if (!file.startsWith(ROOT)) {
    res.writeHead(403);
    return res.end('forbidden');
  }
  fs.readFile(file, (err, data) => {
    if (err) {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
      return res.end('404 Not Found');
    }
    const ext = path.extname(file);
    if (ext === '.html') {
      const clean = stripPageWatermark(data.toString('utf8'));
      if (clean.length !== data.length) data = Buffer.from(clean, 'utf8');
    }
    const noStore = ext === '.html' || ext === '.webmanifest' || path.basename(file) === 'sw.js';
    res.writeHead(200, {
      'Content-Type': MIME[ext] || 'application/octet-stream',
      'Cache-Control': noStore ? 'no-store, must-revalidate' : 'public, max-age=86400',
      Pragma: 'no-cache',
      ...(path.basename(file) === 'sw.js' ? { 'Service-Worker-Allowed': '/' } : {}),
    });
    res.end(data);
  });
});

(async function start() {
  loadDB();
  await initRedis();
  if (droppedPeerCovers) {
    // v10 起不再支持「替好友换背景」，顺手清掉老数据，释放 Key Value 空间
    saveDB();
    droppedPeerCovers = false;
    console.log('[存储] 已清理旧的好友背景覆盖数据');
  }
  server.listen(PORT, () => {
    console.log(`聊天室已启动：http://localhost:${PORT}`);
  });
  // 定时消息：每 15 秒扫一次；Render 免费实例休眠时不会执行，醒来后会补发已过期的
  setTimeout(runScheduled, 1500);
  setInterval(runScheduled, 15000);
})();