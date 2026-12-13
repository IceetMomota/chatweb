/**
 * 极简聊天室（私聊 + 群聊）—— 零依赖 Node.js 服务端
 * 启动：node server.js           默认端口 3000
 * 数据：data/db.json（自动创建）
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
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
let db = { users: {}, messages: [], groups: {}, sessions: {}, reads: {}, nextId: 1, nextGid: 1 };

function normalizeDB() {
  db.users = db.users || {};
  db.messages = db.messages || [];
  db.groups = db.groups || {};
  db.sessions = db.sessions || {};
  db.reads = db.reads || {};
  db.contacts = db.contacts || {};
  db.book = db.book || {};
  db.remarks = db.remarks || {};   // 备注：remarks[我][对方] = "备注名"
  db.clears = db.clears || {};     // 清空聊天记录：clears[我][chat] = 清到的消息 id
  db.hidden = db.hidden || {};     // 删除会话：hidden[我][对方] = 删除时间
  db.subShow = db.subShow || {};   // 附属群显示偏好：subShow[我][附属群id] = true
  db.nextId = db.nextId || 1;
  db.nextGid = db.nextGid || 1;
  // 老数据没有昵称/头像，补上默认值
  Object.keys(db.users).forEach((n) => {
    const u = db.users[n];
    if (!u.nickname) u.nickname = n;
    if (typeof u.avatar !== 'string') u.avatar = '';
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

function saveDB() {
  fs.mkdirSync(DATA_DIR, { recursive: true });
  const tmp = DB_PATH + '.tmp';
  fs.writeFileSync(tmp, JSON.stringify(db));
  fs.renameSync(tmp, DB_PATH);
  if (redis && redisReady) {
    redis.cmd(['SET', REDIS_KEY, JSON.stringify(db)]).catch((e) => {
      console.error('[存储] 写入 Redis 失败：' + e.message);
    });
  }
}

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
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(obj));
}
function readBody(req) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on('data', (c) => {
      size += c.length;
      if (size > 64 * 1024) {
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

function publicUser(name) {
  const u = db.users[name];
  if (!u) return null;
  return {
    username: name,
    nickname: u.nickname || name,
    avatar: u.avatar || '',
    online: Date.now() - (u.lastSeen || 0) < ONLINE_WINDOW,
    createdAt: u.createdAt,
  };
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
    unread: unreadIn(user, chat),
    last: last
      ? { text: last.text, ts: last.ts, mine: last.from === user, from: displayName(last.from) }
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
function handleApi(req, res, url) {
  const route = url.pathname;

  const withAuth = (fn) => {
    const user = currentUser(req);
    if (!user) return sendJSON(res, 401, { error: '请先登录' });
    fn(user);
  };

  const loginSession = (res, username) => {
    const token = crypto.randomBytes(24).toString('hex');
    db.sessions[token] = { user: username, createdAt: Date.now() };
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
    return sendJSON(res, 200, { user: user ? publicUser(user) : null });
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
          return {
            kind: 'user',
            name: n,
            nickname: u.nickname || n,
            remark: remarkOf(user, n),
            avatar: u.avatar || '',
            chat,
            online: Date.now() - (u.lastSeen || 0) < ONLINE_WINDOW,
            saved: (db.book[user] || []).includes(n),
            unread: unreadIn(user, chat),
            last: last ? { text: last.text, ts: last.ts, mine: last.from === user } : null,
            lastTs: last ? last.ts : 0,
          };
        })
        .filter(Boolean)
        .sort(sortByLast);

      const groups = Object.keys(db.groups)
        .map((id) => ({ id, g: db.groups[id] }))
        .filter((x) => x.g.members.includes(user) && stillInParent(user, x.g))
        // 附属群默认不进首页，只有本人打开了「在聊天主页显示」才出现
        .filter((x) => !x.g.parent || subShown(user, x.id))
        .map(({ id, g }) => groupView(user, id, g))
        .sort(sortByLast);

      sendJSON(res, 200, { me: publicUser(user), users, groups });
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
            online: Date.now() - (u.lastSeen || 0) < ONLINE_WINDOW,
            chat: privateChatKey(user, n),
          },
        });
      });
      hits.sort((a, b) => a.score - b.score || a.item.username.localeCompare(b.item.username));
      sendJSON(res, 200, { results: hits.slice(0, 20).map((h) => h.item) });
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
  if (route === '/api/profile' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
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
        saveDB();
        sendJSON(res, 200, { ok: true, user: publicUser(user) });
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
      const floor = Math.max(after || 0, clearCursor(user, chat));
      let list = db.messages.filter((m) => m.chat === chat && m.id > floor);
      // 不带 after 时只返回最近 limit 条（前端整窗替换用）
      const limit = Math.min(Math.max(Number(url.searchParams.get('limit') || 0) || 0, 0), 500);
      if (!after && limit && list.length > limit) list = list.slice(-limit);
      if (list.length) {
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
      sendJSON(res, 200, { messages: list, people });
    });
  }

  // 发消息
  if (route === '/api/messages' && req.method === 'POST') {
    return withAuth((user) => {
      readBody(req).then((body) => {
        const chat = String(body.chat || '');
        const text = String(body.text || '').trim();
        if (!canAccess(user, chat)) return sendJSON(res, 403, { error: '没有权限' });
        if (!text) return sendJSON(res, 400, { error: '消息不能为空' });
        if (text.length > 1000) return sendJSON(res, 400, { error: '消息太长（最多 1000 字）' });
        // 同一人 2.5 秒内发同样的内容，视为重复提交（网络重试 / 双击发送），不再存一条
        const prev = db.messages[db.messages.length - 1];
        if (prev && prev.chat === chat && prev.from === user && prev.text === text && Date.now() - prev.ts < 2500) {
          return sendJSON(res, 200, { message: prev, dup: true });
        }
        const msg = { id: db.nextId++, chat, from: user, text, ts: Date.now() };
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
        saveDB();
        sendJSON(res, 200, { message: msg });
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
            online: Date.now() - (u.lastSeen || 0) < ONLINE_WINDOW,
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

        if (typeof body.name === 'string') {
          const name = body.name.trim();
          if (!name || name.length > 20) return sendJSON(res, 400, { error: '群名称需要 1-20 个字' });
          g.name = name;
        }
        if (typeof body.notice === 'string') {
          if (body.notice.length > 300) return sendJSON(res, 400, { error: '公告最多 300 字' });
          g.notice = body.notice.trim();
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
        if (removals.length && !isGroupAdmin(user, g)) {
          return sendJSON(res, 403, { error: '只有群主和管理员可以移除成员' });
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

  return sendJSON(res, 404, { error: '接口不存在' });
}

/* ---------------- 静态文件 ---------------- */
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
};

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname.startsWith('/api/')) return handleApi(req, res, url);
  if (url.pathname === '/favicon.ico') {
    res.writeHead(204);
    return res.end();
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
    res.writeHead(200, {
      'Content-Type': MIME[ext] || 'application/octet-stream',
      'Cache-Control': ext === '.html' ? 'no-store, must-revalidate' : 'public, max-age=86400',
      Pragma: 'no-cache',
    });
    res.end(data);
  });
});

(async function start() {
  loadDB();
  await initRedis();
  server.listen(PORT, () => {
    console.log(`聊天室已启动：http://localhost:${PORT}`);
  });
})();