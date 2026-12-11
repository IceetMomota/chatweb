/**
 * 极简聊天室（私聊 + 群聊）—— 零依赖 Node.js 服务端
 * 启动：node server.js           默认端口 3000
 * 数据：data/db.json（自动创建）
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const ROOT = __dirname;
const DATA_DIR = path.join(ROOT, 'data');
const DB_PATH = path.join(DATA_DIR, 'db.json');

/* ---------------- 数据层 ---------------- */
let db = { users: {}, messages: [], groups: {}, sessions: {}, reads: {}, nextId: 1, nextGid: 1 };

function loadDB() {
  try {
    const parsed = JSON.parse(fs.readFileSync(DB_PATH, 'utf8'));
    db = Object.assign(db, parsed);
  } catch (e) {
    /* 首次运行 */
  }
  db.users = db.users || {};
  db.messages = db.messages || [];
  db.groups = db.groups || {};
  db.sessions = db.sessions || {};
  db.reads = db.reads || {};
  db.nextId = db.nextId || 1;
  db.nextGid = db.nextGid || 1;
}

function saveDB() {
  fs.mkdirSync(DATA_DIR, { recursive: true });
  const tmp = DB_PATH + '.tmp';
  fs.writeFileSync(tmp, JSON.stringify(db));
  fs.renameSync(tmp, DB_PATH);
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
  return { username: name, online: Date.now() - (u.lastSeen || 0) < ONLINE_WINDOW, createdAt: u.createdAt };
}

function privateChatKey(a, b) {
  return 'p:' + [a.toLowerCase(), b.toLowerCase()].sort().join('|');
}

function isGroupChat(chat) {
  return typeof chat === 'string' && chat.startsWith('g:');
}

function canAccess(user, chat) {
  if (isGroupChat(chat)) {
    const g = db.groups[chat.slice(2)];
    return !!g && g.members.includes(user);
  }
  if (chat.startsWith('p:')) {
    return chat.slice(2).split('|').includes(user.toLowerCase());
  }
  return false;
}

function lastMessageIn(chat) {
  for (let i = db.messages.length - 1; i >= 0; i--) {
    if (db.messages[i].chat === chat) return db.messages[i];
  }
  return null;
}

function unreadIn(user, chat) {
  const cursor = (db.reads[user] || {})[chat] || 0;
  let n = 0;
  for (const m of db.messages) {
    if (m.chat === chat && m.from !== user && m.id > cursor) n++;
  }
  return n;
}

function sortByLast(a, b) {
  return (b.lastTs || 0) - (a.lastTs || 0);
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

  // 侧边栏：所有能私聊的人 + 我所在的群
  if (route === '/api/chats' && req.method === 'GET') {
    return withAuth((user) => {
      const users = Object.keys(db.users)
        .filter((n) => n !== user)
        .map((n) => {
          const chat = privateChatKey(user, n);
          const last = lastMessageIn(chat);
          return {
            kind: 'user',
            name: n,
            chat,
            online: Date.now() - (db.users[n].lastSeen || 0) < ONLINE_WINDOW,
            unread: unreadIn(user, chat),
            last: last ? { text: last.text, ts: last.ts, mine: last.from === user } : null,
            lastTs: last ? last.ts : 0,
          };
        })
        .sort(sortByLast);

      const groups = Object.keys(db.groups)
        .map((id) => ({ id, g: db.groups[id] }))
        .filter((x) => x.g.members.includes(user))
        .map(({ id, g }) => {
          const chat = 'g:' + id;
          const last = lastMessageIn(chat);
          return {
            kind: 'group',
            id,
            name: g.name,
            chat,
            members: g.members,
            owner: g.owner,
            unread: unreadIn(user, chat),
            last: last ? { text: last.text, ts: last.ts, mine: last.from === user, from: last.from } : null,
            lastTs: last ? last.ts : 0,
          };
        })
        .sort(sortByLast);

      sendJSON(res, 200, { me: publicUser(user), users, groups });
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
        db.groups[id] = { id, name, owner: user, members, createdAt: Date.now() };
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
      const list = db.messages.filter((m) => m.chat === chat && m.id > after);
      if (list.length) {
        const lastId = Math.max(...list.map((m) => m.id));
        db.reads[user] = db.reads[user] || {};
        db.reads[user][chat] = Math.max(db.reads[user][chat] || 0, lastId);
        saveDB();
      }
      sendJSON(res, 200, { messages: list });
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
        const msg = { id: db.nextId++, chat, from: user, text, ts: Date.now() };
        db.messages.push(msg);
        if (db.messages.length > 30000) db.messages = db.messages.slice(-30000);
        saveDB();
        sendJSON(res, 200, { message: msg });
      }).catch(() => sendJSON(res, 400, { error: '请求格式有误' }));
    });
  }

  return sendJSON(res, 404, { error: '接口不存在' });
}

/* ---------------- 静态文件 ---------------- */
const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
};

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname.startsWith('/api/')) return handleApi(req, res, url);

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
    res.writeHead(200, { 'Content-Type': MIME[path.extname(file)] || 'application/octet-stream', 'Cache-Control': 'no-cache' });
    res.end(data);
  });
});

loadDB();
server.listen(PORT, () => {
  console.log(`聊天室已启动：http://localhost:${PORT}`);
});