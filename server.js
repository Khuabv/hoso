const express = require('express');
const path = require('path');
const crypto = require('crypto');
const bcrypt = require('bcryptjs');

let Pool = null;
try { Pool = require('pg').Pool; } catch (_) { /* pg chưa cài: chạy chế độ bộ nhớ */ }

const app = express();
app.disable('x-powered-by');
const PORT = process.env.PORT || 3000;

// Khóa cục dữ liệu ứng dụng (phải trùng với DB_KEY trong index.html)
const DB_KEY = process.env.APP_DB_KEY || 'QLCP_HANDOVER_BETA_03_DB';
const SESSION_TTL_MS = 7 * 24 * 60 * 60 * 1000; // 7 ngày
const COOKIE = 'gnhs_sid';

// ====================================================================
// 0. TẦNG LƯU TRỮ: có DATABASE_URL -> PostgreSQL; không có -> bộ nhớ (chỉ để chạy thử cục bộ)
// ====================================================================
function makePgStore(url) {
  const pool = new Pool({
    connectionString: url,
    ssl: url.includes('railway.internal') ? false : { rejectUnauthorized: false }
  });
  let ready = null;
  function init() {
    if (!ready) {
      ready = (async () => {
        await pool.query(`CREATE TABLE IF NOT EXISTS app_storage (key TEXT PRIMARY KEY, value TEXT, updated_at TIMESTAMPTZ DEFAULT NOW());`);
        await pool.query(`CREATE TABLE IF NOT EXISTS app_files (key TEXT PRIMARY KEY, name TEXT, mime_type TEXT, size INTEGER, data BYTEA, updated_at TIMESTAMPTZ DEFAULT NOW());`);
        await pool.query(`CREATE TABLE IF NOT EXISTS app_sessions (token TEXT PRIMARY KEY, actor TEXT, expires_at TIMESTAMPTZ);`);
      })().catch((e) => { ready = null; throw e; });
    }
    return ready;
  }
  return {
    kind: 'pg',
    init,
    async getKV(key) {
      const r = await pool.query('SELECT value, updated_at FROM app_storage WHERE key=$1', [key]);
      return r.rows[0] ? { value: r.rows[0].value, updated_at: r.rows[0].updated_at.toISOString() } : null;
    },
    async setKV(key, value) {
      const r = await pool.query(
        `INSERT INTO app_storage (key,value,updated_at) VALUES ($1,$2,NOW())
         ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value, updated_at=NOW() RETURNING updated_at`,
        [key, value]);
      return r.rows[0].updated_at.toISOString();
    },
    async getFile(key) {
      const r = await pool.query('SELECT name,mime_type,data FROM app_files WHERE key=$1', [key]);
      return r.rows[0] || null;
    },
    async setFile(key, name, mime, size, data) {
      await pool.query(
        `INSERT INTO app_files (key,name,mime_type,size,data,updated_at) VALUES ($1,$2,$3,$4,$5,NOW())
         ON CONFLICT (key) DO UPDATE SET name=EXCLUDED.name,mime_type=EXCLUDED.mime_type,size=EXCLUDED.size,data=EXCLUDED.data,updated_at=NOW()`,
        [key, name, mime, size, data]);
    },
    async delFile(key) { await pool.query('DELETE FROM app_files WHERE key=$1', [key]); },
    async getSession(token) {
      const r = await pool.query('SELECT actor,expires_at FROM app_sessions WHERE token=$1', [token]);
      if (!r.rows[0]) return null;
      if (new Date(r.rows[0].expires_at).getTime() < Date.now()) { await this.delSession(token); return null; }
      try { return JSON.parse(r.rows[0].actor); } catch (_) { return null; }
    },
    async setSession(token, actor, expires) {
      await pool.query(
        `INSERT INTO app_sessions (token,actor,expires_at) VALUES ($1,$2,$3)
         ON CONFLICT (token) DO UPDATE SET actor=EXCLUDED.actor, expires_at=EXCLUDED.expires_at`,
        [token, JSON.stringify(actor), new Date(expires)]);
    },
    async delSession(token) { await pool.query('DELETE FROM app_sessions WHERE token=$1', [token]); }
  };
}

function makeMemStore() {
  const kv = new Map(), files = new Map(), sess = new Map();
  return {
    kind: 'mem',
    async init() {},
    async getKV(k) { return kv.has(k) ? { value: kv.get(k).value, updated_at: kv.get(k).t } : null; },
    async setKV(k, v) { const t = new Date().toISOString(); kv.set(k, { value: v, t }); return t; },
    async getFile(k) { return files.get(k) || null; },
    async setFile(k, name, mime, size, data) { files.set(k, { name, mime_type: mime, size, data }); },
    async delFile(k) { files.delete(k); },
    async getSession(t) { const s = sess.get(t); if (!s) return null; if (s.exp < Date.now()) { sess.delete(t); return null; } return s.actor; },
    async setSession(t, actor, exp) { sess.set(t, { actor, exp: new Date(exp).getTime() }); },
    async delSession(t) { sess.delete(t); }
  };
}

const DATABASE_URL = process.env.DATABASE_URL;
const store = (DATABASE_URL && Pool) ? makePgStore(DATABASE_URL) : makeMemStore();
if (store.kind === 'mem') console.warn('CẢNH BÁO: Không có DATABASE_URL (hoặc chưa cài pg) — đang dùng bộ nhớ tạm, dữ liệu mất khi khởi động lại. Chỉ dùng để chạy thử.');

// ====================================================================
// 1. TIỆN ÍCH CHUNG
// ====================================================================
const clone = (o) => JSON.parse(JSON.stringify(o));
const lc = (s) => String(s || '').trim().toLowerCase();
const isHashed = (s) => typeof s === 'string' && /^\$2[aby]\$/.test(s);
function parseCookies(req) {
  const out = {};
  (req.headers.cookie || '').split(';').forEach((p) => {
    const i = p.indexOf('='); if (i < 0) return;
    out[p.slice(0, i).trim()] = decodeURIComponent(p.slice(i + 1).trim());
  });
  return out;
}

async function loadDB() {
  const row = await store.getKV(DB_KEY);
  let db;
  if (row && row.value) { try { db = JSON.parse(row.value); } catch (_) { db = null; } }
  if (!db || typeof db !== 'object') db = { boards: [], users: [], contractors: [], records: [], chats: { msgs: [], reads: {}, groups: [] }, logs: [], nextId: 1000 };
  if (!db.chats || typeof db.chats !== 'object') db.chats = { msgs: [], reads: {}, groups: [] };
  if (!Array.isArray(db.chats.msgs)) db.chats.msgs = [];
  if (!db.chats.reads || typeof db.chats.reads !== 'object') db.chats.reads = {};
  if (!Array.isArray(db.chats.groups)) db.chats.groups = [];
  ['users', 'contractors', 'records', 'boards', 'archives', 'audit'].forEach((k) => { if (!Array.isArray(db[k])) db[k] = []; });
  return db;
}
async function saveDB(db) { return store.setKV(DB_KEY, JSON.stringify(db)); }

// Băm mọi mật khẩu đang để trần (chạy 1 lần lúc khởi động, và sau mọi lần ghi có mật khẩu mới)
async function hashPlainPasswords(db) {
  let changed = false;
  for (const u of db.users) if (u && u.password && !isHashed(u.password)) { u.password = await bcrypt.hash(String(u.password), 10); changed = true; }
  for (const c of db.contractors) if (c && c.password && !isHashed(c.password)) { c.password = await bcrypt.hash(String(c.password), 10); changed = true; }
  return changed;
}

// ====================================================================
// 2. PHIÊN ĐĂNG NHẬP
// ====================================================================
async function newSession(res, actor) {
  const token = crypto.randomBytes(32).toString('hex');
  await store.setSession(token, actor, Date.now() + SESSION_TTL_MS);
  const secure = process.env.NODE_ENV === 'production' ? '; Secure' : '';
  res.setHeader('Set-Cookie', `${COOKIE}=${token}; HttpOnly; Path=/; Max-Age=${SESSION_TTL_MS / 1000}; SameSite=Lax${secure}`);
  return token;
}
async function getActor(req) {
  const t = parseCookies(req)[COOKIE];
  if (!t) return null;
  return store.getSession(t);
}
function actorKey(actor) { return actor.type === 'contractor' ? 'c:' + actor.contractorId : 'u:' + actor.userId; }

// ====================================================================
// 3. LỌC DỮ LIỆU KHI ĐỌC — mỗi vai chỉ nhận đúng phần được xem, không có mật khẩu
// ====================================================================
function stripPwUser(u) { const { password, ...rest } = u; return rest; }
function threadHasKey(tid, key) {
  // DM dạng 'dm:a|b' chứa 2 khóa; nhóm 'grp:...' không theo dạng này
  return String(tid).startsWith('dm:') && String(tid).slice(3).split('|').includes(key);
}
function scopeChats(db, actor, isAdmin) {
  const me = actorKey(actor);
  const groups = (db.chats.groups || []).filter((g) => isAdmin || (Array.isArray(g.members) && g.members.includes(me)));
  const groupIds = new Set(groups.map((g) => g.id));
  const msgs = (db.chats.msgs || []).filter((m) => {
    if (isAdmin) return true;
    if (String(m.tid).startsWith('dm:')) return threadHasKey(m.tid, me);
    if (String(m.tid).startsWith('grp:')) return String(m.tid) === 'grp:1' || groupIds.has(m.tid); // grp:1 = nhóm chung của Ban
    return false;
  });
  const reads = {}; if (db.chats.reads && db.chats.reads[me]) reads[me] = db.chats.reads[me];
  return { msgs, reads, groups };
}

function filterDB(db, actor) {
  const out = clone(db);
  const isAdmin = actor.type === 'staff' && actor.role === 'admin';

  if (isAdmin) {
    out.users = db.users.map(stripPwUser);
    out.contractors = db.contractors.map(stripPwUser);
    // admin thấy mọi thứ (đã bỏ mật khẩu)
    return out;
  }

  const bid = Number(actor.boardId);

  if (actor.type === 'staff') {
    out.boards = db.boards; // tên Ban, cơ cấu — không bí mật
    out.users = db.users.filter((u) => !u.hidden && (Number(u.board_id) === bid || Number(u.id) === Number(actor.userId))).map(stripPwUser);
    out.contractors = db.contractors.filter((c) => Number(c.board_id) === bid).map(stripPwUser);
    out.records = db.records.filter((r) => Number(r.board_id) === bid);
    out.archives = (db.archives || []).filter((d) => Number(d.board_id) === bid);
    out.audit = (db.audit || []).filter((l) => Number(l.board_id) === bid && !l.hidden);
    out.chats = scopeChats(db, actor, false);
    return out;
  }

  // Nhà thầu: chỉ thấy công ty mình + hồ sơ của mình (không thấy hồ sơ nội bộ)
  const self = db.contractors.find((c) => Number(c.id) === Number(actor.contractorId));
  const company = self ? self.company : '__none__';
  out.boards = db.boards.filter((b) => Number(b.id) === bid);
  out.users = db.users.filter((u) => !u.hidden && Number(u.board_id) === bid)
    .map((u) => ({ id: u.id, name: u.name, role: u.role, board_id: u.board_id, dept: u.dept, title: u.title, phone: u.phone, email: u.email })); // chỉ thông tin liên hệ
  out.contractors = self ? [stripPwUser(self)] : [];
  out.records = db.records.filter((r) => r.contractor === company && Number(r.board_id) === bid && r.scope !== 'internal');
  out.archives = (db.archives || []).filter((d) => d.contractor === company && Number(d.board_id) === bid && d.scope !== 'internal');
  out.audit = [];
  out.chats = scopeChats(db, actor, false);
  return out;
}

// ====================================================================
// 4. KIỂM QUYỀN KHI GHI — gộp phần hợp lệ của client vào cục dữ liệu thật
//    Nguyên tắc: bắt đầu từ cục THẬT, chỉ cho ghi đè phần người đó được phép.
// ====================================================================
function canWriteRecord(r, actor, isAdmin, company) {
  if (!r) return false;
  if (isAdmin) return true;
  if (actor.type === 'staff') return Number(r.board_id) === Number(actor.boardId);
  return r.contractor === company && Number(r.board_id) === Number(actor.boardId); // nhà thầu
}

async function mergeDB(full, sub, actor) {
  const out = clone(full);
  if (!sub || typeof sub !== 'object') return out;
  const isAdmin = actor.type === 'staff' && actor.role === 'admin';
  const bid = Number(actor.boardId);
  const self = full.contractors.find((c) => Number(c.id) === Number(actor.contractorId));
  const company = self ? self.company : '__none__';
  const canManageUsers = actor.type === 'staff' && ['admin', 'admin_sub', 'admin_office'].includes(actor.role);
  const canManageCtr = actor.type === 'staff' && ['admin', 'admin_sub', 'admin_office'].includes(actor.role);
  const nextId = () => Math.max(Number(full.nextId) || 1000, Number(sub.nextId) || 0, Number(out.nextId) || 0);

  // ---- 4.1 RECORDS ----
  if (Array.isArray(sub.records)) {
    const subById = new Map(sub.records.filter((r) => r && r.id != null).map((r) => [String(r.id), r]));
    const keep = [];
    for (const r of full.records) {
      if (canWriteRecord(r, actor, isAdmin, company)) {
        const s = subById.get(String(r.id));
        if (s) {
          const merged = clone(s);
          // Khóa các trường phạm vi để không thể "đẩy" hồ sơ sang Ban/công ty khác
          merged.board_id = r.board_id;
          if (actor.type === 'contractor') { merged.contractor = company; if (merged.scope === 'internal') merged.scope = r.scope || 'ctr'; }
          keep.push(merged);
          subById.delete(String(r.id));
        }
        // không có trong submission => người này xóa (được phép trong phạm vi)
      } else {
        keep.push(r); // ngoài quyền: giữ nguyên bản thật
      }
    }
    // Hồ sơ mới
    for (const s of subById.values()) {
      const cand = clone(s);
      if (actor.type === 'staff') cand.board_id = bid;
      if (actor.type === 'contractor') { cand.board_id = bid; cand.contractor = company; if (cand.scope === 'internal') cand.scope = 'ctr'; }
      if (canWriteRecord(cand, actor, isAdmin, company)) keep.push(cand);
    }
    out.records = keep;
  }

  // ---- 4.1b KHO LƯU TRỮ (chỉ admin & nhân sự trong Ban được ghi; nhà thầu không) ----
  const canWriteArc = (d) => d && (isAdmin || (actor.type === 'staff' && Number(d.board_id) === bid));
  if (Array.isArray(sub.archives) && actor.type === 'staff') {
    const subById = new Map(sub.archives.filter((d) => d && d.id != null).map((d) => [String(d.id), d]));
    const keep = [];
    for (const d of (full.archives || [])) {
      if (canWriteArc(d)) { const s = subById.get(String(d.id)); if (s) { const m = clone(s); m.board_id = isAdmin ? m.board_id : d.board_id; keep.push(m); subById.delete(String(d.id)); } }
      else keep.push(d);
    }
    for (const s of subById.values()) { const m = clone(s); if (!isAdmin) m.board_id = bid; if (canWriteArc(m)) keep.push(m); }
    out.archives = keep;
  }

  // ---- 4.2 USERS (mật khẩu luôn giữ từ bản thật trừ khi đổi qua /api/change-password) ----
  const fullUserById = new Map(full.users.map((u) => [String(u.id), u]));
  if (canManageUsers && Array.isArray(sub.users)) {
    const inScope = (u) => isAdmin || Number(u.board_id) === bid;
    const subById = new Map(sub.users.filter((u) => u && u.id != null).map((u) => [String(u.id), u]));
    const keep = [];
    for (const u of full.users) {
      if (inScope(u) && !(u.role === 'admin' && !isAdmin)) {
        const s = subById.get(String(u.id));
        if (s) {
          const m = clone(s);
          if (!isAdmin) { m.role = u.role; m.board_id = u.board_id; if (m.role === 'admin') m.role = u.role; }
          m.password = u.password; // giữ hash cũ
          keep.push(m); subById.delete(String(u.id));
        }
        // vắng mặt => xóa (trong quyền)
      } else keep.push(u);
    }
    for (const s of subById.values()) {
      const m = clone(s);
      if (!isAdmin) { m.board_id = bid; if (m.role === 'admin') m.role = 'admin_office'; }
      m.id = m.id || nextId(); out.nextId = Math.max(nextId(), Number(m.id) + 1);
      m.password = (s.password && !isHashed(s.password)) ? await bcrypt.hash(String(s.password), 10) : (s.password || await bcrypt.hash('123456', 10));
      keep.push(m);
    }
    out.users = keep;
  } else if (Array.isArray(sub.users)) {
    // Không có quyền quản trị: chỉ cho tự sửa thông tin của chính mình (không đổi vai/Ban/mật khẩu)
    out.users = full.users.map((u) => {
      if (actor.type === 'staff' && Number(u.id) === Number(actor.userId)) {
        const s = sub.users.find((x) => Number(x.id) === Number(u.id));
        if (s) return { ...u, name: s.name ?? u.name, phone: s.phone ?? u.phone, email: s.email ?? u.email };
      }
      return u;
    });
  }

  // ---- 4.3 CONTRACTORS ----
  const fullCtrById = new Map(full.contractors.map((c) => [String(c.id), c]));
  if (canManageCtr && Array.isArray(sub.contractors)) {
    const inScope = (c) => isAdmin || Number(c.board_id) === bid;
    const subById = new Map(sub.contractors.filter((c) => c && c.id != null).map((c) => [String(c.id), c]));
    const keep = [];
    for (const c of full.contractors) {
      if (inScope(c)) {
        const s = subById.get(String(c.id));
        if (s) { const m = clone(s); if (!isAdmin) m.board_id = c.board_id; m.password = c.password; keep.push(m); subById.delete(String(c.id)); }
      } else keep.push(c);
    }
    for (const s of subById.values()) {
      const m = clone(s); if (!isAdmin) m.board_id = bid;
      m.id = m.id || nextId(); out.nextId = Math.max(nextId(), Number(m.id) + 1);
      m.password = (s.password && !isHashed(s.password)) ? await bcrypt.hash(String(s.password), 10) : (s.password || await bcrypt.hash('123456', 10));
      keep.push(m);
    }
    out.contractors = keep;
  } else if (actor.type === 'contractor' && Array.isArray(sub.contractors)) {
    // Nhà thầu chỉ sửa được công ty mình (hồ sơ người đăng ký), giữ mật khẩu/username/status
    out.contractors = full.contractors.map((c) => {
      if (Number(c.id) === Number(actor.contractorId)) {
        const s = sub.contractors.find((x) => Number(x.id) === Number(c.id));
        if (s) { const m = clone(s); m.password = c.password; m.username = c.username; m.status = c.status; m.board_id = c.board_id; return m; }
      }
      return c;
    });
  }

  // ---- 4.4 CHAT (chỉ được gửi/thu hồi tin của chính mình) ----
  if (sub.chats && typeof sub.chats === 'object') {
    const me = actorKey(actor);
    const fullMsgById = new Map((full.chats.msgs || []).map((m) => [String(m.id), m]));
    const result = (full.chats.msgs || []).map((m) => {
      if (m.from === me) { const s = (sub.chats.msgs || []).find((x) => String(x.id) === String(m.id)); if (s && s.from === me) return s; }
      return m;
    });
    for (const s of (sub.chats.msgs || [])) {
      if (s && s.from === me && !fullMsgById.has(String(s.id))) result.push(s);
    }
    out.chats.msgs = result;
    out.chats.reads = clone(full.chats.reads || {});
    if (sub.chats.reads && sub.chats.reads[me]) out.chats.reads[me] = sub.chats.reads[me];
    const fullGroupIds = new Set((full.chats.groups || []).map((g) => String(g.id)));
    out.chats.groups = clone(full.chats.groups || []);
    for (const g of (sub.chats.groups || [])) {
      if (g && !fullGroupIds.has(String(g.id)) && (g.created_by === me || (Array.isArray(g.members) && g.members.includes(me)))) out.chats.groups.push(g);
    }
  }

  // ---- 4.5 NHẬT KÝ (chỉ nối thêm, trong Ban) ----
  if (Array.isArray(sub.audit)) {
    const fullIds = new Set((full.audit || []).map((l) => String(l.id)));
    out.audit = clone(full.audit || []);
    for (const l of sub.audit) {
      if (l && l.id != null && !fullIds.has(String(l.id)) && (isAdmin || Number(l.board_id) === bid)) out.audit.push(l);
    }
    // admin có thể xóa sạch nhật ký
    if (isAdmin && sub.audit.length === 0) out.audit = [];
  }

  // ---- 4.6 CẤU HÌNH BAN / CƠ CẤU: chỉ admin & admin_sub ----
  if (Array.isArray(sub.boards)) {
    if (isAdmin) out.boards = sub.boards;
    else if (actor.type === 'staff' && actor.role === 'admin_sub') {
      out.boards = full.boards.map((b) => { const s = sub.boards.find((x) => Number(x.id) === Number(b.id)); return (s && Number(b.id) === bid) ? s : b; });
    }
  }

  out.nextId = nextId();
  return out;
}

// ====================================================================
// 5. API
// ====================================================================
app.use('/api', async (req, res, next) => { try { await store.init(); next(); } catch (e) { res.status(503).json({ error: e.message }); } });
const jsonBody = express.json({ limit: '50mb' });

// --- Công khai: danh sách Ban cho màn đăng nhập (không có dữ liệu người dùng) ---
app.get('/api/public/boards', async (req, res) => {
  try { const db = await loadDB(); res.json({ boards: db.boards.map((b) => ({ id: b.id, name: b.name, structure: b.structure, departments: b.departments, titles: b.titles })) }); }
  catch (e) { res.status(500).json({ error: e.message }); }
});

// --- Đăng nhập ---
app.post('/api/login', jsonBody, async (req, res) => {
  try {
    const { boardId, tab, username, password } = req.body || {};
    const db = await loadDB();
    const uname = lc(username);
    if (tab === 'contractor') {
      const c = db.contractors.find((x) => lc(x.username) === uname);
      if (!c || !(await bcrypt.compare(String(password || ''), String(c.password || '')))) {
        const asStaff = db.users.some((u) => lc(u.username) === uname);
        return res.status(401).json({ error: asStaff ? 'staff_tab' : 'bad', message: asStaff ? 'Đây là tài khoản nội bộ Ban QLDA. Vui lòng chuyển sang tab "Nhân sự Ban".' : 'Tên đăng nhập hoặc mật khẩu Nhà thầu không đúng.' });
      }
      if (c.status === 'locked') return res.status(403).json({ error: 'locked', message: 'Tài khoản tổng của Nhà thầu này đang bị tạm khóa.' });
      if (Number(c.board_id) !== Number(boardId)) return res.status(403).json({ error: 'board', message: `Tài khoản "@${c.username}" không thuộc Ban QLDA đã chọn.` });
      await newSession(res, { type: 'contractor', contractorId: c.id, boardId: Number(c.board_id), actorId: null });
      return res.json({ ok: true, needActor: true, contractor: stripPwUser(c) });
    }
    const u = db.users.find((x) => lc(x.username) === uname);
    if (!u || !(await bcrypt.compare(String(password || ''), String(u.password || '')))) {
      const asCtr = db.contractors.some((c) => lc(c.username) === uname);
      return res.status(401).json({ error: asCtr ? 'ctr_tab' : 'bad', message: asCtr ? 'Đây là tài khoản Nhà thầu độc lập. Vui lòng chuyển sang tab "Nhà thầu (Độc lập)".' : 'Tên đăng nhập hoặc mật khẩu không đúng.' });
    }
    if (u.role !== 'admin' && Number(u.board_id) !== Number(boardId)) return res.status(403).json({ error: 'board', message: `Tài khoản "@${u.username}" không thuộc Ban QLDA đã chọn.` });
    const boardScope = u.role === 'admin' ? Number(boardId) : Number(u.board_id);
    await newSession(res, { type: 'staff', userId: u.id, role: u.role, boardId: boardScope });
    return res.json({ ok: true, needActor: false, user: stripPwUser(u) });
  } catch (e) { res.status(500).json({ error: 'server', message: e.message }); }
});

// --- Nhà thầu chọn "ai là người đăng nhập" ---
app.post('/api/contractor-actor', jsonBody, async (req, res) => {
  try {
    const actor = await getActor(req);
    if (!actor || actor.type !== 'contractor') return res.status(401).json({ error: 'auth' });
    const db = await loadDB();
    const c = db.contractors.find((x) => Number(x.id) === Number(actor.contractorId));
    if (!c) return res.status(404).json({ error: 'notfound' });
    const personId = req.body && req.body.personId;
    const t = parseCookies(req)[COOKIE];
    actor.actorId = personId != null ? Number(personId) : null;
    await store.setSession(t, actor, Date.now() + SESSION_TTL_MS);
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.get('/api/me', async (req, res) => {
  const actor = await getActor(req);
  res.json({ authed: !!actor, actor: actor || null });
});

app.post('/api/logout', async (req, res) => {
  const t = parseCookies(req)[COOKIE];
  if (t) await store.delSession(t);
  res.setHeader('Set-Cookie', `${COOKIE}=; HttpOnly; Path=/; Max-Age=0; SameSite=Lax`);
  res.json({ ok: true });
});

// --- Đọc dữ liệu đã lọc theo người ---
app.get('/api/db', async (req, res) => {
  try {
    res.set('Cache-Control', 'no-store');
    const actor = await getActor(req);
    if (!actor) return res.status(401).json({ error: 'auth' });
    const db = await loadDB();
    const row = await store.getKV(DB_KEY);
    res.json({ db: filterDB(db, actor), updated_at: row ? row.updated_at : null });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// --- Ghi dữ liệu: máy chủ kiểm quyền rồi gộp ---
app.post('/api/save', jsonBody, async (req, res) => {
  try {
    const actor = await getActor(req);
    if (!actor) return res.status(401).json({ error: 'auth' });
    const full = await loadDB();
    const merged = await mergeDB(full, req.body && req.body.db, actor);
    await hashPlainPasswords(merged);
    const updated_at = await saveDB(merged);
    res.json({ ok: true, db: filterDB(merged, actor), updated_at });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// --- Đổi mật khẩu (kiểm mật khẩu cũ ở máy chủ) ---
app.post('/api/change-password', jsonBody, async (req, res) => {
  try {
    const actor = await getActor(req);
    if (!actor) return res.status(401).json({ error: 'auth' });
    const { oldp, newp } = req.body || {};
    if (!newp || String(newp).length < 6) return res.status(400).json({ error: 'weak', message: 'Mật khẩu mới tối thiểu 6 ký tự.' });
    const db = await loadDB();
    const acc = actor.type === 'contractor'
      ? db.contractors.find((c) => Number(c.id) === Number(actor.contractorId))
      : db.users.find((u) => Number(u.id) === Number(actor.userId));
    if (!acc) return res.status(404).json({ error: 'notfound' });
    if (!(await bcrypt.compare(String(oldp || ''), String(acc.password || '')))) return res.status(400).json({ error: 'oldwrong', message: 'Mật khẩu hiện tại không đúng.' });
    acc.password = await bcrypt.hash(String(newp), 10);
    await saveDB(db);
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// --- File đính kèm: bắt buộc đăng nhập ---
const rawFile = express.raw({ type: '*/*', limit: '35mb' });
app.put('/api/files/:key', rawFile, async (req, res) => {
  try {
    if (!(await getActor(req))) return res.status(401).json({ error: 'auth' });
    const buf = Buffer.isBuffer(req.body) ? req.body : Buffer.from([]);
    if (!buf.length) return res.status(400).json({ error: 'Nội dung file trống.' });
    let name = req.params.key;
    if (req.headers['x-file-name']) { try { name = decodeURIComponent(String(req.headers['x-file-name'])); } catch (_) { name = String(req.headers['x-file-name']); } }
    const mime = String(req.headers['content-type'] || 'application/octet-stream').split(';')[0].trim();
    await store.setFile(req.params.key, name, mime, buf.length, buf);
    res.json({ ok: true, key: req.params.key, size: buf.length });
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.get('/api/files/:key', async (req, res) => {
  try {
    if (!(await getActor(req))) return res.status(401).json({ error: 'auth' });
    const row = await store.getFile(req.params.key);
    if (!row || !row.data) return res.status(404).json({ error: 'Không tìm thấy file.' });
    const name = row.name || req.params.key;
    res.set('Content-Type', row.mime_type || 'application/octet-stream');
    res.set('X-File-Name', encodeURIComponent(name));
    res.set('Content-Disposition', `inline; filename*=UTF-8''${encodeURIComponent(name)}`);
    res.set('Cache-Control', 'private, max-age=86400');
    res.send(row.data);
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.delete('/api/files/:key', async (req, res) => {
  try { if (!(await getActor(req))) return res.status(401).json({ error: 'auth' }); await store.delFile(req.params.key); res.json({ ok: true }); }
  catch (e) { res.status(500).json({ error: e.message }); }
});

// Chặn hẳn kho dữ liệu trần cũ
app.all('/api/data/:key', (req, res) => res.status(410).json({ error: 'Đã ngừng. Dùng /api/db và /api/save.' }));
app.all('/api/data/:key/meta', (req, res) => res.status(410).json({ error: 'Đã ngừng.' }));
app.use('/api', (req, res) => res.status(404).json({ error: 'Đường dẫn API không tồn tại.' }));

// Trang tĩnh
app.use(express.static(__dirname));
app.get('*', (req, res) => res.sendFile(path.join(__dirname, 'index.html')));

// Khởi động: băm mật khẩu để trần (migration tự động, chạy 1 lần)
(async () => {
  try {
    await store.init();
    // Chỉ dùng khi chạy thử cục bộ với kho trống: nạp dữ liệu mẫu từ SEED_FILE
    if (process.env.SEED_FILE) {
      const existing = await store.getKV(DB_KEY);
      if (!existing || !existing.value) {
        try { await saveDB(JSON.parse(require('fs').readFileSync(process.env.SEED_FILE, 'utf8'))); console.log('Đã nạp dữ liệu mẫu từ SEED_FILE.'); } catch (e) { console.error('Lỗi nạp SEED_FILE:', e.message); }
      }
    }
    const db = await loadDB();
    if (await hashPlainPasswords(db)) { await saveDB(db); console.log('Đã băm các mật khẩu để trần trong dữ liệu hiện có.'); }
  } catch (e) { console.error('Lỗi khởi tạo/băm mật khẩu:', e.message); }
  app.listen(PORT, () => console.log(`Server chạy tại cổng ${PORT} (lưu trữ: ${store.kind})`));
})();
