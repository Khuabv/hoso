const express = require('express');
const path = require('path');
const { Pool } = require('pg');

const app = express();
const PORT = process.env.PORT || 3000;

const hasDbUrl = Boolean(process.env.DATABASE_URL);
const pool = hasDbUrl
  ? new Pool({
      connectionString: process.env.DATABASE_URL,
      ssl: process.env.DATABASE_URL.includes('railway.internal')
        ? false
        : { rejectUnauthorized: false }
    })
  : null;

let initPromise = null;

async function initDB() {
  if (!pool) {
    throw new Error('Chưa cấu hình biến môi trường DATABASE_URL trên Railway.');
  }
  await pool.query(`
    CREATE TABLE IF NOT EXISTS app_storage (
      key TEXT PRIMARY KEY,
      value TEXT,
      updated_at TIMESTAMPTZ DEFAULT NOW()
    );
  `);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS app_files (
      key TEXT PRIMARY KEY,
      name TEXT,
      mime_type TEXT,
      size INTEGER,
      data BYTEA,
      updated_at TIMESTAMPTZ DEFAULT NOW()
    );
  `);
}

function ensureDBReady() {
  if (!initPromise) {
    initPromise = initDB().catch((err) => {
      initPromise = null;
      throw err;
    });
  }
  return initPromise;
}

if (pool) {
  ensureDBReady().catch((err) => console.error('Lỗi khởi tạo PostgreSQL:', err.message));
} else {
  console.warn('CẢNH BÁO: Chưa có biến DATABASE_URL. Hãy nối PostgreSQL vào Service trên Railway.');
}

// Middleware đảm bảo DB sẵn sàng trước mọi lệnh /api
app.use('/api', async (req, res, next) => {
  try {
    await ensureDBReady();
    next();
  } catch (err) {
    res.status(503).json({ error: err.message });
  }
});

// ==================== 1. API DỮ LIỆU CHUNG (JSON) ====================
const jsonParser = express.json({ limit: '50mb' });

// Kiểm tra thời gian cập nhật gần nhất (nhẹ, dùng để đồng bộ giữa các máy)
app.get('/api/data/:key/meta', async (req, res) => {
  try {
    res.set('Cache-Control', 'no-store');
    const result = await pool.query(
      'SELECT updated_at FROM app_storage WHERE key = $1',
      [req.params.key]
    );
    const row = result.rows[0];
    res.json({
      exists: Boolean(row),
      updated_at: row ? row.updated_at.toISOString() : null
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Đọc toàn bộ dữ liệu ứng dụng
app.get('/api/data/:key', async (req, res) => {
  try {
    res.set('Cache-Control', 'no-store');
    const result = await pool.query(
      'SELECT value, updated_at FROM app_storage WHERE key = $1',
      [req.params.key]
    );
    const row = result.rows[0];
    res.json({
      value: row ? row.value : null,
      updated_at: row ? row.updated_at.toISOString() : null
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Lưu dữ liệu ứng dụng
app.post('/api/data/:key', jsonParser, async (req, res) => {
  try {
    const { value } = req.body || {};
    const serialized = typeof value === 'string' ? value : JSON.stringify(value ?? null);
    const result = await pool.query(
      `INSERT INTO app_storage (key, value, updated_at)
       VALUES ($1, $2, NOW())
       ON CONFLICT (key)
       DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
       RETURNING updated_at`,
      [req.params.key, serialized]
    );
    res.json({
      ok: true,
      updated_at: result.rows[0].updated_at.toISOString()
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ==================== 2. API FILE ĐÍNH KÈM (PDF & ẢNH) ====================
const rawFileParser = express.raw({ type: '*/*', limit: '35mb' });

// Tải lên file PDF / Ảnh (nhị phân)
app.put('/api/files/:key', rawFileParser, async (req, res) => {
  try {
    const buf = Buffer.isBuffer(req.body) ? req.body : Buffer.from([]);
    if (!buf.length) {
      return res.status(400).json({ error: 'Nội dung file trống.' });
    }
    let fileName = req.params.key;
    if (req.headers['x-file-name']) {
      try {
        fileName = decodeURIComponent(String(req.headers['x-file-name']));
      } catch (_) {
        fileName = String(req.headers['x-file-name']);
      }
    }
    const mimeType = String(req.headers['content-type'] || 'application/octet-stream').split(';')[0].trim();

    await pool.query(
      `INSERT INTO app_files (key, name, mime_type, size, data, updated_at)
       VALUES ($1, $2, $3, $4, $5, NOW())
       ON CONFLICT (key)
       DO UPDATE SET name = EXCLUDED.name, mime_type = EXCLUDED.mime_type, size = EXCLUDED.size, data = EXCLUDED.data, updated_at = NOW()`,
      [req.params.key, fileName, mimeType, buf.length, buf]
    );
    res.json({ ok: true, key: req.params.key, size: buf.length });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Tải về / xem file PDF / Ảnh
app.get('/api/files/:key', async (req, res) => {
  try {
    const result = await pool.query(
      'SELECT name, mime_type, data FROM app_files WHERE key = $1',
      [req.params.key]
    );
    const row = result.rows[0];
    if (!row || !row.data) {
      return res.status(404).json({ error: 'Không tìm thấy file.' });
    }
    const safeName = row.name || req.params.key;
    res.set('Content-Type', row.mime_type || 'application/octet-stream');
    res.set('X-File-Name', encodeURIComponent(safeName));
    res.set('Content-Disposition', `inline; filename*=UTF-8''${encodeURIComponent(safeName)}`);
    res.set('Cache-Control', 'public, max-age=31536000, immutable');
    res.send(row.data);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Xóa file PDF / Ảnh khi người dùng thay thế hoặc gỡ khỏi tài liệu
app.delete('/api/files/:key', async (req, res) => {
  try {
    await pool.query('DELETE FROM app_files WHERE key = $1', [req.params.key]);
    res.json({ ok: true });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// API không khớp -> trả JSON 404 thay vì trả HTML
app.use('/api', (req, res) => {
  res.status(404).json({ error: 'Đường dẫn API không tồn tại.' });
});

// Phục vụ file tĩnh và trang chính index.html
app.use(express.static(__dirname));
app.get('*', (req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

app.listen(PORT, () => {
  console.log(`Server đang chạy tại cổng ${PORT}`);
});
