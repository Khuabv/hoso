const express = require('express');
const path = require('path');
const { Pool } = require('pg');

const app = express();
const PORT = process.env.PORT || 3000;

// Cho phép gửi dữ liệu dung lượng lớn (tối đa 50MB)
app.use(express.json({ limit: '50mb' }));
app.use(express.static(__dirname));

const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: process.env.DATABASE_URL?.includes('railway.internal')
    ? false
    : { rejectUnauthorized: false }
});

// Tự động tạo bảng lưu trữ chung khi khởi chạy
async function initDB() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS app_storage (
      key TEXT PRIMARY KEY,
      value TEXT,
      updated_at TIMESTAMP DEFAULT NOW()
    );
  `);
}
initDB().catch(console.error);

// Đọc dữ liệu từ kho chung
app.get('/api/data/:key', async (req, res) => {
  try {
    const result = await pool.query(
      'SELECT value FROM app_storage WHERE key = $1',
      [req.params.key]
    );
    res.json({ value: result.rows[0] ? result.rows[0].value : null });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Lưu dữ liệu lên kho chung
app.post('/api/data/:key', async (req, res) => {
  try {
    const { value } = req.body;
    await pool.query(
      `INSERT INTO app_storage (key, value, updated_at)
       VALUES ($1, $2, NOW())
       ON CONFLICT (key)
       DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()`,
      [req.params.key, typeof value === 'string' ? value : JSON.stringify(value)]
    );
    res.json({ ok: true });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Trả về file index.html khi mở link web
app.get('*', (req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

app.listen(PORT, () => {
  console.log(`Server đang chạy tại cổng ${PORT}`);
});

