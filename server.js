const express = require('express');
const multer = require('multer');
const csv = require('csv-parser');
const fs = require('fs');
const cors = require('cors');
const pool = require('./db');
require('dotenv').config();

const app = express();
app.use(cors());
app.use(express.json());

const upload = multer({ dest: 'uploads/' });

// Upload CSV -> raw_punch_logs
app.post('/upload', upload.single('file'), (req, res) => {
  if (!req.file) {
    return res.status(400).json({ error: 'No file uploaded' });
  }

  const rows = [];

  fs.createReadStream(req.file.path)
    .pipe(csv())
    .on('data', (row) => rows.push(row))
    .on('end', async () => {
      const client = await pool.connect();
      try {
        await client.query('BEGIN');
        for (const row of rows) {
          await client.query(
            `INSERT INTO raw_punch_logs (source, emp_code, raw_timestamp, raw_data)
             VALUES ($1, $2, $3, $4)`,
            [
              'CSV',
              row['Employee Code']?.trim() || null,
              row['Date'] && row['Date'].trim() ? new Date(row['Date'].trim()) : null,
              JSON.stringify(row)
            ]
          );
        }
        await client.query('COMMIT');
      } catch (err) {
        await client.query('ROLLBACK');
        console.error(err);
        return res.status(500).json({ error: 'Insert failed' });
      } finally {
        client.release();
      }

      fs.unlinkSync(req.file.path);
      res.json({ message: 'Raw data inserted', count: rows.length });
    });
});

// Process raw_punch_logs -> daily_summary
app.post('/process', async (req, res) => {
  const client = await pool.connect();
  try {
    const { rows: rawRows } = await client.query(
      `SELECT * FROM raw_punch_logs WHERE processed = FALSE ORDER BY raw_timestamp ASC`
    );

    await client.query('BEGIN');

    for (const raw of rawRows) {
      const d = raw.raw_data;

      if (!d['Date'] || !d['Date'].trim()) {
        await client.query(`UPDATE raw_punch_logs SET processed = TRUE WHERE id = $1`, [raw.id]);
        continue;
      }

      await client.query(
        `INSERT INTO employees (emp_code, emp_name, department)
         VALUES ($1, $2, $3)
         ON CONFLICT (emp_code) DO UPDATE SET emp_name = EXCLUDED.emp_name, department = EXCLUDED.department`,
        [d['Employee Code']?.trim(), d['Employee Name']?.trim(), d['Department']?.trim()]
      );

      const date = d['Date'].trim();
      const inTime = d['In Time']?.trim() || null;
      const outTime = d['Out Time']?.trim() || null;
      const status = normalizeStatus(d['Status']?.trim());
      const duration = parseDuration(d['Duration']);

      const firstIn = inTime ? new Date(`${date} ${inTime}`) : null;
      const lastOut = outTime ? new Date(`${date} ${outTime}`) : null;

      await client.query(
        `INSERT INTO daily_summary (emp_code, date, first_in, last_out, total_hours, status, late_by, early_by, overtime)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
         ON CONFLICT (emp_code, date)
         DO UPDATE SET
           first_in = EXCLUDED.first_in,
           last_out = EXCLUDED.last_out,
           total_hours = EXCLUDED.total_hours,
           status = EXCLUDED.status,
           late_by = EXCLUDED.late_by,
           early_by = EXCLUDED.early_by,
           overtime = EXCLUDED.overtime`,
        [
          d['Employee Code']?.trim(), date, firstIn, lastOut, duration, status,
          toInterval(d['Late By']), toInterval(d['Early By']), toInterval(d['Overtime'])
        ]
      );

      await client.query(
        `UPDATE raw_punch_logs SET processed = TRUE WHERE id = $1`,
        [raw.id]
      );
    }

    await client.query('COMMIT');
    res.json({ message: `Processed ${rawRows.length} rows` });
  } catch (err) {
    await client.query('ROLLBACK');
    console.error(err);
    res.status(500).json({ error: 'Processing failed' });
  } finally {
    client.release();
  }
});

function normalizeStatus(status) {
  const map = {
    'Absent': 'Absent',
    'WeeklyOff': 'Weekly Off',
    'Present': 'Present',
    'Half Day': 'Half-day',
    'Holiday': 'Holiday',
    'On Leave': 'On Leave',
    'Leave': 'On Leave'
  };
  return map[status] || status || 'Unknown';
}

function parseDuration(durationStr) {
  if (!durationStr) return 0;
  const [h, m] = durationStr.split(':').map(Number);
  return Math.round(((h || 0) + (m || 0) / 60) * 100) / 100;
}

function toInterval(timeStr) {
  if (!timeStr) return '0:00';
  return timeStr;
}

// Dashboard APIs
app.get('/summary', async (req, res) => {
  const { rows } = await pool.query(`
    SELECT s.*, e.emp_name, e.department
    FROM daily_summary s
    JOIN employees e ON s.emp_code = e.emp_code
    ORDER BY s.date DESC
  `);
  res.json(rows);
});

app.get('/trends', async (req, res) => {
  const { rows } = await pool.query(`
    SELECT date,
      COUNT(*) as total,
      SUM(CASE WHEN status = 'Present' THEN 1 ELSE 0 END) as present
    FROM daily_summary
    GROUP BY date
    ORDER BY date ASC
  `);
  res.json(rows.map(r => ({
    date: r.date,
    percent: ((r.present / r.total) * 100).toFixed(1)
  })));
});

app.get('/employees', async (req, res) => {
  const { rows } = await pool.query(`SELECT * FROM employees ORDER BY emp_name`);
  res.json(rows);
});

app.listen(process.env.PORT, () => console.log(`Server running on port ${process.env.PORT}`));