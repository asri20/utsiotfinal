import 'dotenv/config';
import express from 'express';
import bodyParser from 'body-parser';
import cors from 'cors';
import mysql from 'mysql2/promise';
import mqtt from 'mqtt';
import path from 'path';
import { fileURLToPath } from 'url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const app = express();
app.use(cors());
app.use(bodyParser.json());
app.use(express.static(path.join(__dirname, 'public')));

// --- Database Configuration (using .env variables) ---
const pool = mysql.createPool({
  host: process.env.MYSQL_HOST,
  user: process.env.MYSQL_USER,
  password: process.env.MYSQL_PASSWORD,
  database: process.env.MYSQL_DATABASE, 
  connectionLimit: 10
});

const HTTP_PORT = process.env.HTTP_PORT || 3000;

// ==================================
// ========= API ENDPOINTS ==========
// ==================================

// 1. Tambah data manual
app.post('/api/insert', async (req, res) => {
  try {
    const { suhu, humidity, lux, timestamp } = req.body;
    if (![suhu, humidity, lux].every(v => Number.isFinite(Number(v)))) {
      return res.status(400).json({ error: 'Input harus angka' });
    }
    const sql = `
      INSERT INTO data_sensor (suhu, humidity, lux, timestamp)
      VALUES (?, ?, ?, ?)
    `;
    const ts = timestamp
      ? new Date(timestamp).toISOString().slice(0,19).replace('T',' ')
      : new Date().toISOString().slice(0,19).replace('T',' ');
    const [r] = await pool.query(sql, [suhu, humidity, lux, ts]);
    res.json({ ok: true, id: r.insertId });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// 2. Ambil data terbaru
app.get('/api/latest', async (req, res) => {
  try {
    const n = Math.max(1, Math.min(1000, parseInt(req.query.n || '50', 10)));
    const [rows] = await pool.query(
      'SELECT * FROM data_sensor ORDER BY id DESC LIMIT ?',
      [n]
    );
    res.json(rows);
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});


// 3. Summary sesuai format soal
app.get('/api/summary', async (req, res) => {
  try {
    // 1. Ambil nilai agregat (MAX, MIN, AVG suhu)
    const [agg] = await pool.query(`
      SELECT MAX(suhu) AS suhumax,
             MIN(suhu) AS suhmin,
             ROUND(AVG(suhu), 2) AS suhurata
      FROM data_sensor 
    `);
    const { suhumax, suhmin, suhurata } = agg[0];

    // 2. Ambil data dengan Suhu MAX DAN Humidity MAX
    const [top] = await pool.query(`
      SELECT id AS idx, suhu AS suhun, humidity AS humid, lux AS kecerahan,
             DATE_FORMAT(timestamp, '%Y-%m-%d %H:%i:%s') AS timestamp
      FROM data_sensor
      WHERE suhu = (SELECT MAX(suhu) FROM data_sensor)
        AND humidity = (SELECT MAX(humidity) FROM data_sensor)
      ORDER BY timestamp DESC
    `);
    
    // Konversi nilai ke tipe Number
    const topFixed = top.map(item => ({
        idx: item.idx,
        suhun: Number(item.suhun),
        // humidity dan lux sudah sesuai dengan kolom database
        humid: Number(item.humid), 
        kecerahan: Number(item.kecerahan), 
        timestamp: item.timestamp,
    }));


    // 3. Mapping untuk month_year_max (sesuai format soal)
    const month_year_max = top.map(r => {
      if (!r.timestamp) return { month_year: null }; 
      const [y, m] = r.timestamp.split(' ')[0].split('-');
      return { month_year: `${parseInt(m)}-${y}` };
    });

    res.json({
      suhumax: suhumax ? Number(suhumax) : 0,
      suhmin: suhmin ? Number(suhmin) : 0,
      suhurata: suhurata ? Number(suhurata) : 0,
      nilai_suhu_max_humid_max: topFixed,
      month_year_max
    });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// ==================================
// ========= MQTT BRIDGE ============
// ==================================

const mqttClient = mqtt.connect(process.env.MQTT_URL);

mqttClient.on('connect', () => {
  console.log('MQTT connected');
  mqttClient.subscribe('esp32/sensor'); // Menerima data sensor
});

mqttClient.on('message', async (topic, payload) => {
  if (topic !== 'esp32/sensor') return;
  try {
    const data = JSON.parse(payload.toString());
    
    // START FIX: Mapping 'temperature' dari Wokwi ke variabel 'suhu' untuk database.
    const suhu = Number(data.temperature); 
    const humidity = Number(data.humidity); // Sesuai dengan key Wokwi dan kolom DB
    const lux = Number(data.lux);           // Sesuai dengan key Wokwi dan kolom DB
    // END FIX
    
    const timestamp = new Date().toISOString().slice(0,19).replace('T',' ');
    
    // Validasi
    if (![suhu, humidity, lux].every(Number.isFinite)) {
        console.error('Invalid sensor data received:', data);
        return;
    }
    
    // Data disimpan menggunakan variabel 'suhu', 'humidity', 'lux'
    await pool.query(
      'INSERT INTO data_sensor (suhu, humidity, lux, timestamp) VALUES (?, ?, ?, ?)',
      [suhu, humidity, lux, timestamp]
    );
    console.log('Inserted from MQTT:', data);

    // Logika Kontrol Pompa/Relay
    if (suhu > 30) {
        mqttClient.publish('esp32/control', 'PUMP_ON');
    } else {
        mqttClient.publish('esp32/control', 'PUMP_OFF');
    }

  } catch (e) {
    console.error('--- MYSQL ERROR DARI MQTT ---');
    console.error('KREDENSIAL / SQL GAGAL:', e.message);
    console.error('DATA GAGAL DISIMPAN:', data);
  }
});

// Jalankan server
app.listen(HTTP_PORT, () => {
  console.log(`Server running at http://localhost:${HTTP_PORT}`);
});