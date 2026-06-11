// ============================================
// TEXNOFEST - Drone Disease Detection Backend
// Node.js + Express + Socket.io + MongoDB
// ============================================

// .env faylını oxu (əlavə paket olmadan)
const fs = require('fs');
try {
  const envFile = fs.readFileSync(__dirname + '/.env', 'utf8');
  for (const line of envFile.split('\n')) {
    const m = line.match(/^\s*([A-Z_]+)\s*=\s*(.+?)\s*$/);
    if (m && !process.env[m[1]]) process.env[m[1]] = m[2];
  }
} catch (e) {}

const express = require('express');
const http = require('http');
const cors = require('cors');
const { Server } = require('socket.io');
const mongoose = require('mongoose');

const app = express();
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: '*' } });

app.use(cors());
app.use(express.json());

const PORT = process.env.PORT || 5000;
const MONGO_URI = process.env.MONGO_URI || 'mongodb://localhost:27017/texnofest';

// ---------- MongoDB (optional - app MongoDB olmasa da işləyir) ----------
let dbConnected = false;

const detectionSchema = new mongoose.Schema({
  droneId: String,
  latitude: Number,
  longitude: Number,
  battery: Number,
  trees: [
    {
      id: Number,
      latitude: Number,
      longitude: Number,
      disease: String,
      severity: Number,
    },
  ],
  createdAt: { type: Date, default: Date.now },
});

const Detection = mongoose.model('Detection', detectionSchema);

console.log('🔎 MongoDB ünvanı:', MONGO_URI.replace(/:[^:@]+@/, ':****@'));

mongoose
  .connect(MONGO_URI, { serverSelectionTimeoutMS: 15000 })
  .then(() => {
    dbConnected = true;
    console.log('✅ MongoDB qoşuldu');
  })
  .catch((e) => {
    console.log('⚠️  MongoDB tapılmadı - yaddaşda (in-memory) işləyirik.');
    console.log('🔴 Səbəb:', e.message);
  });

// MongoDB yoxdursa, məlumatı yaddaşda saxlayırıq
const memoryStore = [];

// ---------- İSTİFADƏÇİLƏR (qeydiyyat / giriş) ----------
const userSchema = new mongoose.Schema({
  name: String,
  surname: String,
  fin: String,
  email: { type: String, unique: true, lowercase: true, trim: true },
  code: String,
  farm: {
    rows: Number, perRow: Number, extra: Number, platformCount: Number,
    extraTrees: [{ latitude: Number, longitude: Number }],
    platforms: [{
      id: Number, latitude: Number, longitude: Number,
      moisture: Number, soilTemp: Number,
      nitrogen: Number, phosphorus: Number, potassium: Number, solar: Number,
    }],
  },
  createdAt: { type: Date, default: Date.now },
});
const User = mongoose.model('User', userSchema);

// Qeydiyyat
app.post('/api/register', async (req, res) => {
  if (!dbConnected) return res.status(503).json({ error: 'Database qoşulu deyil' });
  try {
    const { name, surname, fin, email, code, farm } = req.body;
    if (!email || !code) return res.status(400).json({ error: 'Email və kod vacibdir' });
    const exists = await User.findOne({ email: email.toLowerCase().trim() });
    if (exists) return res.status(409).json({ error: 'Bu email artıq qeydiyyatdan keçib' });
    await User.create({ name, surname, fin, email, code, farm });
    console.log('👤 Yeni qeydiyyat:', email);
    res.json({ ok: true });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// Giriş
app.post('/api/login', async (req, res) => {
  if (!dbConnected) return res.status(503).json({ error: 'Database qoşulu deyil' });
  try {
    const { email, code } = req.body;
    const user = await User.findOne({ email: (email || '').toLowerCase().trim(), code });
    if (!user) return res.status(401).json({ error: 'Email və ya kod yanlışdır' });
    console.log('🔓 Giriş:', email);
    res.json({ ok: true, name: user.name, farm: user.farm });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// Yerləşdirməni yadda saxla (platformalar + əlavə ağaclar)
app.post('/api/farm', async (req, res) => {
  if (!dbConnected) return res.status(503).json({ error: 'Database qoşulu deyil' });
  try {
    const { email, code, extraTrees, platforms } = req.body;
    const user = await User.findOne({ email: (email || '').toLowerCase().trim(), code });
    if (!user) return res.status(401).json({ error: 'İstifadəçi tapılmadı' });
    user.farm.extraTrees = extraTrees || [];
    user.farm.platforms = platforms || [];
    await user.save();
    console.log('🗺️ Yerləşdirmə yadda saxlandı:', email);
    res.json({ ok: true });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// ---------- Son drone vəziyyəti ----------
let lastDroneData = null;

// ---------- REST API ----------
app.get('/api/health', (req, res) => {
  res.json({ status: 'Backend is running', mongodb: dbConnected });
});

// Dronun son vəziyyəti
app.get('/api/drone/latest', (req, res) => {
  res.json(lastDroneData || { message: 'Hələ drone məlumatı gəlməyib' });
});

// Bütün tarixçə
app.get('/api/detections', async (req, res) => {
  if (dbConnected) {
    const items = await Detection.find().sort({ createdAt: -1 }).limit(100);
    return res.json(items);
  }
  res.json(memoryStore.slice(-100).reverse());
});

// Drone HTTP ilə də məlumat göndərə bilər
app.post('/api/drone/data', async (req, res) => {
  await handleDroneData(req.body);
  res.json({ ok: true });
});

// ---------- Drone məlumatını emal et ----------
async function handleDroneData(data) {
  lastDroneData = { ...data, receivedAt: new Date() };

  // Bütün qoşulmuş app-lara canlı göndər
  io.emit('drone-update', lastDroneData);

  // Yadda saxla
  if (dbConnected) {
    try {
      await Detection.create(data);
    } catch (e) {
      console.log('DB yazma xətası:', e.message);
    }
  } else {
    memoryStore.push(lastDroneData);
    if (memoryStore.length > 1000) memoryStore.shift();
  }

  console.log(
    `📡 Drone ${data.droneId || '?'}: lat=${data.latitude}, lng=${data.longitude}, ağac sayı=${(data.trees || []).length}`
  );
}

// ---------- Socket.io (real-time) ----------
io.on('connection', (socket) => {
  console.log('🔌 Yeni bağlantı:', socket.id);

  // App qoşulanda son vəziyyəti dərhal göndər
  if (lastDroneData) socket.emit('drone-update', lastDroneData);

  // Drone Socket.io ilə məlumat göndərir
  socket.on('drone-data', (data) => handleDroneData(data));

  socket.on('disconnect', () => console.log('❌ Bağlantı kəsildi:', socket.id));
});

// ---------- Start ----------
server.listen(PORT, '0.0.0.0', () => {
  console.log(`🚀 Server running on http://localhost:${PORT}`);
  console.log('📱 Mobil app və drone bu serverə qoşula bilər');
});
