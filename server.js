const express = require('express');
const http = require('http');
const path = require('path');
const fs = require('fs');
const cors = require('cors');
const { Server } = require('socket.io');
const admin = require('firebase-admin');
const multer = require('multer');
const mysql = require('mysql2/promise');

// Initialize Firebase Admin SDK safely (supports FIREBASE_SERVICE_ACCOUNT env var or local JSON file)
let fcmEnabled = false;
try {
  const serviceAccountJson = process.env.FIREBASE_SERVICE_ACCOUNT;
  const localKeyPath = path.join(__dirname, 'firebase-service-account.json');
  let credential = null;

  if (serviceAccountJson) {
    credential = admin.credential.cert(JSON.parse(serviceAccountJson));
  } else if (fs.existsSync(localKeyPath)) {
    credential = admin.credential.cert(require(localKeyPath));
  }

  if (credential) {
    admin.initializeApp({ credential });
    fcmEnabled = true;
    console.log('[FCM] Firebase Admin initialized.');
  } else {
    console.log('[FCM] FIREBASE_SERVICE_ACCOUNT not set — push notifications disabled until configured.');
  }
} catch (err) {
  console.error('[FCM] Initialization error:', err.message);
}

const app = express();
app.set('trust proxy', 1);
app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public'), { index: false }));

// Photos & Videos upload storage
const uploadsDir = path.join(__dirname, 'uploads');
if (!fs.existsSync(uploadsDir)) {
  fs.mkdirSync(uploadsDir, { recursive: true });
}
app.use('/uploads', express.static(uploadsDir));

const mediaMetaPath = path.join(uploadsDir, 'media.json');
let mediaItems = [];
try {
  if (fs.existsSync(mediaMetaPath)) {
    mediaItems = JSON.parse(fs.readFileSync(mediaMetaPath, 'utf8'));
  }
} catch {
  mediaItems = [];
}

function saveMediaMeta() {
  try {
    fs.writeFileSync(mediaMetaPath, JSON.stringify(mediaItems, null, 2));
  } catch (err) {
    console.error('[Media] Failed to save metadata:', err.message);
  }
}

const storage = multer.diskStorage({
  destination: (req, file, cb) => cb(null, uploadsDir),
  filename: (req, file, cb) => {
    const ext = path.extname(file.originalname || '').toLowerCase();
    cb(null, `${Date.now()}_${Math.random().toString(36).slice(2, 8)}${ext}`);
  }
});

const upload = multer({
  storage,
  limits: { fileSize: 50 * 1024 * 1024 },
  fileFilter: (req, file, cb) => {
    if (file.mimetype.startsWith('image/') || file.mimetype.startsWith('video/')) {
      cb(null, true);
    } else {
      cb(new Error('Only image and video files are allowed.'));
    }
  }
});

const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: '*',
    methods: ['GET', 'POST']
  },
  transports: ['websocket', 'polling']
});

// Random matchmaking queue (socket IDs)
const waitingQueue = [];
// Active 1-to-1 call pairs: socketId -> partnerSocketId
const activePairs = new Map();
// User registry: userId -> socketId, and socketId -> userId
const userToSocket = new Map();
const socketToUser = new Map();
// Pending ringing calls: calleeSocketId -> { fromSocketId, fromUserId, callType }
const pendingCalls = new Map();
// FCM token registry: userId -> fcmToken
const userFcmTokens = new Map();
// Persistent list of all users who have installed/opened the app
const usersMetaPath = path.join(uploadsDir, 'users.json');
const knownUsers = new Set();
try {
  if (fs.existsSync(usersMetaPath)) {
    const saved = JSON.parse(fs.readFileSync(usersMetaPath, 'utf8'));
    if (Array.isArray(saved)) saved.forEach((id) => knownUsers.add(id));
  }
} catch {
  // ignore
}

function saveKnownUsers() {
  try {
    fs.writeFileSync(usersMetaPath, JSON.stringify(Array.from(knownUsers), null, 2));
  } catch (err) {
    console.error('[Users] Save failed:', err.message);
  }
}

function getAllKnownUserIds() {
  return Array.from(knownUsers);
}

async function sendFcmToToken(token, { title, body, data = {} }) {
  if (!fcmEnabled || !token) return;
  try {
    await admin.messaging().send({
      token,
      data: {
        ...Object.fromEntries(Object.entries(data).map(([k, v]) => [k, String(v)])),
        title: String(title),
        body: String(body)
      },
      android: {
        priority: 'high'
      }
    });
    logEvent('fcm_sent', `Push sent: ${title}`);
    emitDashboardUpdate();
  } catch (err) {
    console.error('[FCM] Token send failed:', err.message);
    logEvent('fcm_error', err.message);
  }
}

async function sendFcmToTopic(topic, { title, body, data = {} }) {
  if (!fcmEnabled || !topic) return;
  try {
    await admin.messaging().send({
      topic,
      data: {
        ...Object.fromEntries(Object.entries(data).map(([k, v]) => [k, String(v)])),
        title: String(title),
        body: String(body)
      },
      android: {
        priority: 'high'
      }
    });
    logEvent('fcm_topic_sent', `Topic (${topic}): ${title}`);
    emitDashboardUpdate();
  } catch (err) {
    console.error('[FCM] Topic send failed:', err.message);
    logEvent('fcm_error', err.message);
  }
}

// Dashboard tracking state
const serverStartedAt = Date.now();
let totalCallsCount = 0;
let totalMessagesCount = 0;
const userConnectedAt = new Map(); // socketId -> timestamp
const activeCallMeta = new Map();  // pairKey -> { userA, userB, mode, startedAt }
const recentEvents = [];           // capped at 50 entries

function getPairKey(socketA, socketB) {
  return socketA < socketB ? `${socketA}:${socketB}` : `${socketB}:${socketA}`;
}

function logEvent(type, detail) {
  recentEvents.unshift({
    id: Date.now() + '_' + Math.random().toString(36).slice(2, 6),
    type,
    detail,
    timestamp: Date.now()
  });
  if (recentEvents.length > 50) {
    recentEvents.length = 50;
  }
}

function generateUserId() {
  return 'user_' + Math.floor(1000 + Math.random() * 9000);
}

function getOnlineUserIds() {
  return Array.from(userToSocket.keys());
}

function getSocketStatus(socketId) {
  if (activePairs.has(socketId)) return 'In Call';
  if (waitingQueue.includes(socketId)) return 'Waiting';
  if (pendingCalls.has(socketId)) return 'Ringing';
  return 'Online';
}

function buildDashboardSnapshot() {
  const users = [];
  for (const [socketId, userId] of socketToUser.entries()) {
    users.push({
      userId,
      socketId,
      status: getSocketStatus(socketId),
      connectedAt: userConnectedAt.get(socketId) || serverStartedAt
    });
  }

  const waiting = waitingQueue.map((sid) => ({
    socketId: sid,
    userId: socketToUser.get(sid) || sid
  }));

  const uptimeSeconds = Math.floor((Date.now() - serverStartedAt) / 1000);
  const monthlyLimitHours = 750;
  const baseOffsetHours = Number(process.env.RENDER_USED_HOURS_OFFSET || 0) || 0;
  const usedHours = Number((baseOffsetHours + uptimeSeconds / 3600).toFixed(2));
  const remainingHours = Number(Math.max(0, monthlyLimitHours - usedHours).toFixed(2));
  const usedPercent = Number(Math.min(100, (usedHours / monthlyLimitHours) * 100).toFixed(2));

  return {
    serverStartedAt,
    uptimeSeconds,
    renderQuota: {
      monthlyLimitHours,
      usedHours,
      remainingHours,
      usedPercent
    },
    counts: {
      onlineUsers: users.length,
      activeCalls: activePairs.size / 2,
      waitingQueue: waiting.length,
      totalCalls: totalCallsCount,
      totalMessages: totalMessagesCount
    },
    users,
    activeCalls: Array.from(activeCallMeta.values()),
    waiting,
    recentEvents
  };
}

function emitDashboardUpdate() {
  io.to('dashboard').emit('dashboard_update', buildDashboardSnapshot());
}

function removeFromQueue(socketId) {
  const index = waitingQueue.indexOf(socketId);
  if (index !== -1) {
    waitingQueue.splice(index, 1);
  }
}

function clearPendingCallFor(socketId) {
  const incoming = pendingCalls.get(socketId);
  if (incoming) {
    pendingCalls.delete(socketId);
    const caller = io.sockets.sockets.get(incoming.fromSocketId);
    caller?.emit('call_rejected', { from: socketToUser.get(socketId) || socketId });
  }
  for (const [calleeId, info] of pendingCalls.entries()) {
    if (info.fromSocketId === socketId) {
      pendingCalls.delete(calleeId);
      const callee = io.sockets.sockets.get(calleeId);
      callee?.emit('call_cancelled', { from: info.fromUserId });
    }
  }
}

function unpairSocket(socketId, eventName = 'partner_left') {
  const partnerId = activePairs.get(socketId);
  if (!partnerId) return;

  activePairs.delete(socketId);
  activePairs.delete(partnerId);
  activeCallMeta.delete(getPairKey(socketId, partnerId));

  const partnerSocket = io.sockets.sockets.get(partnerId);
  if (partnerSocket) {
    partnerSocket.emit(eventName, {
      from: socketToUser.get(socketId) || socketId,
      partnerId: socketId
    });
  }
}

function matchRandomUsers(socket) {
  removeFromQueue(socket.id);
  unpairSocket(socket.id, 'partner_left');

  while (waitingQueue.length > 0) {
    const partnerId = waitingQueue.shift();
    if (partnerId === socket.id) continue;

    const partnerSocket = io.sockets.sockets.get(partnerId);
    if (!partnerSocket || !partnerSocket.connected) continue;

    const userA = socketToUser.get(partnerId) || partnerId;
    const userB = socketToUser.get(socket.id) || socket.id;

    activePairs.set(socket.id, partnerId);
    activePairs.set(partnerId, socket.id);
    activeCallMeta.set(getPairKey(socket.id, partnerId), {
      userA,
      userB,
      mode: 'Random Video',
      startedAt: Date.now()
    });
    totalCallsCount++;
    logEvent('matched', `${userA} <-> ${userB} (Random Video)`);

    partnerSocket.emit('matched', {
      partnerId: userB,
      initiator: true
    });
    socket.emit('matched', {
      partnerId: userA,
      initiator: false
    });
    return;
  }

  waitingQueue.push(socket.id);
  socket.emit('waiting', { message: 'Searching for a random partner...' });

  // Notify offline/background app users that someone is waiting on video call
  const callerUserId = socketToUser.get(socket.id) || socket.id;
  sendFcmToTopic('videocall_all', {
    title: 'Someone is video calling you!',
    body: `${callerUserId} is waiting for a random video call. Tap to join.`,
    data: { type: 'video_call', senderId: callerUserId }
  });
}

function broadcastStats() {
  io.emit('stats', {
    online: userToSocket.size,
    waiting: waitingQueue.length,
    activeCalls: activePairs.size / 2,
    onlineUsers: getOnlineUserIds(),
    allUsers: getAllKnownUserIds()
  });
  emitDashboardUpdate();
}

// Optional Hostinger Remote MySQL storage (keeps Photos & Videos permanently in u993673116_Video)
let mysqlPool = null;
let mysqlEnabled = false;
async function initMysqlStorage() {
  const host = String(process.env.MYSQL_HOST || '').trim();
  const database = String(process.env.MYSQL_DATABASE || 'u993673116_Video').trim();
  const user = String(process.env.MYSQL_USER || 'u993673116_VideoUser').trim();
  const password = String(process.env.MYSQL_PASSWORD || 'Video@321@').trim();
  const port = Number(process.env.MYSQL_PORT || 3306);

  if (!host) {
    console.log('[MySQL] MYSQL_HOST not set — using local disk storage.');
    return;
  }
  try {
    mysqlPool = mysql.createPool({
      host,
      port,
      user,
      password,
      database,
      waitForConnections: true,
      connectionLimit: 5,
      maxAllowedPacket: 64 * 1024 * 1024
    });
    await mysqlPool.query(`CREATE TABLE IF NOT EXISTS media_files (
      id VARCHAR(64) PRIMARY KEY,
      type VARCHAR(16) NOT NULL,
      category VARCHAR(16) NOT NULL DEFAULT 'normal',
      original_name VARCHAR(255) NOT NULL,
      filename VARCHAR(255) NOT NULL,
      mime_type VARCHAR(100) NOT NULL,
      size BIGINT NOT NULL DEFAULT 0,
      file_data LONGBLOB,
      file_url TEXT,
      created_at BIGINT NOT NULL
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`);
    // Ensure file_data column exists if table was created earlier without it
    await mysqlPool.query('ALTER TABLE media_files ADD COLUMN IF NOT EXISTS file_data LONGBLOB').catch(() => {});
    mysqlEnabled = true;
    console.log(`[MySQL] Connected to ${host}/${database}`);
  } catch (err) {
    console.error('[MySQL] Connection failed:', err.message);
  }
}
initMysqlStorage();

app.get('/health', (req, res) => {
  res.json({
    status: 'ok',
    fcmEnabled,
    mysqlEnabled,
    online: userToSocket.size,
    waiting: waitingQueue.length,
    activeCalls: activePairs.size / 2,
    onlineUsers: getOnlineUserIds()
  });
});

app.get('/api/dashboard', (req, res) => {
  res.json(buildDashboardSnapshot());
});

function getBaseUrl(req) {
  const proto = String(req.headers['x-forwarded-proto'] || req.protocol || 'https').split(',')[0].trim();
  return `${proto}://${req.get('host')}`;
}

const HOSTINGER_MEDIA_API = String(process.env.HOSTINGER_MEDIA_API || '').trim().replace(/\/+$/, '');

// Photos & Videos REST API (stores in Hostinger MySQL when MYSQL_HOST is set, else local disk)
app.get('/api/media', async (req, res) => {
  const filterType = String(req.query.type || '').toLowerCase();
  const filterCategory = String(req.query.category || '').toLowerCase();
  const baseUrl = getBaseUrl(req);

  if (mysqlEnabled && mysqlPool) {
    try {
      const where = [];
      const params = [];
      if (filterType === 'photo' || filterType === 'video') {
        where.push('type = ?');
        params.push(filterType);
      }
      if (filterCategory === 'normal' || filterCategory === 'adult') {
        where.push('category = ?');
        params.push(filterCategory);
      }
      const sql = `SELECT id, type, category, original_name AS originalName, filename, mime_type AS mimeType, size, created_at AS createdAt FROM media_files ${where.length ? 'WHERE ' + where.join(' AND ') : ''} ORDER BY created_at DESC`;
      const [rows] = await mysqlPool.query(sql, params);
      return res.json({
        status: 'ok',
        count: rows.length,
        items: rows.map((row) => ({
          ...row,
          url: `${baseUrl}/api/media/file/${row.id}`
        }))
      });
    } catch (err) {
      return res.status(500).json({ status: 'error', message: 'MySQL fetch failed: ' + err.message });
    }
  }

  let filtered = mediaItems;
  if (filterType === 'photo' || filterType === 'video') {
    filtered = filtered.filter((item) => item.type === filterType);
  }
  if (filterCategory === 'normal' || filterCategory === 'adult') {
    filtered = filtered.filter((item) => (item.category || 'normal') === filterCategory);
  }

  res.json({
    status: 'ok',
    count: filtered.length,
    items: filtered.map((item) => ({
      ...item,
      category: item.category || 'normal',
      url: `${baseUrl}/uploads/${item.filename}`
    }))
  });
});

app.get('/api/media/file/:id', async (req, res) => {
  if (!mysqlEnabled || !mysqlPool) {
    return res.status(404).send('Not found');
  }
  try {
    const [rows] = await mysqlPool.query(
      'SELECT mime_type, original_name, file_data FROM media_files WHERE id = ? LIMIT 1',
      [req.params.id]
    );
    if (!rows.length || !rows[0].file_data) {
      return res.status(404).send('Media not found');
    }
    res.setHeader('Content-Type', rows[0].mime_type || 'application/octet-stream');
    res.setHeader('Cache-Control', 'public, max-age=86400');
    return res.send(rows[0].file_data);
  } catch (err) {
    return res.status(500).send(err.message);
  }
});

app.post('/api/media/upload', upload.any(), async (req, res) => {
  const files = req.files || [];
  if (!files.length) {
    return res.status(400).json({ status: 'error', message: 'No photo or video files uploaded.' });
  }
  const rawCategory = String(req.body?.category || req.query?.category || 'normal').toLowerCase();
  const category = rawCategory === 'adult' ? 'adult' : 'normal';
  const baseUrl = getBaseUrl(req);

  if (mysqlEnabled && mysqlPool) {
    try {
      const uploadedItems = [];
      for (let index = 0; index < files.length; index++) {
        const file = files[index];
        const type = file.mimetype.startsWith('video/') ? 'video' : 'photo';
        const id = `media_${Date.now()}_${index}`;
        const now = Date.now();
        const buffer = fs.readFileSync(file.path);
        const url = `${baseUrl}/api/media/file/${id}`;
        await mysqlPool.query(
          'INSERT INTO media_files (id, type, category, original_name, filename, mime_type, size, file_data, file_url, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
          [id, type, category, file.originalname, file.filename, file.mimetype, file.size, buffer, url, now]
        );
        fs.unlink(file.path, () => {});
        uploadedItems.push({
          id,
          type,
          category,
          originalName: file.originalname,
          filename: file.filename,
          mimeType: file.mimetype,
          size: file.size,
          url,
          createdAt: now
        });
      }
      logEvent('media_upload', `Saved ${uploadedItems.length} ${category} file(s) to MySQL`);
      emitDashboardUpdate();
      return res.status(201).json({
        status: 'ok',
        count: uploadedItems.length,
        item: uploadedItems[0],
        items: uploadedItems
      });
    } catch (err) {
      return res.status(500).json({ status: 'error', message: 'MySQL upload failed: ' + err.message });
    }
  }

  const uploadedItems = files.map((file, index) => {
    const type = file.mimetype.startsWith('video/') ? 'video' : 'photo';
    const item = {
      id: `media_${Date.now()}_${index}`,
      type,
      category,
      originalName: file.originalname,
      filename: file.filename,
      mimeType: file.mimetype,
      size: file.size,
      createdAt: Date.now()
    };
    mediaItems.unshift(item);
    return {
      ...item,
      url: `${baseUrl}/uploads/${item.filename}`
    };
  });

  saveMediaMeta();
  logEvent('media_upload', `Uploaded ${uploadedItems.length} ${category} file(s)`);
  emitDashboardUpdate();

  res.status(201).json({
    status: 'ok',
    count: uploadedItems.length,
    item: uploadedItems[0],
    items: uploadedItems
  });
});

app.delete('/api/media/:id', async (req, res) => {
  if (mysqlEnabled && mysqlPool) {
    try {
      const [result] = await mysqlPool.query('DELETE FROM media_files WHERE id = ?', [req.params.id]);
      if (!result.affectedRows) {
        return res.status(404).json({ status: 'error', message: 'Media not found.' });
      }
      return res.json({ status: 'ok', deletedId: req.params.id });
    } catch (err) {
      return res.status(500).json({ status: 'error', message: 'MySQL delete failed: ' + err.message });
    }
  }

  const idx = mediaItems.findIndex((m) => m.id === req.params.id);
  if (idx === -1) {
    return res.status(404).json({ status: 'error', message: 'Media not found.' });
  }
  const [removed] = mediaItems.splice(idx, 1);
  saveMediaMeta();
  const filePath = path.join(uploadsDir, removed.filename);
  if (fs.existsSync(filePath)) {
    fs.unlinkSync(filePath);
  }
  res.json({ status: 'ok', deletedId: removed.id });
});

app.use((err, req, res, next) => {
  console.error('[Express Error]', err.message);
  res.status(err.status || 500).json({ status: 'error', message: err.message || 'Server error' });
});

app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'dashboard.html'));
});

app.get('/demo', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

app.get('/dashboard', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'dashboard.html'));
});

io.on('connection', (socket) => {
  // Allow dashboard viewers to connect without appearing as a callable user
  if (socket.handshake.query?.role === 'dashboard') {
    socket.join('dashboard');
    socket.emit('dashboard_update', buildDashboardSnapshot());
    return;
  }

  const queryUserId = String(socket.handshake.query?.userId || '').trim();
  const defaultId = queryUserId || generateUserId();
  const previousSocketId = userToSocket.get(defaultId);
  if (previousSocketId && previousSocketId !== socket.id) {
    socketToUser.delete(previousSocketId);
  }
  userToSocket.set(defaultId, socket.id);
  socketToUser.set(socket.id, defaultId);
  userConnectedAt.set(socket.id, Date.now());
  if (!knownUsers.has(defaultId)) {
    knownUsers.add(defaultId);
    saveKnownUsers();
  }
  console.log(`[connect] ${socket.id} (${defaultId})`);
  logEvent('connect', `${defaultId} connected`);

  socket.emit('registered', {
    userId: defaultId,
    onlineUsers: getOnlineUserIds(),
    allUsers: getAllKnownUserIds()
  });
  broadcastStats();

  socket.on('register_fcm_token', (payload) => {
    const token = String(payload?.token || '').trim();
    if (!token) return;
    const userId = socketToUser.get(socket.id) || socket.id;
    userFcmTokens.set(userId, token);
    logEvent('fcm_register', `${userId} registered push token`);
  });

  socket.on('register', (payload) => {
    const requestedId = String(payload?.userId || '').trim();
    if (!requestedId) return;

    const existingSocketId = userToSocket.get(requestedId);
    if (existingSocketId && existingSocketId !== socket.id) {
      socket.emit('call_error', { message: `User ID "${requestedId}" is already in use.` });
      return;
    }

    const oldId = socketToUser.get(socket.id);
    if (oldId) userToSocket.delete(oldId);

    userToSocket.set(requestedId, socket.id);
    socketToUser.set(socket.id, requestedId);
    if (!knownUsers.has(requestedId)) {
      knownUsers.add(requestedId);
      saveKnownUsers();
    }
    logEvent('register', `${oldId} -> ${requestedId}`);
    socket.emit('registered', {
      userId: requestedId,
      onlineUsers: getOnlineUserIds(),
      allUsers: getAllKnownUserIds()
    });
    broadcastStats();
  });

  socket.on('call_user', (payload) => {
    const targetUserId = String(payload?.to || '').trim();
    const callType = payload?.callType === 'audio' ? 'audio' : 'video';
    const callerUserId = socketToUser.get(socket.id) || socket.id;

    if (!targetUserId) {
      socket.emit('call_error', { message: 'Target user ID is required.' });
      return;
    }
    if (targetUserId === callerUserId) {
      socket.emit('call_error', { message: 'You cannot call yourself.' });
      return;
    }

    const targetSocketId = userToSocket.get(targetUserId);
    const targetSocket = targetSocketId ? io.sockets.sockets.get(targetSocketId) : null;
    if (!targetSocket || !targetSocket.connected) {
      const targetToken = userFcmTokens.get(targetUserId);
      if (targetToken) {
        sendFcmToToken(targetToken, {
          title: 'Incoming Video Call',
          body: `${callerUserId} is video calling you!`,
          data: { type: 'video_call', senderId: callerUserId }
        });
      }
      socket.emit('call_error', { message: `User "${targetUserId}" is offline.` });
      return;
    }
    if (activePairs.has(targetSocketId) || pendingCalls.has(targetSocketId)) {
      socket.emit('call_error', { message: `User "${targetUserId}" is busy on another call.` });
      return;
    }

    pendingCalls.set(targetSocketId, {
      fromSocketId: socket.id,
      fromUserId: callerUserId,
      callType
    });
    logEvent('call_user', `${callerUserId} calling ${targetUserId} (${callType})`);
    emitDashboardUpdate();

    socket.emit('outgoing_call', { to: targetUserId, callType });
    targetSocket.emit('incoming_call', { from: callerUserId, callType });
  });

  socket.on('accept_call', (payload) => {
    const pending = pendingCalls.get(socket.id);
    const callerSocketId = pending?.fromSocketId || userToSocket.get(String(payload?.to || '').trim());
    const callerSocket = callerSocketId ? io.sockets.sockets.get(callerSocketId) : null;
    if (!callerSocket || !callerSocket.connected) {
      pendingCalls.delete(socket.id);
      socket.emit('call_error', { message: 'Caller disconnected.' });
      return;
    }

    const callType = pending?.callType || (payload?.callType === 'audio' ? 'audio' : 'video');
    pendingCalls.delete(socket.id);

    removeFromQueue(socket.id);
    removeFromQueue(callerSocketId);
    activePairs.set(socket.id, callerSocketId);
    activePairs.set(callerSocketId, socket.id);

    const calleeUserId = socketToUser.get(socket.id) || socket.id;
    const callerUserId = socketToUser.get(callerSocketId) || callerSocketId;

    activeCallMeta.set(getPairKey(socket.id, callerSocketId), {
      userA: callerUserId,
      userB: calleeUserId,
      mode: callType === 'audio' ? 'Direct Audio' : 'Direct Video',
      startedAt: Date.now()
    });
    totalCallsCount++;
    logEvent('call_accepted', `${callerUserId} <-> ${calleeUserId} (${callType})`);

    callerSocket.emit('call_accepted', {
      partnerId: calleeUserId,
      callType,
      initiator: true
    });
    socket.emit('call_accepted', {
      partnerId: callerUserId,
      callType,
      initiator: false
    });
    broadcastStats();
  });

  socket.on('reject_call', () => {
    const pending = pendingCalls.get(socket.id);
    if (!pending) return;
    pendingCalls.delete(socket.id);
    const calleeId = socketToUser.get(socket.id) || socket.id;
    logEvent('call_rejected', `${calleeId} rejected ${pending.fromUserId}`);
    emitDashboardUpdate();
    const callerSocket = io.sockets.sockets.get(pending.fromSocketId);
    callerSocket?.emit('call_rejected', { from: calleeId });
  });

  socket.on('cancel_call', () => {
    clearPendingCallFor(socket.id);
    emitDashboardUpdate();
  });

  socket.on('end_call', () => {
    const userId = socketToUser.get(socket.id) || socket.id;
    removeFromQueue(socket.id);
    clearPendingCallFor(socket.id);
    unpairSocket(socket.id, 'call_ended');
    logEvent('call_ended', `${userId} ended call`);
    socket.emit('call_ended', { from: userId });
    broadcastStats();
  });

  socket.on('switch_call_type', (payload) => {
    const partnerId = activePairs.get(socket.id);
    if (!partnerId) return;
    const callType = payload?.callType === 'audio' ? 'audio' : 'video';
    const userId = socketToUser.get(socket.id) || socket.id;
    const meta = activeCallMeta.get(getPairKey(socket.id, partnerId));
    if (meta) {
      meta.mode = callType === 'audio' ? 'Audio' : 'Video';
    }
    logEvent('switch_call_type', `${userId} switched to ${callType}`);
    emitDashboardUpdate();
    io.to(partnerId).emit('call_type_changed', { from: userId, callType });
  });

  socket.on('find_partner', () => {
    matchRandomUsers(socket);
    broadcastStats();
  });

  socket.on('skip', () => {
    matchRandomUsers(socket);
    broadcastStats();
  });

  socket.on('stop', () => {
    removeFromQueue(socket.id);
    unpairSocket(socket.id, 'partner_left');
    socket.emit('stopped');
    broadcastStats();
  });

  socket.on('offer', (payload) => {
    const partnerId = activePairs.get(socket.id);
    if (!partnerId) return;
    io.to(partnerId).emit('offer', {
      from: socket.id,
      sdp: payload?.sdp ?? payload
    });
  });

  socket.on('answer', (payload) => {
    const partnerId = activePairs.get(socket.id);
    if (!partnerId) return;
    io.to(partnerId).emit('answer', {
      from: socket.id,
      sdp: payload?.sdp ?? payload
    });
  });

  socket.on('ice_candidate', (payload) => {
    const partnerId = activePairs.get(socket.id);
    if (!partnerId) return;
    io.to(partnerId).emit('ice_candidate', {
      from: socket.id,
      candidate: payload?.candidate ?? payload
    });
  });

  socket.on('chat_message', (payload) => {
    const partnerId = activePairs.get(socket.id);
    if (!partnerId || !payload?.text) return;
    const fromUserId = socketToUser.get(socket.id) || socket.id;
    totalMessagesCount++;
    logEvent('in_call_chat', `${fromUserId} sent in-call message`);
    emitDashboardUpdate();
    io.to(partnerId).emit('chat_message', {
      from: fromUserId,
      text: String(payload.text).slice(0, 500)
    });
  });

  socket.on('private_message', (payload) => {
    const targetUserId = String(payload?.to || '').trim();
    const text = String(payload?.text || '').trim().slice(0, 1000);
    if (!targetUserId || !text) return;

    const fromUserId = socketToUser.get(socket.id) || socket.id;
    const targetToken = userFcmTokens.get(targetUserId);
    const targetSocketId = userToSocket.get(targetUserId);
    const targetSocket = targetSocketId ? io.sockets.sockets.get(targetSocketId) : null;

    if (!targetSocket || !targetSocket.connected) {
      if (targetToken) {
        totalMessagesCount++;
        logEvent('private_message_fcm', `${fromUserId} -> ${targetUserId} (offline push)`);
        sendFcmToToken(targetToken, {
          title: `New message from ${fromUserId}`,
          body: text,
          data: { type: 'chat', senderId: fromUserId }
        });
        emitDashboardUpdate();
        return;
      }
      socket.emit('call_error', { message: `User "${targetUserId}" is offline.` });
      return;
    }

    totalMessagesCount++;
    logEvent('private_message', `${fromUserId} -> ${targetUserId}`);
    emitDashboardUpdate();
    if (targetToken) {
      sendFcmToToken(targetToken, {
        title: `New message from ${fromUserId}`,
        body: text,
        data: { type: 'chat', senderId: fromUserId }
      });
    }
    targetSocket.emit('private_message', {
      from: fromUserId,
      to: targetUserId,
      text,
      timestamp: Date.now()
    });
  });

  socket.on('disconnect', () => {
    console.log(`[disconnect] ${socket.id}`);
    const userId = socketToUser.get(socket.id);
    removeFromQueue(socket.id);
    clearPendingCallFor(socket.id);
    unpairSocket(socket.id, 'partner_left');
    userConnectedAt.delete(socket.id);
    if (userId) {
      userToSocket.delete(userId);
      socketToUser.delete(socket.id);
      logEvent('disconnect', `${userId} disconnected`);
    }
    broadcastStats();
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Video Call Signaling Server running on port ${PORT}`);
});
