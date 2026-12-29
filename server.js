const express = require('express');
const http = require('http');
const path = require('path');
const fs = require('fs');
const cors = require('cors');
const { Server } = require('socket.io');
const admin = require('firebase-admin');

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

const dataDir = path.join(__dirname, 'data');
if (!fs.existsSync(dataDir)) {
  fs.mkdirSync(dataDir, { recursive: true });
}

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
// Global group chat history (last 50 messages)
const globalChatHistory = [];
// Persistent list of all users who have installed/opened the app
const usersMetaPath = path.join(dataDir, 'users.json');
const userRecords = new Map(); // userId -> { userId, firstSeen, lastSeen, hasFcmToken }
try {
  if (fs.existsSync(usersMetaPath)) {
    const saved = JSON.parse(fs.readFileSync(usersMetaPath, 'utf8'));
    if (Array.isArray(saved)) {
      saved.forEach((entry) => {
        if (typeof entry === 'string') {
          userRecords.set(entry, { userId: entry, firstSeen: Date.now(), lastSeen: Date.now(), hasFcmToken: false });
        } else if (entry && entry.userId) {
          userRecords.set(entry.userId, entry);
        }
      });
    }
  }
} catch {
  // ignore
}

function saveKnownUsers() {
  try {
    fs.writeFileSync(usersMetaPath, JSON.stringify(Array.from(userRecords.values()), null, 2));
  } catch (err) {
    console.error('[Users] Save failed:', err.message);
  }
}

function upsertUserRecord(userId, extra = {}) {
  if (!userId) return;
  const now = Date.now();
  const prev = userRecords.get(userId) || {
    userId,
    firstSeen: now,
    lastSeen: now,
    hasFcmToken: false
  };
  userRecords.set(userId, { ...prev, ...extra, userId, lastSeen: now });
  saveKnownUsers();
}

function getAllKnownUserIds() {
  return Array.from(userRecords.keys());
}

function getAllUserRecords() {
  return Array.from(userRecords.values())
    .map((rec) => ({
      ...rec,
      online: userToSocket.has(rec.userId),
      hasFcmToken: Boolean(rec.hasFcmToken || userFcmTokens.has(rec.userId))
    }))
    .sort((a, b) => b.lastSeen - a.lastSeen);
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
    allUsersList: getAllUserRecords(),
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

app.get('/health', (req, res) => {
  res.json({
    status: 'ok',
    fcmEnabled,
    online: userToSocket.size,
    waiting: waitingQueue.length,
    activeCalls: activePairs.size / 2,
    onlineUsers: getOnlineUserIds()
  });
});

app.get('/api/dashboard', (req, res) => {
  res.json(buildDashboardSnapshot());
});

app.get('/api/users', (req, res) => {
  const users = getAllUserRecords();
  res.json({ status: 'ok', count: users.length, users });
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
  const queryDisplayName = String(socket.handshake.query?.displayName || '').trim();
  const defaultId = queryUserId || generateUserId();
  const previousSocketId = userToSocket.get(defaultId);
  if (previousSocketId && previousSocketId !== socket.id) {
    socketToUser.delete(previousSocketId);
  }
  userToSocket.set(defaultId, socket.id);
  socketToUser.set(socket.id, defaultId);
  userConnectedAt.set(socket.id, Date.now());
  upsertUserRecord(defaultId, queryDisplayName ? { displayName: queryDisplayName } : {});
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
    upsertUserRecord(userId, { hasFcmToken: true });
    logEvent('fcm_register', `${userId} registered push token`);
    emitDashboardUpdate();
  });

  socket.on('register', (payload) => {
    const requestedId = String(payload?.userId || '').trim();
    const displayName = String(payload?.displayName || '').trim();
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
    upsertUserRecord(requestedId, displayName ? { displayName } : {});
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

  socket.on('join_global_chat', () => {
    socket.emit('global_chat_history', { messages: globalChatHistory });
  });

  socket.on('global_chat_message', (payload) => {
    const text = String(payload?.text || '').trim().slice(0, 1000);
    if (!text) return;
    const senderId = socketToUser.get(socket.id) || socket.id;
    const senderName = String(payload?.senderName || userRecords.get(senderId)?.displayName || senderId).trim();
    const msg = {
      id: `g_${Date.now()}`,
      senderId,
      senderName,
      text,
      timestamp: Date.now()
    };
    globalChatHistory.push(msg);
    if (globalChatHistory.length > 50) globalChatHistory.shift();
    totalMessagesCount++;
    logEvent('global_chat', `${senderName}: ${text.slice(0, 40)}`);
    emitDashboardUpdate();
    io.emit('global_chat_message', msg);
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
