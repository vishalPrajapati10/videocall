const express = require('express');
const http = require('http');
const path = require('path');
const cors = require('cors');
const { Server } = require('socket.io');

const app = express();
app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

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

  return {
    serverStartedAt,
    uptimeSeconds: Math.floor((Date.now() - serverStartedAt) / 1000),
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
}

function broadcastStats() {
  io.emit('stats', {
    online: userToSocket.size,
    waiting: waitingQueue.length,
    activeCalls: activePairs.size / 2,
    onlineUsers: getOnlineUserIds()
  });
  emitDashboardUpdate();
}

app.get('/health', (req, res) => {
  res.json({
    status: 'ok',
    online: userToSocket.size,
    waiting: waitingQueue.length,
    activeCalls: activePairs.size / 2,
    onlineUsers: getOnlineUserIds()
  });
});

app.get('/api/dashboard', (req, res) => {
  res.json(buildDashboardSnapshot());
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

  const defaultId = generateUserId();
  userToSocket.set(defaultId, socket.id);
  socketToUser.set(socket.id, defaultId);
  userConnectedAt.set(socket.id, Date.now());
  console.log(`[connect] ${socket.id} (${defaultId})`);
  logEvent('connect', `${defaultId} connected`);

  socket.emit('registered', {
    userId: defaultId,
    onlineUsers: getOnlineUserIds()
  });
  broadcastStats();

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
    logEvent('register', `${oldId} -> ${requestedId}`);
    socket.emit('registered', {
      userId: requestedId,
      onlineUsers: getOnlineUserIds()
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

    const targetSocketId = userToSocket.get(targetUserId);
    const targetSocket = targetSocketId ? io.sockets.sockets.get(targetSocketId) : null;
    if (!targetSocket || !targetSocket.connected) {
      socket.emit('call_error', { message: `User "${targetUserId}" is offline.` });
      return;
    }

    const fromUserId = socketToUser.get(socket.id) || socket.id;
    totalMessagesCount++;
    logEvent('private_message', `${fromUserId} -> ${targetUserId}`);
    emitDashboardUpdate();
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
