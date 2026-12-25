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

// Queue of socket IDs waiting for a random partner
const waitingQueue = [];
// Active pairs: socketId -> partnerSocketId
const activePairs = new Map();

function removeFromQueue(socketId) {
  const index = waitingQueue.indexOf(socketId);
  if (index !== -1) {
    waitingQueue.splice(index, 1);
  }
}

function unpairSocket(socketId, notifyReason = 'partner_left') {
  const partnerId = activePairs.get(socketId);
  if (!partnerId) return;

  activePairs.delete(socketId);
  activePairs.delete(partnerId);

  const partnerSocket = io.sockets.sockets.get(partnerId);
  if (partnerSocket) {
    partnerSocket.emit(notifyReason, { partnerId: socketId });
  }
}

function matchUsers(socket) {
  // Remove if already queued or paired
  removeFromQueue(socket.id);
  unpairSocket(socket.id, 'partner_left');

  // Find a valid waiting partner (not self, still connected)
  while (waitingQueue.length > 0) {
    const partnerId = waitingQueue.shift();
    if (partnerId === socket.id) continue;

    const partnerSocket = io.sockets.sockets.get(partnerId);
    if (!partnerSocket || !partnerSocket.connected) continue;

    // Pair both users
    activePairs.set(socket.id, partnerId);
    activePairs.set(partnerId, socket.id);

    // One side is designated as initiator (creates WebRTC offer)
    partnerSocket.emit('matched', {
      partnerId: socket.id,
      initiator: true
    });
    socket.emit('matched', {
      partnerId,
      initiator: false
    });
    return;
  }

  // No partner available right now -> put in queue
  waitingQueue.push(socket.id);
  socket.emit('waiting', { message: 'Searching for a random partner...' });
}

function broadcastStats() {
  io.emit('stats', {
    online: io.sockets.sockets.size,
    waiting: waitingQueue.length,
    activeCalls: activePairs.size / 2
  });
}

app.get('/health', (req, res) => {
  res.json({
    status: 'ok',
    online: io.sockets.sockets.size,
    waiting: waitingQueue.length,
    activeCalls: activePairs.size / 2
  });
});

io.on('connection', (socket) => {
  console.log(`[connect] ${socket.id}`);
  broadcastStats();

  socket.on('find_partner', () => {
    matchUsers(socket);
    broadcastStats();
  });

  socket.on('skip', () => {
    matchUsers(socket);
    broadcastStats();
  });

  socket.on('stop', () => {
    removeFromQueue(socket.id);
    unpairSocket(socket.id, 'partner_left');
    socket.emit('stopped');
    broadcastStats();
  });

  // WebRTC Signaling relays (only forward to paired partner)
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

  // Optional in-call text chat relay
  socket.on('chat_message', (payload) => {
    const partnerId = activePairs.get(socket.id);
    if (!partnerId || !payload?.text) return;
    io.to(partnerId).emit('chat_message', {
      from: socket.id,
      text: String(payload.text).slice(0, 500)
    });
  });

  socket.on('disconnect', () => {
    console.log(`[disconnect] ${socket.id}`);
    removeFromQueue(socket.id);
    unpairSocket(socket.id, 'partner_left');
    broadcastStats();
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Random Video Call Signaling Server running on port ${PORT}`);
});
