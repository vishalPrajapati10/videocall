# Random 1-to-1 Video Call Backend (Android + Web)

Real-time random video call signaling & matchmaking server built with **Node.js**, **Express**, **Socket.io**, and **WebRTC**.

## Tech Stack
- **Video/Audio Streaming:** WebRTC (Peer-to-Peer, STUN/TURN)
- **Signaling & Random Matchmaking:** Socket.io (WebSockets)
- **Demo Client:** `public/index.html` (open in two browser tabs/devices to test immediately)

## Run Locally
```bash
npm install
npm start
```
Server runs on `http://localhost:3000` (health check: `GET /health`).

## Socket.io Events (For Android App)

Use `io.socket:socket.io-client` + Google/Stream WebRTC Android SDK (`org.webrtc` / `io.getstream:stream-webrtc-android`).

### Client -> Server
| Event | Payload | Description |
|---|---|---|
| `find_partner` | none | Join the random matchmaking queue |
| `skip` | none | Leave current partner and find a new one |
| `stop` | none | Leave call & queue |
| `offer` | `{ sdp }` | Forward WebRTC SDP offer to partner |
| `answer` | `{ sdp }` | Forward WebRTC SDP answer to partner |
| `ice_candidate` | `{ candidate }` | Forward ICE candidate to partner |
| `chat_message` | `{ text }` | Send optional text message to partner |

### Server -> Client
| Event | Payload | Description |
|---|---|---|
| `waiting` | `{ message }` | Waiting in queue for a partner |
| `matched` | `{ partnerId, initiator }` | Paired with a random user (`initiator: true` creates SDP offer) |
| `offer` | `{ from, sdp }` | Incoming WebRTC SDP offer |
| `answer` | `{ from, sdp }` | Incoming WebRTC SDP answer |
| `ice_candidate` | `{ from, candidate }` | Incoming ICE candidate |
| `partner_left` | `{ partnerId }` | Partner disconnected or skipped |
| `stats` | `{ online, waiting, activeCalls }` | Live user stats |

## Hosting Note
- **Node.js + Socket.io** requires a persistent server (**Render**, **Railway**, or **Hostinger VPS**).
- Hostinger **Shared/Premium PHP Hosting** does not run persistent Node.js WebSocket servers; for production Android video calls across different mobile networks, also configure a **TURN server** (e.g., Metered / Twilio / Coturn) alongside STUN.
