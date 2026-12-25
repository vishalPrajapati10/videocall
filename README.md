# 1-to-1 & Random Video Call Backend (Android + Web)

Real-time **1-to-1 Video/Audio Call** & **Random Matchmaking** signaling server built with **Node.js**, **Express**, **Socket.io**, and **WebRTC**.

## Supported Features
- **One-to-One Video & Audio Call** (`call_user`, `incoming_call`, `outgoing_call`)
- **Accept / Reject / Cancel / End Call** (`accept_call`, `reject_call`, `cancel_call`, `end_call`)
- **Audio <-> Video Switch mid-call** (`switch_call_type` / `call_type_changed`)
- **Random 1-to-1 Matchmaking** (`find_partner`, `skip`, `stop`)
- **WebRTC Signaling Relay** (`offer`, `answer`, `ice_candidate`)

## Run Locally
```bash
npm install
npm start
```
Server runs on `http://localhost:3000`:
- Web Demo: `http://localhost:3000/`
- Live Admin Dashboard: `http://localhost:3000/dashboard`
- Dashboard JSON API: `GET /api/dashboard`
- Health Check: `GET /health`
