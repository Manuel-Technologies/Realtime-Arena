/**
 * Minimal, production-friendly Node server for a tiny realtime multiplayer arena.
 * - Serves index.html from the same folder.
 * - WebSocket server with heartbeats (ping/pong) and authoritative movement.
 * - Server tick integrates inputs at a fixed rate and broadcasts positions.
 *
 * Run:
 *   npm init -y
 *   npm i express ws
 *   node server.js
 *
 * Open:
 *   http://localhost:3000
 */

const path = require("path");
const fs = require("fs");
const http = require("http");
const express = require("express");
const WebSocket = require("ws");
const crypto = require("crypto");

const app = express();

// Serve THIS folder (so index.html is available without a /public folder)
app.use(express.static(__dirname, {
  etag: true,
  lastModified: true,
  cacheControl: true,
  maxAge: "1h"
}));

// Fallback to index.html for any unknown route (optional, handy if you add routes later)
app.get("*", (req, res) => {
  res.sendFile(path.join(__dirname, "index.html"));
});

const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

// --- Game constants ---
const TICK_HZ = 30;                // server tick rate
const TICK_MS = 1000 / TICK_HZ;
const WORLD = { w: 2400, h: 1400 };// world bounds in pixels
const MAX_NAME_LEN = 24;
const SPEED = 220;                 // px/sec (server authoritative)
const COLORS = ["#22c55e","#3b82f6","#ef4444","#eab308","#8b5cf6","#06b6d4","#f97316","#14b8a6"];

// --- State ---
/** id -> player */
const players = new Map();
/**
 * player = {
 *   id, name, color,
 *   x, y, vx, vy,                        // position/velocity
 *   input: {up,down,left,right},         // last input snapshot
 *   lastSeen: ms                         // for timeouts
 * }
 */

// --- Utils ---
const uid = () => crypto.randomBytes(8).toString("hex");
const clamp = (v, lo, hi) => Math.max(lo, Math.min(hi, v));
const sanitizeName = (s) => (String(s || "").trim() || "Player").slice(0, MAX_NAME_LEN);

function broadcast(obj) {
  const msg = JSON.stringify(obj);
  for (const ws of wss.clients) {
    if (ws.readyState === WebSocket.OPEN) ws.send(msg);
  }
}

function snapshotForClients() {
  return [...players.values()].map(p => ({
    id: p.id, name: p.name, color: p.color, x: p.x, y: p.y
  }));
}

// --- Heartbeat (detect dead connections) ---
function setupHeartbeat(ws) {
  ws.isAlive = true;
  ws.on("pong", () => { ws.isAlive = true; });
}
const heartbeatInterval = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { try { ws.terminate(); } catch {} continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch {}
  }
}, 15000);

// --- WebSocket connections ---
wss.on("connection", (ws) => {
  setupHeartbeat(ws);

  const id = uid();
  const color = COLORS[Math.floor(Math.random()*COLORS.length)];
  const spawn = { x: Math.random()* (WORLD.w-200) + 100, y: Math.random()*(WORLD.h-200) + 100 };

  // temp player (won't be visible to others until "hello" arrives)
  const player = {
    id, name: `Player-${id.slice(0,4)}`, color,
    x: spawn.x, y: spawn.y, vx: 0, vy: 0,
    input: {up:false,down:false,left:false,right:false},
    lastSeen: Date.now()
  };
  players.set(id, player);
  ws.playerId = id;

  // Send welcome + current snapshot
  ws.send(JSON.stringify({
    type: "welcome",
    id,
    world: WORLD,
    tickHz: TICK_HZ,
    players: snapshotForClients()
  }));

  // When client introduces themselves or sends input
  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    // Client hello (set name)
    if (msg.type === "hello") {
      const p = players.get(id); if (!p) return;
      p.name = sanitizeName(msg.name);
      p.lastSeen = Date.now();
      // tell everyone a new player is here
      broadcast({ type: "joined", player: { id: p.id, name: p.name, color: p.color, x: p.x, y: p.y } });
      return;
    }

    // Client input (booleans)
    if (msg.type === "input") {
      const p = players.get(id); if (!p) return;
      p.input = {
        up: !!msg.up, down: !!msg.down, left: !!msg.left, right: !!msg.right
      };
      p.lastSeen = Date.now();
      return;
    }

    // Client ping for latency display
    if (msg.type === "ping") {
      ws.send(JSON.stringify({ type: "pong", t: msg.t }));
      return;
    }
  });

  ws.on("close", () => {
    const p = players.get(id);
    players.delete(id);
    if (p) broadcast({ type: "left", id });
  });
});

server.on("close", () => clearInterval(heartbeatInterval));

// --- Server tick: integrate inputs, broadcast positions ---
setInterval(() => {
  const now = Date.now();
  const dt = TICK_MS / 1000;

  for (const p of players.values()) {
    // timeout stale players (no input/heartbeat for 60s)
    if (now - p.lastSeen > 60000) { players.delete(p.id); broadcast({ type:"left", id:p.id }); continue; }

    // derive velocity from inputs (normalized for diagonals)
    let ax = 0, ay = 0;
    if (p.input.up) ay -= 1;
    if (p.input.down) ay += 1;
    if (p.input.left) ax -= 1;
    if (p.input.right) ax += 1;
    if (ax !== 0 || ay !== 0) {
      const m = Math.hypot(ax, ay);
      ax /= m; ay /= m;
      p.vx = ax * SPEED;
      p.vy = ay * SPEED;
    } else {
      p.vx = 0; p.vy = 0;
    }

    // integrate + clamp to world
    p.x = clamp(p.x + p.vx * dt, 0, WORLD.w);
    p.y = clamp(p.y + p.vy * dt, 0, WORLD.h);
  }

  // broadcast positions (compact)
  const pack = [...players.values()].map(p => ({ id: p.id, x: p.x, y: p.y }));
  if (pack.length) broadcast({ type: "state", players: pack });
}, TICK_MS);

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`✅ Server running on http://localhost:${PORT}`);
});
