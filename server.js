'use strict';
const http = require('http');
const https = require('https');
const { WebSocketServer } = require('ws');
const crypto = require('crypto');

const PORT = Number(process.env.PORT || 8080);
const MAX_CONNECTIONS = 250;
const rooms = new Map();
const clients = new Set();

const server = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'content-type': 'application/json' });
    return res.end(JSON.stringify({
      ok: true,
      connected: clients.size,
      maxConnections: MAX_CONNECTIONS,
      rooms: rooms.size,
      uptime: Math.floor(process.uptime())
    }));
  }
  res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
  res.end('Nimatron WebSocket server is running.');
});

const wss = new WebSocketServer({ noServer: true, maxPayload: 2048, perMessageDeflate: false });

server.on('upgrade', (req, socket, head) => {
  if (clients.size >= MAX_CONNECTIONS) {
    socket.write('HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\n\r\n');
    return socket.destroy();
  }
  wss.handleUpgrade(req, socket, head, ws => {
    wss.emit('connection', ws, req);
  });
});

function send(ws, type, data = {}) {
  if (ws.readyState === ws.OPEN) ws.send(JSON.stringify({ type, ...data }));
}

function roomState(room) {
  return {
    code: room.code,
    players: room.players.map(p => p ? p.name : null),
    rows: room.rows,
    turn: room.turn,
    started: room.players.every(Boolean),
    over: room.over,
    winner: room.winner,
    lastMove: room.lastMove
  };
}

function broadcast(room) {
  const state = roomState(room);
  room.players.forEach(p => {
    if (p) send(p.ws, 'state', { state, you: p.slot });
  });
}

function makeCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let code;
  do {
    code = Array.from({ length: 5 }, () => chars[crypto.randomInt(chars.length)]).join('');
  } while (rooms.has(code));
  return code;
}

function leave(ws) {
  const code = ws.roomCode;
  if (!code) return;
  const room = rooms.get(code);
  ws.roomCode = null;
  if (!room) return;
  const player = room.players.find(p => p && p.ws === ws);
  if (player) room.players[player.slot] = null;
  if (!room.players.some(Boolean)) {
    rooms.delete(code);
  } else {
    room.over = true;
    room.winner = null;
    room.players.forEach(p => p && send(p.ws, 'opponent_left', { message: 'حریف از اتاق خارج شد.' }));
    broadcast(room);
  }
}

function validName(name) {
  return typeof name === 'string' && name.trim().length > 0 && [...name.trim()].length <= 20;
}

function handle(ws, msg) {
  if (!msg || typeof msg !== 'object' || typeof msg.type !== 'string') {
    return send(ws, 'error', { message: 'درخواست نامعتبر است.' });
  }

  if (msg.type === 'create') {
    if (ws.roomCode) leave(ws);
    if (!validName(msg.name)) return send(ws, 'error', { message: 'نام باید بین ۱ تا ۲۰ نویسه باشد.' });
    const code = makeCode();
    const room = {
      code,
      players: [{ ws, name: msg.name.trim(), slot: 0 }, null],
      rows: [4, 4, 4, 4, 4, 4, 4],
      turn: 0,
      over: false,
      winner: null,
      lastMove: null
    };
    rooms.set(code, room);
    ws.roomCode = code;
    send(ws, 'created', { code, you: 0 });
    broadcast(room);
    return;
  }

  if (msg.type === 'join') {
    if (ws.roomCode) leave(ws);
    const code = String(msg.code || '').trim().toUpperCase();
    const room = rooms.get(code);
    if (!room) return send(ws, 'error', { message: 'اتاق پیدا نشد.' });
    if (room.players.every(Boolean)) return send(ws, 'error', { message: 'این اتاق پر است.' });
    if (!validName(msg.name)) return send(ws, 'error', { message: 'نام باید بین ۱ تا ۲۰ نویسه باشد.' });
    const slot = room.players[0] ? 1 : 0;
    room.players[slot] = { ws, name: msg.name.trim(), slot };
    room.over = false;
    room.winner = null;
    room.rows = [4, 4, 4, 4, 4, 4, 4];
    room.turn = 0;
    room.lastMove = null;
    ws.roomCode = code;
    send(ws, 'joined', { code, you: slot });
    broadcast(room);
    return;
  }

  if (msg.type === 'move') {
    const room = rooms.get(ws.roomCode);
    if (!room || !room.players.every(Boolean) || room.over) {
      return send(ws, 'error', { message: 'بازی فعال نیست.' });
    }
    const player = room.players.find(p => p && p.ws === ws);
    if (!player || player.slot !== room.turn) {
      return send(ws, 'error', { message: 'الان نوبت شما نیست.' });
    }
    const row = Number(msg.row);
    const amount = Number(msg.amount);
    if (!Number.isInteger(row) || row < 0 || row >= room.rows.length ||
        !Number.isInteger(amount) || amount < 1 || amount > 4 || amount > room.rows[row]) {
      return send(ws, 'error', { message: 'حرکت انتخاب‌شده معتبر نیست.' });
    }
    room.rows[row] -= amount;
    room.lastMove = { player: player.name, row: row + 1, amount };
    if (room.rows.every(n => n === 0)) {
      room.over = true;
      room.winner = player.name;
    } else {
      room.turn = 1 - room.turn;
    }
    broadcast(room);
    return;
  }

  if (msg.type === 'restart') {
    const room = rooms.get(ws.roomCode);
    if (!room || !room.players.every(Boolean)) return;
    room.rows = [4, 4, 4, 4, 4, 4, 4];
    room.turn = 0;
    room.over = false;
    room.winner = null;
    room.lastMove = null;
    broadcast(room);
    return;
  }

  if (msg.type === 'leave') {
    leave(ws);
    send(ws, 'left');
    return;
  }

  send(ws, 'error', { message: 'نوع درخواست پشتیبانی نمی‌شود.' });
}

wss.on('connection', ws => {
  clients.add(ws);
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', raw => {
    try { handle(ws, JSON.parse(raw.toString())); }
    catch { send(ws, 'error', { message: 'پیام قابل پردازش نیست.' }); }
  });
  ws.on('close', () => { leave(ws); clients.delete(ws); });
  ws.on('error', () => { leave(ws); clients.delete(ws); });
  send(ws, 'hello', { maxConnections: MAX_CONNECTIONS });
});

const heartbeat = setInterval(() => {
  for (const ws of clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

wss.on('close', () => clearInterval(heartbeat));

/* ===== خودپینگ داخلی: جلوگیری از خواب Render ===== */
const SELF_URL = process.env.RENDER_EXTERNAL_URL || 'https://nimatron-relay.onrender.com';
function selfPing() {
  try {
    const url = new URL('/health', SELF_URL);
    const lib = url.protocol === 'https:' ? https : http;
    const req = lib.get(url, (res) => {
      res.on('data', () => {});
      res.on('end', () => {});
    });
    req.on('error', () => {});
    req.setTimeout(10000, () => { try { req.destroy(); } catch {} });
  } catch (e) {}
}
setInterval(selfPing, 10 * 60 * 1000); // هر ۱۰ دقیقه

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Nimatron server listening on ${PORT}; cap=${MAX_CONNECTIONS}`);
});
