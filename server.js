import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { WebSocketServer } from 'ws';

const ROOT = path.dirname(fileURLToPath(import.meta.url));
const PORT = Number(process.env.PORT || 3000);
const INDEX = 'index.html';

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.png': 'image/png',
  '.svg': 'image/svg+xml',
  '.ogg': 'audio/ogg',
  '.mp3': 'audio/mpeg',
  '.wav': 'audio/wav',
  '.woff': 'font/woff',
  '.woff2': 'font/woff2'
};

function safeJoin(urlPath) {
  const clean = decodeURIComponent(urlPath.split('?')[0]);
  const rel = clean === '/' ? INDEX : clean.replace(/^\/+/, '');
  const abs = path.join(ROOT, rel);
  if (!abs.startsWith(ROOT)) return null;
  return abs;
}

const server = http.createServer((req, res) => {
  try {
    const file = safeJoin(req.url || '/');
    if (!file || !fs.existsSync(file) || !fs.statSync(file).isFile()) {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('404 Not Found');
      return;
    }
    const ext = path.extname(file).toLowerCase();
    res.writeHead(200, {
      'Content-Type': MIME[ext] || 'application/octet-stream',
      'Cache-Control': 'no-cache'
    });
    fs.createReadStream(file).pipe(res);
  } catch (err) {
    res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('Server error');
  }
});

const rooms = new Map();

function makeCode() {
  let code = '';
  const alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  for (let i = 0; i < 7; i++) code += alphabet[crypto.randomInt(alphabet.length)];
  return code.slice(0, 3) + '-' + code.slice(3);
}

function publicPlayer(p) {
  return { id: p.id, name: p.name, host: !!p.host, ready: !!p.ready };
}

function roomState(room, localId) {
  return {
    type: 'room',
    code: room.code,
    phase: room.phase,
    localId,
    players: [...room.players.values()].map(publicPlayer)
  };
}

function broadcast(room, msg, exceptId = null) {
  for (const p of room.players.values()) {
    if (p.ws.readyState === 1 && p.id !== exceptId) p.ws.send(JSON.stringify(msg));
  }
}

function getRoom(code) {
  return rooms.get((code || '').toUpperCase());
}

const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
  let playerId = null;
  let roomCode = null;

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }

    if (msg.type === 'join') {
      const name = String(msg.name || '').trim().slice(0, 12);
      if (!name) { ws.send(JSON.stringify({ type: 'error', text: '请先输入昵称' })); return; }
      let code = String(msg.code || '').trim().toUpperCase();
      let room = null;

      if (msg.mode === 'create') {
        code = makeCode();
        room = { code, players: new Map(), phase: 'lobby', snapshot: null };
        rooms.set(code, room);
      } else {
        room = getRoom(code);
        if (!room) { ws.send(JSON.stringify({ type: 'error', text: '房间不存在' })); return; }
        if (room.players.size >= 5) { ws.send(JSON.stringify({ type: 'error', text: '房间已满' })); return; }
      }

      playerId = crypto.randomUUID();
      roomCode = code;
      const isHost = room.players.size === 0;
      const player = { id: playerId, name, host: isHost, ready: false, ws };
      room.players.set(playerId, player);
      ws.send(JSON.stringify(roomState(room, playerId)));
      broadcast(room, roomState(room, null), playerId);
      return;
    }

    const room = getRoom(roomCode);
    if (!room || !playerId) return;
    const player = room.players.get(playerId);
    if (!player) return;

    if (msg.type === 'rename') {
      const nextName = String(msg.name || '').trim().slice(0, 12);
      if (nextName) player.name = nextName;
      broadcast(room, roomState(room, null), playerId);
      ws.send(JSON.stringify(roomState(room, playerId)));
    }

    if (msg.type === 'ready') {
      player.ready = !!msg.ready;
      broadcast(room, roomState(room, null), playerId);
      ws.send(JSON.stringify(roomState(room, playerId)));
    }

    if (msg.type === 'start') {
      if (!player.host) { ws.send(JSON.stringify({ type: 'error', text: '只有房主可以开局' })); return; }
      const guests = [...room.players.values()].filter(p => !p.host);
      const guestsReady = guests.every(p => p.ready);
      if (!guestsReady) { ws.send(JSON.stringify({ type: 'error', text: '尚有玩家未准备' })); return; }
      room.phase = 'game';
      const roster = [...room.players.values()].map(publicPlayer);
      broadcast(room, { type: 'start', players: roster });
    }

    if (msg.type === 'snapshot') {
      room.snapshot = msg.snapshot;
      broadcast(room, { type: 'snapshot', snapshot: msg.snapshot }, playerId);
    }

    if (msg.type === 'event') {
      broadcast(room, { type: 'event', event: msg.event, payload: msg.payload }, playerId);
    }

    if (msg.type === 'sync') {
      broadcast(room, { type: 'sync' }, playerId);
    }

    if (msg.type === 'chat') {
      broadcast(room, { type: 'chat', who: playerId, name: player.name, text: String(msg.text || '').slice(0, 200) }, playerId);
    }
  });

  ws.on('close', () => {
    const room = getRoom(roomCode);
    if (!room) return;
    room.players.delete(playerId);
    if (room.players.size === 0) {
      rooms.delete(room.code);
      return;
    }
    const first = [...room.players.values()][0];
    first.host = true;
    broadcast(room, roomState(room, null));
  });
});

server.listen(PORT, () => {
  console.log(`Abbey multiplayer server: http://localhost:${PORT}`);
});
