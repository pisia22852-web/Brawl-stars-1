// Сервер для игры «Арена»: раздаёт страницу и пересылает сообщения между игроками (WebSocket).
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = 10;
const RATE = 200;               // макс. сообщений в секунду от одного игрока
const TOPICS = new Set(['start', 'shot', 'hit']);
// index.html может лежать рядом с server.js или в папке public
const INDEX = fs.existsSync(path.join(__dirname, 'index.html'))
  ? path.join(__dirname, 'index.html')
  : path.join(__dirname, 'public', 'index.html');

const server = http.createServer((req, res) => {
  if (req.url === '/healthz') { res.writeHead(200); res.end('ok'); return; }
  if (req.url === '/' || req.url.startsWith('/?') || req.url === '/index.html') {
    fs.readFile(INDEX, (err, data) => {
      if (err) { res.writeHead(500); res.end('index.html not found'); return; }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      res.end(data);
    });
    return;
  }
  res.writeHead(404); res.end('not found');
});

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 16 * 1024 });
const rooms = new Map(); // имя комнаты -> Set(ws)
let counter = 1;

const send = (ws, obj) => { if (ws.readyState === 1) ws.send(JSON.stringify(obj)); };
function broadcast(room, obj, except) {
  const set = rooms.get(room); if (!set) return;
  const s = JSON.stringify(obj);
  for (const c of set) if (c !== except && c.readyState === 1) c.send(s);
}
function sendPeers(room) {
  const set = rooms.get(room); if (!set) return;
  const list = [...set].map(c => ({ id: c.id, presence: c.pres }));
  broadcast(room, { t: 'peers', list });
}
function leave(ws) {
  if (!ws.room) return;
  const set = rooms.get(ws.room);
  if (set) { set.delete(ws); if (!set.size) rooms.delete(ws.room); else sendPeers(ws.room); }
  ws.room = null;
}

wss.on('connection', ws => {
  ws.id = 'p' + (counter++).toString(36) + Math.random().toString(36).slice(2, 6);
  ws.room = null; ws.pres = {}; ws.alive = true; ws.cnt = 0;
  send(ws, { t: 'hello', id: ws.id });
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', raw => {
    if (++ws.cnt > RATE) return;
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;
    if (m.t === 'join') {
      if (ws.room || typeof m.room !== 'string' || !/^[a-z0-9][a-z0-9_.-]{0,47}$/.test(m.room)) return;
      let set = rooms.get(m.room);
      if (!set) { set = new Set(); rooms.set(m.room, set); }
      if (set.size >= MAX_PLAYERS) { send(ws, { t: 'full' }); ws.close(); return; }
      set.add(ws); ws.room = m.room; sendPeers(m.room);
    } else if (!ws.room) {
      return;
    } else if (m.t === 'p') {
      const p = m.patch;
      if (!p || typeof p !== 'object' || Array.isArray(p)) return;
      const s = JSON.stringify(p);
      if (s.length > 1024 || Object.keys(p).length > 24) return;
      Object.assign(ws.pres, p);
      broadcast(ws.room, { t: 'p', id: ws.id, patch: p }, ws);
    } else if (m.t === 'e') {
      if (!TOPICS.has(m.topic)) return;
      if (JSON.stringify(m.data ?? null).length > 2048) return;
      broadcast(ws.room, { t: 'e', id: ws.id, topic: m.topic, data: m.data }, ws);
    }
  });
  ws.on('close', () => leave(ws));
  ws.on('error', () => leave(ws));
});

setInterval(() => { for (const c of wss.clients) c.cnt = 0; }, 1000);
setInterval(() => {
  for (const c of wss.clients) {
    if (!c.alive) { c.terminate(); continue; }
    c.alive = false; c.ping();
  }
}, 30000);

server.listen(PORT, () => console.log('Арена запущена на порту ' + PORT));
