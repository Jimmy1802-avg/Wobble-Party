// Wobble Party — online server (no dependencies: plain Node 18+)
// Serves the game files and runs the online rooms over WebSocket:
//   • Quick Match: up to 8 people, starts 10 s after the room opens (or as soon as 8 join);
//     the host's browser fills empty spots with bots.
//   • Play with Friends: private rooms joined with a 5-letter share code.
// The game itself runs in the host player's browser; this server only matches people and relays messages.
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 8080;
const PUBLIC = path.join(__dirname, 'public');
const QUICK_WAIT_MS = 10000;
const MAX_PLAYERS = 8;
const MAX_MSG = 512 * 1024;

// ------------------------------------------------------------------ static files
const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.mp3': 'audio/mpeg', '.png': 'image/png', '.jpg': 'image/jpeg', '.json': 'application/json', '.ico': 'image/x-icon', '.glb': 'model/gltf-binary' };
const server = http.createServer((req, res) => {
  const url = decodeURIComponent((req.url || '/').split('?')[0]);
  if (url === '/health') { res.writeHead(200, { 'Content-Type': 'text/plain' }); return res.end('ok ' + clients.size + ' online, ' + rooms.size + ' rooms'); }
  const rel = url === '/' ? 'index.html' : url.replace(/^\/+/, '');
  const file = path.normalize(path.join(PUBLIC, rel));
  if (!file.startsWith(PUBLIC)) { res.writeHead(403); return res.end(); }
  fs.stat(file, (err, st) => {
    if (err || !st.isFile()) { res.writeHead(404, { 'Content-Type': 'text/plain' }); return res.end('Not found'); }
    const ext = path.extname(file).toLowerCase();
    res.writeHead(200, { 'Content-Type': TYPES[ext] || 'application/octet-stream', 'Content-Length': st.size, 'Cache-Control': ext === '.html' ? 'no-cache' : 'public, max-age=86400' });
    fs.createReadStream(file).pipe(res);
  });
});

// ------------------------------------------------------------------ tiny WebSocket (RFC 6455) implementation
function wsAccept(req, socket) {
  const key = req.headers['sec-websocket-key'];
  if (!key || (req.headers.upgrade || '').toLowerCase() !== 'websocket') { socket.destroy(); return null; }
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  socket.setNoDelay(true);
  const ws = { socket, open: true, buf: Buffer.alloc(0), frags: [], onmessage: null, onclose: null, alive: true };
  ws.send = text => {
    if (!ws.open) return;
    const data = Buffer.from(text);
    let head;
    if (data.length < 126) head = Buffer.from([0x81, data.length]);
    else if (data.length < 65536) { head = Buffer.alloc(4); head[0] = 0x81; head[1] = 126; head.writeUInt16BE(data.length, 2); }
    else { head = Buffer.alloc(10); head[0] = 0x81; head[1] = 127; head.writeBigUInt64BE(BigInt(data.length), 2); }
    socket.write(Buffer.concat([head, data]));
  };
  const control = (op, payload = Buffer.alloc(0)) => { if (ws.open) socket.write(Buffer.concat([Buffer.from([0x80 | op, payload.length]), payload])); };
  ws.ping = () => control(0x9);
  ws.close = () => { if (!ws.open) return; control(0x8); ws.open = false; socket.end(); finish(); };
  let done = false;
  const finish = () => { if (done) return; done = true; ws.open = false; if (ws.onclose) ws.onclose(); };
  socket.on('data', chunk => {
    ws.buf = Buffer.concat([ws.buf, chunk]);
    while (ws.buf.length >= 2) {
      const b0 = ws.buf[0], b1 = ws.buf[1], fin = b0 & 0x80, op = b0 & 0x0f, masked = b1 & 0x80;
      let len = b1 & 0x7f, off = 2;
      if (len === 126) { if (ws.buf.length < 4) return; len = ws.buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (ws.buf.length < 10) return; len = Number(ws.buf.readBigUInt64BE(2)); off = 10; }
      if (len > MAX_MSG) { socket.destroy(); return finish(); }
      const need = off + (masked ? 4 : 0) + len;
      if (ws.buf.length < need) return;
      let payload = ws.buf.subarray(off + (masked ? 4 : 0), need);
      if (masked) { const mk = ws.buf.subarray(off, off + 4); payload = Buffer.from(payload); for (let i = 0; i < payload.length; i++) payload[i] ^= mk[i & 3]; }
      ws.buf = ws.buf.subarray(need); ws.alive = true;
      if (op === 0x8) { control(0x8); ws.open = false; socket.end(); return finish(); }
      if (op === 0x9) { control(0xA, payload); continue; }
      if (op === 0xA) { ws.alive = true; continue; }
      if (op === 0x1 || op === 0x2 || op === 0x0) {
        ws.frags.push(payload);
        if (fin) { const msg = Buffer.concat(ws.frags).toString('utf8'); ws.frags = []; if (ws.onmessage) ws.onmessage(msg); }
      }
    }
  });
  socket.on('close', finish); socket.on('error', finish); socket.on('end', finish);
  return ws;
}

// ------------------------------------------------------------------ players & rooms
const clients = new Map(); // id -> client
const rooms = new Map();   // code -> room
let nextId = 1;
const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
function newCode() { let c; do { c = ''; for (let i = 0; i < 5; i++) c += CODE_CHARS[crypto.randomInt(CODE_CHARS.length)]; } while (rooms.has(c)); return c; }
const send = (c, m) => { try { c.ws.send(JSON.stringify(m)); } catch (e) { /* closed */ } };
const clean = (s, n) => String(s || '').replace(/[<>&"'`\\]/g, '').trim().slice(0, n);

function roomInfo(r) {
  return { t: 'room', code: r.code, kind: r.kind, host: r.host, state: r.state, goAt: r.goAt || 0, players: r.order.map(id => { const c = clients.get(id); return { id, name: c.name, ci: c.ci, look: c.look }; }) };
}
function broadcastRoom(r) { const info = roomInfo(r); for (const id of r.order) send(clients.get(id), info); }
function makeRoom(kind, hostId) {
  const r = { code: newCode(), kind, host: hostId, state: 'waiting', order: [], created: Date.now(), timer: null, goAt: 0 };
  rooms.set(r.code, r);
  if (kind === 'quick') { r.goAt = Date.now() + QUICK_WAIT_MS; r.timer = setTimeout(() => quickGo(r), QUICK_WAIT_MS); }
  return r;
}
function quickGo(r) {
  if (r.state !== 'waiting' || !rooms.has(r.code)) return;
  clearTimeout(r.timer); r.state = 'playing';
  broadcastRoom(r);
  for (const id of r.order) send(clients.get(id), { t: 'go', host: r.host });
}
function joinRoom(c, r) {
  leaveRoom(c);
  r.order.push(c.id); c.room = r.code;
  if (!clients.has(r.host) || !r.order.includes(r.host)) r.host = c.id;
  broadcastRoom(r);
  if (r.kind === 'quick' && r.order.length >= MAX_PLAYERS) quickGo(r);
}
function leaveRoom(c) {
  const r = c.room && rooms.get(c.room); c.room = null;
  if (!r) return;
  r.order = r.order.filter(id => id !== c.id);
  if (!r.order.length) { clearTimeout(r.timer); rooms.delete(r.code); return; }
  let hostChanged = false;
  if (r.host === c.id) { r.host = r.order[0]; hostChanged = true; }
  for (const id of r.order) send(clients.get(id), { t: 'left', id: c.id, host: r.host, hostChanged });
  broadcastRoom(r);
}

function onMessage(c, raw) {
  let m; try { m = JSON.parse(raw); } catch (e) { return; }
  if (!m || typeof m.t !== 'string') return;
  const r = c.room && rooms.get(c.room);
  switch (m.t) {
    case 'hello': case 'prof':
      c.name = clean(m.name, 16) || 'Player'; c.ci = Math.max(0, Math.min(7, m.ci | 0));
      c.look = { paint: clean(m.look && m.look.paint, 20), hat: clean(m.look && m.look.hat, 20), cos: clean(m.look && m.look.cos, 24) };
      if (m.t === 'hello') send(c, { t: 'welcome', id: c.id });
      else if (r) broadcastRoom(r);
      break;
    case 'quick': {
      let q = null;
      for (const x of rooms.values()) if (x.kind === 'quick' && x.state === 'waiting' && x.order.length < MAX_PLAYERS && x.code !== c.room) { q = x; break; }
      joinRoom(c, q || makeRoom('quick', c.id));
      break;
    }
    case 'create': joinRoom(c, makeRoom('private', c.id)); break;
    case 'join': {
      const x = rooms.get(clean(m.code, 5).toUpperCase());
      if (!x || x.kind !== 'private') return send(c, { t: 'err', msg: 'No room with that code' });
      if (x.order.length >= MAX_PLAYERS) return send(c, { t: 'err', msg: 'That room is full (8/8)' });
      joinRoom(c, x);
      break;
    }
    case 'leave': leaveRoom(c); send(c, { t: 'room', code: null }); break;
    case 'state': // host marks a private room as playing / back in the room
      if (r && r.host === c.id && (m.s === 'waiting' || m.s === 'playing')) { r.state = m.s; broadcastRoom(r); }
      break;
    case 'host': // host hands the room to another player (e.g. the host got eliminated)
      if (r && r.host === c.id && r.order.includes(m.id)) { r.host = m.id; broadcastRoom(r); }
      break;
    case 'r': { // relay game messages: to 'all' (everyone else), 'host', or a player id
      if (!r) return;
      const out = JSON.stringify({ t: 'r', from: c.id, d: m.d });
      const to = m.to === 'host' ? [r.host] : m.to === 'all' ? r.order : [m.to];
      for (const id of to) if (id !== c.id && r.order.includes(id)) { const x = clients.get(id); if (x) try { x.ws.send(out); } catch (e) { /* closed */ } }
      break;
    }
  }
}

server.on('upgrade', (req, socket) => {
  const ws = wsAccept(req, socket); if (!ws) return;
  const c = { id: nextId++, ws, name: 'Player', ci: 0, look: {}, room: null };
  clients.set(c.id, c);
  ws.onmessage = msg => onMessage(c, msg);
  ws.onclose = () => { leaveRoom(c); clients.delete(c.id); };
});
// drop connections that stopped answering
setInterval(() => { for (const c of clients.values()) { if (!c.ws.alive) { c.ws.close(); continue; } c.ws.alive = false; c.ws.ping(); } }, 25000);

server.listen(PORT, () => console.log('Wobble Party server on port ' + PORT));
