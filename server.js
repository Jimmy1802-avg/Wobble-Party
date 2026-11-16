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
const https = require('https');
const zlib = require('zlib');

const PORT = process.env.PORT || 8080;
const PUBLIC = path.join(__dirname, 'public');
const QUICK_WAIT_MS = 10000;
const MAX_PLAYERS = 8;
const MAX_MSG = 512 * 1024;

// ------------------------------------------------------------------ static files
const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.mp3': 'audio/mpeg', '.png': 'image/png', '.jpg': 'image/jpeg', '.json': 'application/json', '.ico': 'image/x-icon', '.glb': 'model/gltf-binary' };
const server = http.createServer((req, res) => {
  const url = decodeURIComponent((req.url || '/').split('?')[0]);
  if (url === '/crazygames-build.zip') return sendBuildZip(res);
  if (url === '/health') { res.writeHead(200, { 'Content-Type': 'text/plain' }); return res.end('ok ' + clients.size + ' online, ' + rooms.size + ' rooms'); }
  let rel = url === '/' ? 'index.html' : url.replace(/^\/+/, '').replace(/\/+$/, '');
  if (/^(about|privacy|terms)$/.test(rel)) rel += '.html'; // nice links: /about, /privacy, /terms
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

// Quick Match fillers: when there aren't enough people online, players with human-style names
// "join" the lobby one by one while it counts down, and play as bots in the match.
const FILL_NAMES = ['Aarav', 'zoe_plays', 'Mihir23', 'LunaLuv', 'Kenji_K', 'xX_Dino_Xx', 'ProGamer_99', 'Ishaan', 'mia.bean', 'TacoTom', 'Riya_07', 'Leo', 'NoobSlayer', 'Sara_K', 'potatoKing', 'Arjun', 'chloe.x', 'Vikram_V', 'BeanBoss', 'Ananya', 'Max_2011', 'sunny_side', 'Kabir', 'emma', 'WobbleWiz', 'Yuki', 'Rohan_R', 'lilpickle', 'DJ_Jelly', 'Noah', 'Meera', 'ZoomZoom', 'Diego', 'tiny_tim', 'Priya', 'GG_Ez', 'Omar', 'bubbles22', 'Kai', 'Nisha_N', 'FlopMaster', 'Ava', 'Rahul', 'cookie_cat', 'Liam', 'Tara', 'JumpyJoe', 'Sofia', 'Dev', 'pancake', 'Guest4821', 'Guest377', 'Guest9054', 'Guest1206'];
let fillId = 0;
function scheduleFillers(r) {
  // spread 7 arrivals over the wait; the last one lands just before the match starts
  const n = MAX_PLAYERS - 1, span = QUICK_WAIT_MS - 900;
  const times = Array.from({ length: n }, () => 600 + Math.random() * (span - 600)).sort((a, b) => a - b);
  times[n - 1] = span;
  r.fillTimers = times.map(t => setTimeout(() => addFiller(r), t));
}
function addFiller(r) {
  if (r.state !== 'waiting' || !rooms.has(r.code) || r.order.length + r.fillers.length >= MAX_PLAYERS) return;
  const used = new Set(r.fillers.map(f => f.name));
  let name; do { name = FILL_NAMES[crypto.randomInt(FILL_NAMES.length)]; } while (used.has(name));
  const f = { id: 'f' + (++fillId), name, ci: crypto.randomInt(8), look: null, bot: true };
  r.fillers.push(f); r.seq.push(f.id);
  startSoonIfFull(r);
  broadcastRoom(r);
}
// once the lobby shows 8/8, start a moment later instead of making everyone wait out the timer
function startSoonIfFull(r) {
  if (r.kind !== 'quick' || r.state !== 'waiting' || r.order.length + r.fillers.length < MAX_PLAYERS) return;
  const at = Date.now() + 1500;
  if (r.goAt <= at) return;
  clearTimeout(r.timer); r.goAt = at; r.timer = setTimeout(() => quickGo(r), 1500);
}
function roomInfo(r) {
  const real = id => { const c = clients.get(id); return { id, name: c.name, ci: c.ci, look: c.look }; };
  // everyone is listed in the order they arrived, so real players and fillers look the same
  const players = r.kind === 'quick' ? r.seq.map(id => (typeof id === 'string' ? r.fillers.find(f => f.id === id) : r.order.includes(id) && real(id))).filter(Boolean) : r.order.map(real);
  return { t: 'room', code: r.code, kind: r.kind, host: r.host, state: r.state, goAt: r.goAt || 0, players };
}
function broadcastRoom(r) { const info = roomInfo(r); for (const id of r.order) send(clients.get(id), info); }
function makeRoom(kind, hostId) {
  const r = { code: newCode(), kind, host: hostId, state: 'waiting', order: [], seq: [], fillers: [], fillTimers: [], created: Date.now(), timer: null, goAt: 0 };
  rooms.set(r.code, r);
  if (kind === 'quick') { r.goAt = Date.now() + QUICK_WAIT_MS; r.timer = setTimeout(() => quickGo(r), QUICK_WAIT_MS); scheduleFillers(r); }
  return r;
}
function stopRoomTimers(r) { clearTimeout(r.timer); for (const t of r.fillTimers || []) clearTimeout(t); }
function quickGo(r) {
  if (r.state !== 'waiting' || !rooms.has(r.code)) return;
  stopRoomTimers(r); r.state = 'playing';
  broadcastRoom(r);
  for (const id of r.order) send(clients.get(id), { t: 'go', host: r.host });
}
function joinRoom(c, r) {
  leaveRoom(c);
  if (r.kind === 'quick' && r.order.length + r.fillers.length >= MAX_PLAYERS && r.fillers.length) { const f = r.fillers.pop(); r.seq = r.seq.filter(id => id !== f.id); } // make room for a real person
  r.order.push(c.id); r.seq.push(c.id); c.room = r.code;
  if (!clients.has(r.host) || !r.order.includes(r.host)) r.host = c.id;
  startSoonIfFull(r);
  broadcastRoom(r);
  if (r.kind === 'quick' && r.order.length >= MAX_PLAYERS) quickGo(r);
}
function leaveRoom(c) {
  const r = c.room && rooms.get(c.room); c.room = null;
  if (!r) return;
  r.order = r.order.filter(id => id !== c.id); r.seq = r.seq.filter(id => id !== c.id);
  if (!r.order.length) { stopRoomTimers(r); rooms.delete(r.code); return; }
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

// ------------------------------------------------------------------ ship the 3D engine with the game (vendor/three)
// Downloads three.js r160 once at start-up so the game doesn't depend on an outside CDN.
const THREE_CDN = 'https://cdn.jsdelivr.net/npm/three@0.160.0/';
const THREE_ROOTS = ['build/three.module.js', 'examples/jsm/postprocessing/EffectComposer.js', 'examples/jsm/postprocessing/RenderPass.js', 'examples/jsm/postprocessing/UnrealBloomPass.js',
  'examples/jsm/postprocessing/OutputPass.js', 'examples/jsm/postprocessing/ShaderPass.js', 'examples/jsm/environments/RoomEnvironment.js', 'examples/jsm/loaders/GLTFLoader.js'];
function fetchText(url, tries = 3) {
  return new Promise((resolve, reject) => {
    https.get(url, res => {
      if (res.statusCode >= 300 && res.statusCode < 400 && res.headers.location) { res.resume(); return resolve(fetchText(new URL(res.headers.location, url).href, tries)); }
      if (res.statusCode !== 200) { res.resume(); return reject(new Error(url + ' → ' + res.statusCode)); }
      const chunks = []; res.on('data', c => chunks.push(c)); res.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    }).on('error', e => (tries > 1 ? setTimeout(() => fetchText(url, tries - 1).then(resolve, reject), 1000) : reject(e)));
  });
}
async function ensureVendor() {
  const final = path.join(PUBLIC, 'vendor', 'three'), dir = path.join(PUBLIC, 'vendor', '.three-download');
  if (fs.existsSync(path.join(final, 'COMPLETE'))) return console.log('3D engine already in public/vendor/three');
  fs.rmSync(dir, { recursive: true, force: true });
  const queue = THREE_ROOTS.slice(), seen = new Set();
  while (queue.length) {
    const rel = queue.shift(); if (seen.has(rel)) continue; seen.add(rel);
    const file = path.join(dir, rel);
    let text;
    if (fs.existsSync(file)) text = fs.readFileSync(file, 'utf8');
    else { text = await fetchText(THREE_CDN + rel); fs.mkdirSync(path.dirname(file), { recursive: true }); fs.writeFileSync(file, text); }
    for (const m of text.matchAll(/(?:from|import)\s*['"](\.{1,2}\/[^'"]+)['"]/g)) queue.push(path.posix.normalize(path.posix.join(path.posix.dirname(rel), m[1])));
  }
  fs.writeFileSync(path.join(dir, 'COMPLETE'), 'three.js r160 · ' + seen.size + ' files\n');
  fs.rmSync(final, { recursive: true, force: true }); fs.renameSync(dir, final); // only switch over once every file is here
  console.log('3D engine ready: ' + seen.size + ' files in public/vendor/three');
}
ensureVendor().catch(e => console.log('Could not download the 3D engine (the game will use the CDN instead):', e.message));

// ------------------------------------------------------------------ /crazygames-build.zip: everything in public/ as one zip to upload to CrazyGames
const CRC = (() => { const t = new Uint32Array(256); for (let n = 0; n < 256; n++) { let c = n; for (let k = 0; k < 8; k++) c = c & 1 ? 0xEDB88320 ^ (c >>> 1) : c >>> 1; t[n] = c >>> 0; } return t; })();
const crc32 = buf => { let c = 0xFFFFFFFF; for (let i = 0; i < buf.length; i++) c = CRC[(c ^ buf[i]) & 0xFF] ^ (c >>> 8); return (c ^ 0xFFFFFFFF) >>> 0; };
function listFiles(dir, base = '') { let out = []; for (const e of fs.readdirSync(dir, { withFileTypes: true })) { if (e.name.startsWith('.')) continue; const rel = base ? base + '/' + e.name : e.name; if (e.isDirectory()) out = out.concat(listFiles(path.join(dir, e.name), rel)); else out.push(rel); } return out; }
const DOS_DATE = ((new Date().getFullYear() - 1980) << 9) | ((new Date().getMonth() + 1) << 5) | new Date().getDate();
function sendBuildZip(res) {
  const parts = [], central = []; let offset = 0;
  for (const rel of listFiles(PUBLIC)) {
    const data = fs.readFileSync(path.join(PUBLIC, rel)), name = Buffer.from(rel), crc = crc32(data);
    const packed = /\.(mp3|png|jpg|glb)$/i.test(rel) ? null : zlib.deflateRawSync(data, { level: 9 });
    const body = packed && packed.length < data.length ? packed : data, method = body === data ? 0 : 8;
    const h = Buffer.alloc(30); h.writeUInt32LE(0x04034b50, 0); h.writeUInt16LE(20, 4); h.writeUInt16LE(0, 6); h.writeUInt16LE(method, 8); h.writeUInt16LE(0, 10); h.writeUInt16LE(DOS_DATE, 12);
    h.writeUInt32LE(crc, 14); h.writeUInt32LE(body.length, 18); h.writeUInt32LE(data.length, 22); h.writeUInt16LE(name.length, 26); h.writeUInt16LE(0, 28);
    parts.push(h, name, body);
    const c = Buffer.alloc(46); c.writeUInt32LE(0x02014b50, 0); c.writeUInt16LE(20, 4); c.writeUInt16LE(20, 6); c.writeUInt16LE(0, 8); c.writeUInt16LE(method, 10); c.writeUInt16LE(0, 12); c.writeUInt16LE(DOS_DATE, 14);
    c.writeUInt32LE(crc, 16); c.writeUInt32LE(body.length, 20); c.writeUInt32LE(data.length, 24); c.writeUInt16LE(name.length, 28); c.writeUInt32LE(offset, 42);
    central.push(c, name);
    offset += 30 + name.length + body.length;
  }
  const cd = Buffer.concat(central), end = Buffer.alloc(22);
  end.writeUInt32LE(0x06054b50, 0); end.writeUInt16LE(central.length / 2, 8); end.writeUInt16LE(central.length / 2, 10); end.writeUInt32LE(cd.length, 12); end.writeUInt32LE(offset, 16);
  const zip = Buffer.concat([...parts, cd, end]);
  res.writeHead(200, { 'Content-Type': 'application/zip', 'Content-Disposition': 'attachment; filename="wobble-party-crazygames.zip"', 'Content-Length': zip.length });
  res.end(zip);
}

server.listen(PORT, () => console.log('Wobble Party server on port ' + PORT));
