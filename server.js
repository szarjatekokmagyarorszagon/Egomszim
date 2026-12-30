// Esztergomi autózás – játékszerver. Indítás: node server.js  (nincs külső csomag)
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');

const PORT = process.env.PORT || 8080;
const MAX = 8, MIN = 2, COUNTDOWN = 3, SEATS = 10, CARS = 4, COLORS = 6;
const EMPTY_TTL = 12 * 3600 * 1000; // ennyi ideig őrzünk meg egy teljesen elhagyott szobát
const rooms = new Map();
let nextId = 1;

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url !== '/' && url !== '/index.html') { res.writeHead(404); return res.end('404'); }
  fs.readFile(path.join(__dirname, 'index.html'), (err, data) => {
    if (err) { res.writeHead(500); return res.end('Hiányzik az index.html'); }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
    res.end(data);
  });
});

/* ---------- minimál WebSocket ---------- */
function frame(op, data) {
  const n = data.length;
  let head;
  if (n < 126) head = Buffer.from([0x80 | op, n]);
  else if (n < 65536) { head = Buffer.from([0x80 | op, 126, 0, 0]); head.writeUInt16BE(n, 2); }
  else { head = Buffer.alloc(10); head[0] = 0x80 | op; head[1] = 127; head.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([head, data]);
}
const send = (p, msg) => {
  if (p.sock && p.sock.writable && p.sock.writableLength < 1e6) p.sock.write(frame(1, Buffer.from(JSON.stringify(msg))));
};

server.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if (req.url !== '/ws' || !key) return sock.destroy();
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  sock.setNoDelay(true);

  const c = { sock, player: null, seen: Date.now() }; // kapcsolat; a játékos ettől függetlenül él
  let buf = Buffer.alloc(0);
  // A megszakadt kapcsolat nem dobja ki a játékost: csak "távol" lesz.
  const close = () => { clearInterval(ping); disconnect(c); sock.destroy(); };
  const ping = setInterval(() => {
    if (Date.now() - c.seen > 30000) return close(); // halott socket lezárása
    if (sock.writable) sock.write(frame(9, Buffer.alloc(0)));
  }, 10000);

  sock.on('data', chunk => {
    buf = Buffer.concat([buf, chunk]);
    while (buf.length >= 2) {
      const op = buf[0] & 15, masked = buf[1] & 128;
      let len = buf[1] & 127, off = 2;
      if (len === 126) { if (buf.length < 4) return; len = buf.readUInt16BE(2); off = 4; }
      else if (len === 127) return close();           // ekkora üzenet nem kell
      if (!masked || len > 4096) return close();
      if (buf.length < off + 4 + len) return;
      const mask = buf.subarray(off, off + 4), data = Buffer.from(buf.subarray(off + 4, off + 4 + len));
      for (let i = 0; i < len; i++) data[i] ^= mask[i & 3];
      buf = buf.subarray(off + 4 + len);
      c.seen = Date.now();
      if (op === 8) return close();
      if (op === 9) sock.write(frame(10, data));
      if (op === 1) {
        try { const m = JSON.parse(data); if (m && typeof m === 'object') handle(c, m); }
        catch (e) { console.error('Hibás üzenet:', e.message); }
      }
    }
  });
  sock.on('error', close);
  sock.on('close', close);
});

/* ---------- lobby ---------- */
const num = (v, min, max) => Number.isFinite(v) ? Math.max(min, Math.min(max, v)) : 0;
const int = (v, n) => Number.isInteger(v) && v >= 0 && v < n ? v : 0;
const clean = (v, n) => String(v ?? '').replace(/[\u0000-\u001f\u007f<>]/g, '').trim().slice(0, n);
const members = r => [...r.players.values()];

// Admin a szoba készítője. Ha ő nincs jelen, addig az első jelen lévő helyettesíti.
function adminOf(r) {
  const all = members(r);
  return all.find(p => p.token === r.owner && !p.away) || all.find(p => !p.away) || null;
}

function roomInfo(r) {
  const admin = adminOf(r);
  const msg = {
    t: 'room', code: r.code, playing: r.playing, count: r.count, min: MIN, admin: admin ? admin.id : 0,
    players: members(r).map(p => ({ id: p.id, name: p.name, car: p.car, color: p.color, ready: p.ready, inGame: p.inGame, away: p.away, slot: p.slot }))
  };
  for (const p of r.players.values()) send(p, msg);
}

function stopCountdown(r) { clearInterval(r.timer); r.timer = null; r.count = null; }

function startPlayer(p) {
  p.inGame = true; p.state = null; p.seat = -1;
  send(p, { t: 'go', slot: p.slot });
}

// Minden változás után ez dönti el, indulhat-e a játék.
function update(r) {
  const all = members(r);
  if (r.playing && !all.some(p => p.inGame)) { r.playing = false; for (const p of all) p.ready = false; }
  if (r.playing) {
    // futó játékba érkező a "Kész" után csatlakozik be
    for (const p of all) if (!p.inGame && p.ready && !p.away) startPlayer(p);
  } else {
    const ok = all.length >= MIN && all.every(p => p.ready && !p.away);
    if (!ok) stopCountdown(r);
    else if (!r.timer) {
      r.count = COUNTDOWN;
      r.timer = setInterval(() => {
        if (--r.count > 0) return roomInfo(r);
        stopCountdown(r);
        r.playing = true;
        members(r).forEach(startPlayer);
        roomInfo(r);
      }, 1000);
    }
  }
  roomInfo(r);
}

// Csak saját kilépés vagy admin kirúgás távolít el játékost.
function remove(p) {
  const r = p.room;
  if (!r) return;
  p.room = null;
  r.players.delete(p.id);
  stopCountdown(r);
  if (!r.players.size) return rooms.delete(r.code);
  if (p.token === r.owner) r.owner = (members(r).find(q => !q.away) || members(r)[0]).token;
  update(r);
}

function disconnect(c) {
  const p = c.player;
  c.player = null;
  if (!p || p.sock !== c.sock || !p.room) return;
  p.sock = null; p.away = true;
  if (p.state) p.state.v = 0;
  const r = p.room;
  stopCountdown(r);
  if (members(r).every(q => q.away)) r.emptySince = Date.now();
  update(r);
}

function join(c, m) {
  let code = clean(m.room, 8).toUpperCase().replace(/\s/g, '');
  const token = clean(m.token, 64) || crypto.randomBytes(16).toString('hex');
  const old = clean(m.old, 64);
  let r = rooms.get(code);
  if (r && (r.banned.has(token) || r.banned.has(old))) return send(c, { t: 'kicked', code });
  // visszatérés: ugyanaz a lap, vagy bezárt lap utáni új (csak ha a régi hely "távol" van)
  let p = r && (members(r).find(q => q.token === token) || members(r).find(q => q.token === old && q.away));
  if (p) {
    if (c.player && c.player !== p) remove(c.player);
    if (p.sock && p.sock !== c.sock) p.sock.destroy();
    if (r.owner === p.token) r.owner = token;
    Object.assign(p, { token, sock: c.sock, away: false });
    c.player = p; r.emptySince = null;
    send(p, { t: 'joined', id: p.id, room: code, token, resumed: true, car: p.car, color: p.color });
    if (p.inGame) send(p, { t: 'go', slot: p.slot, resumed: true, state: p.state });
    return update(r);
  }
  if (m.resume && !r && !code) return;
  if (c.player) { remove(c.player); c.player = null; r = rooms.get(code); }
  if (!code) do code = crypto.randomBytes(3).toString('hex').slice(0, 4).toUpperCase(); while (rooms.has(code));
  if (!r) rooms.set(code, r = { code, players: new Map(), banned: new Set(), owner: token, playing: false, count: null, timer: null, emptySince: null });
  if (r.players.size >= MAX) return send(c, { t: 'err', msg: 'A szoba megtelt.' });

  const used = new Set(members(r).map(q => q.slot));
  let slot = 0; while (used.has(slot)) slot++;
  const base = clean(m.name, 16) || 'Sofőr';
  let name = base, i = 2;
  while (members(r).some(q => q.name === name)) name = base.slice(0, 13) + ' ' + i++;
  p = { id: nextId++, token, sock: c.sock, away: false, slot, name, car: int(m.car, CARS), color: int(m.color, COLORS), ready: false, inGame: false, state: null, seat: -1, room: r };
  c.player = p; r.emptySince = null;
  r.players.set(p.id, p);
  send(p, { t: 'joined', id: p.id, room: code, token, resumed: false, car: p.car, color: p.color });
  stopCountdown(r);
  update(r);
}

function kick(admin, id) {
  const r = admin.room;
  if (adminOf(r) !== admin) return;
  const p = r.players.get(id);
  if (!p || p === admin) return;
  r.banned.add(p.token);
  send(p, { t: 'kicked', code: r.code });
  remove(p);
}

function handle(c, m) {
  if (m.t === 'hi') return send(c, { t: 'hi' });
  if (m.t === 'list') {
    return send(c, { t: 'list', rooms: [...rooms.values()].map(r => ({ code: r.code, n: r.players.size, max: MAX, playing: r.playing })) });
  }
  if (m.t === 'join') return join(c, m);
  const p = c.player, r = p && p.room;
  if (!r || p.sock !== c.sock) return;
  if (m.t === 'leave') { c.player = null; return remove(p); }
  if (m.t === 'kick') return kick(p, m.id);
  if (m.t === 'set' && !p.inGame) {
    p.car = int(m.car, CARS); p.color = int(m.color, COLORS); p.ready = false;
    return update(r);
  }
  if (m.t === 'ready' && !p.inGame) { p.ready = !!m.v; return update(r); }
  if (m.t === 's' && p.inGame) {
    const inside = !!m.inside;
    if (!inside) p.seat = -1;
    else if (p.seat < 0) {
      const used = new Set(members(r).map(q => q.seat));
      for (let i = 0; i < SEATS; i++) if (!used.has(i)) { p.seat = i; break; }
    }
    p.state = {
      x: num(m.x, -1e5, 1e5), z: num(m.z, -1e5, 1e5), h: num(m.h, -1e6, 1e6), v: num(m.v, -100, 100),
      cup: /^#[0-9a-f]{6}$/i.test(m.cup) ? m.cup : ''
    };
  }
}

setInterval(() => {
  for (const r of rooms.values()) {
    if (r.emptySince && Date.now() - r.emptySince > EMPTY_TTL) { stopCountdown(r); rooms.delete(r.code); continue; }
    if (!r.playing) continue;
    const players = members(r).filter(p => p.inGame && p.state)
      .map(p => ({ id: p.id, name: p.name, car: p.car, color: p.color, seat: p.seat, away: p.away, ...p.state }));
    const admin = adminOf(r);
    for (const p of r.players.values()) if (p.inGame) send(p, { t: 'state', admin: admin ? admin.id : 0, players });
  }
}, 80);

server.listen(PORT, () => console.log('Fut: http://localhost:' + PORT));
