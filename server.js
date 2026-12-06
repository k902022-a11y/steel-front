// Steel Front — онлайн-сервер без зависимостей. Рядом должен лежать index.html
const http = require('http'), crypto = require('crypto'), EventEmitter = require('events');
const PORT = process.env.PORT || 8080;
const fs = require('fs'), path = require('path');

const server = http.createServer((req, res) => {
  fs.readFile(path.join(__dirname, 'index.html'), (e, d) => {
    if (e) { res.writeHead(404); return res.end('Нет файла index.html'); }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' }); res.end(d);
  });
});

server.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) return sock.destroy();
  const acc = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + acc + '\r\n\r\n');
  sock.setNoDelay(true);
  const ws = new EventEmitter();
  ws.readyState = 1;
  const frame = (op, data) => {
    const n = data.length; let h;
    if (n < 126) h = Buffer.from([0x80 | op, n]);
    else if (n < 65536) { h = Buffer.alloc(4); h[0] = 0x80 | op; h[1] = 126; h.writeUInt16BE(n, 2); }
    else { h = Buffer.alloc(10); h[0] = 0x80 | op; h[1] = 127; h.writeUInt32BE(n, 6); }
    return Buffer.concat([h, data]);
  };
  ws.send = s => { if (ws.readyState === 1) sock.write(frame(1, Buffer.from(String(s)))); };
  ws.close = () => { if (ws.readyState === 1) { try { sock.write(frame(8, Buffer.alloc(0))); } catch (e) {} sock.end(); } };
  let buf = Buffer.alloc(0), frag = [];
  sock.on('data', d => {
    buf = Buffer.concat([buf, d]);
    if (buf.length > 4e6) return sock.destroy();
    for (;;) {
      if (buf.length < 2) return;
      const op = buf[0] & 15, fin = buf[0] & 128, masked = buf[1] & 128;
      let len = buf[1] & 127, off = 2;
      if (len === 126) { if (buf.length < 4) return; len = buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (buf.length < 10) return; len = buf.readUInt32BE(6); off = 10; }
      const need = off + (masked ? 4 : 0) + len;
      if (buf.length < need) return;
      let p = buf.slice(off + (masked ? 4 : 0), need);
      if (masked) { const m = buf.slice(off, off + 4); p = Buffer.from(p); for (let i = 0; i < p.length; i++) p[i] ^= m[i & 3]; }
      buf = buf.slice(need);
      if (op === 8) { ws.close(); return; }
      if (op === 9) { sock.write(frame(10, p)); continue; }
      if (op === 1 || op === 0) { frag.push(p); if (fin) { const s = Buffer.concat(frag).toString('utf8'); frag = []; ws.emit('message', s); } }
    }
  });
  const end = () => { if (ws.readyState === 1) { ws.readyState = 3; ws.emit('close'); } };
  sock.on('close', end); sock.on('error', end);
  onConnect(ws);
});

const rooms = new Map();
let nextId = 1;
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
const lobby = r => {
  const m = { t: 'lobby', room: r.name, host: r.host, players: [...r.players.values()].map(p => ({ id: p.id, name: p.name, sel: p.sel, team: p.team })) };
  for (const p of r.players.values()) send(p.ws, m);
};

function onConnect(ws) {
  let me = null, room = null;
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (m.t === 'join' && !me) {
      const name = String(m.room || 'room1').slice(0, 24);
      let r = rooms.get(name);
      if (!r) rooms.set(name, r = { name, players: new Map(), host: null, started: false });
      if (r.started) return send(ws, { t: 'err', msg: 'Бой в этой комнате уже идёт' });
      if (r.players.size >= 30) return send(ws, { t: 'err', msg: 'Комната заполнена' });
      const c = [0, 0]; for (const p of r.players.values()) c[p.team]++;
      me = { id: nextId++, ws, name: String(m.name || 'Танкист').slice(0, 16), sel: String(m.sel || 'SMT1').slice(0, 20), team: c[0] <= c[1] ? 0 : 1 };
      room = r; r.players.set(me.id, me); if (!r.host) r.host = me.id;
      send(ws, { t: 'joined', id: me.id }); lobby(r);
    } else if (!me) return;
    else if (m.t === 'team' && !room.started) {
      const c = [0, 0]; for (const p of room.players.values()) c[p.team]++;
      if (c[1 - me.team] < 15) { me.team = 1 - me.team; lobby(room); }
    } else if (m.t === 'start' && room.host === me.id && !room.started) {
      room.started = true;
      const slot = [0, 0], players = [];
      for (const p of room.players.values()) players.push({ id: p.id, team: p.team, slot: slot[p.team]++, sel: p.sel });
      const out = { t: 'start', mi: m.mi | 0, seed: (Math.random() * 4294967296) >>> 0, players };
      for (const p of room.players.values()) send(p.ws, out);
    } else if (m.t === 'st' || m.t === 'fire' || m.t === 'dead') {
      m.from = me.id;
      const s = JSON.stringify(m);
      for (const p of room.players.values()) if (p !== me) p.ws.send(s);
    }
  });
  ws.on('close', () => {
    if (!me || !room) return;
    room.players.delete(me.id);
    for (const p of room.players.values()) send(p.ws, { t: 'left', from: me.id });
    if (!room.players.size) rooms.delete(room.name);
    else { if (room.host === me.id) room.host = room.players.keys().next().value; if (!room.started) lobby(room); }
  });
}

server.listen(PORT, () => console.log('Сервер запущен: порт ' + PORT));
