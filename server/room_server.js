'use strict';

const http = require('http');
const crypto = require('crypto');

const PORT = Number(process.env.PORT || 8780);
const HOST = process.env.HOST || '127.0.0.1';
const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

// roomCode -> { code, p1, p2, createdAt, lastActive }
const rooms = new Map();

function encodeWsFrame(payload, opcode = 0x1) {
  const data = Buffer.isBuffer(payload) ? payload : Buffer.from(payload, 'utf8');
  const len = data.length;
  let header;
  if (len < 126) {
    header = Buffer.alloc(2);
    header[0] = 0x80 | opcode;
    header[1] = len;
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode;
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | opcode;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([header, data]);
}

function sendJson(client, obj) {
  if (!client || client.closed || client.socket.destroyed) return;
  try {
    client.socket.write(encodeWsFrame(JSON.stringify(obj), 0x1));
  } catch (_) {}
}

function genRoomCode() {
  for (let i = 0; i < 100; i++) {
    const code = String(Math.floor(1000 + Math.random() * 9000));
    if (!rooms.has(code)) return code;
  }
  return String(Date.now()).slice(-4);
}

function cleanupClient(client) {
  if (client.closed) return;
  client.closed = true;
  try { client.socket.destroy(); } catch (_) {}

  const room = rooms.get(client.roomCode);
  if (!room) return;
  if (room.p1 === client) {
    room.p1 = null;
    if (room.p2) sendJson(room.p2, { type: 'peer_left', role: 'p1' });
  } else if (room.p2 === client) {
    room.p2 = null;
    if (room.p1) sendJson(room.p1, { type: 'peer_left', role: 'p2' });
  }
  if (!room.p1 && !room.p2) {
    rooms.delete(client.roomCode);
  }
}

function handleMessage(client, rawText) {
  let msg;
  try { msg = JSON.parse(rawText); } catch (_) { return; }
  if (!msg || typeof msg.type !== 'string') return;

  if (msg.type === 'ping') {
    sendJson(client, { type: 'pong', t: msg.t });
    return;
  }

  if (msg.type === 'create') {
    if (client.roomCode) cleanupClientFromRoomOnly(client);
    const code = genRoomCode();
    const room = { code, p1: client, p2: null, createdAt: Date.now(), lastActive: Date.now() };
    rooms.set(code, room);
    client.roomCode = code;
    client.role = 'p1';
    client.loadout = msg.loadout || null;
    client.ready = false;
    sendJson(client, { type: 'joined', code, role: 'p1', peerPresent: false });
    return;
  }

  if (msg.type === 'join') {
    const code = String(msg.code || '').replace(/\D/g, '').slice(0, 6);
    const room = rooms.get(code);
    if (!room) {
      sendJson(client, { type: 'error', msg: '房间不存在，请核对 4 位房号' });
      return;
    }
    if (room.p1 && room.p2) {
      sendJson(client, { type: 'error', msg: '该房间已满 (2/2)' });
      return;
    }
    if (client.roomCode) cleanupClientFromRoomOnly(client);
    client.roomCode = code;
    client.loadout = msg.loadout || null;
    client.ready = false;
    room.lastActive = Date.now();
    if (!room.p1) {
      room.p1 = client;
      client.role = 'p1';
    } else {
      room.p2 = client;
      client.role = 'p2';
    }
    const peer = client.role === 'p1' ? room.p2 : room.p1;
    sendJson(client, {
      type: 'joined',
      code,
      role: client.role,
      peerPresent: !!peer,
      peerLoadout: peer ? peer.loadout : null,
      peerReady: peer ? !!peer.ready : false,
    });
    if (peer) {
      sendJson(peer, {
        type: 'peer_joined',
        role: client.role,
        loadout: client.loadout,
        ready: false,
      });
    }
    return;
  }

  const room = rooms.get(client.roomCode);
  if (!room) return;
  room.lastActive = Date.now();
  const peer = client.role === 'p1' ? room.p2 : room.p1;

  if (msg.type === 'loadout') {
    client.loadout = msg.loadout || null;
    if (peer) sendJson(peer, { type: 'loadout', role: client.role, loadout: client.loadout });
    return;
  }

  if (msg.type === 'ready') {
    client.ready = !!msg.ready;
    if (peer) sendJson(peer, { type: 'peer_ready', role: client.role, ready: client.ready });
    if (room.p1 && room.p2 && room.p1.ready && room.p2.ready) {
      room.p1.ready = false;
      room.p2.ready = false;
      sendJson(room.p1, { type: 'match_start', p1Loadout: room.p1.loadout, p2Loadout: room.p2.loadout });
      sendJson(room.p2, { type: 'match_start', p1Loadout: room.p1.loadout, p2Loadout: room.p2.loadout });
    }
    return;
  }

  // 高频输入流 / 状态快照 / 重赛直接透传给对手
  if (peer && (msg.type === 'input' || msg.type === 'state' || msg.type === 'rematch')) {
    sendJson(peer, msg);
  }
}

function cleanupClientFromRoomOnly(client) {
  const room = rooms.get(client.roomCode);
  if (!room) return;
  if (room.p1 === client) {
    room.p1 = null;
    if (room.p2) sendJson(room.p2, { type: 'peer_left', role: 'p1' });
  } else if (room.p2 === client) {
    room.p2 = null;
    if (room.p1) sendJson(room.p1, { type: 'peer_left', role: 'p2' });
  }
  if (!room.p1 && !room.p2) rooms.delete(client.roomCode);
  client.roomCode = null;
  client.role = null;
}

const server = http.createServer((req, res) => {
  if (req.url === '/health' || req.url === '/chick-ws/health') {
    let players = 0;
    for (const r of rooms.values()) {
      if (r.p1) players++;
      if (r.p2) players++;
    }
    res.writeHead(200, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size, players, uptime: Math.floor(process.uptime()) }));
    return;
  }
  res.writeHead(404);
  res.end('Not Found');
});

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) {
    socket.destroy();
    return;
  }
  const accept = crypto.createHash('sha1').update(key + WS_GUID).digest('base64');
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
  );
  socket.setNoDelay(true);

  const client = {
    socket,
    closed: false,
    roomCode: null,
    role: null,
    loadout: null,
    ready: false,
  };

  let buffer = Buffer.alloc(0);

  socket.on('data', (chunk) => {
    buffer = Buffer.concat([buffer, chunk]);
    while (buffer.length >= 2) {
      const b0 = buffer[0];
      const b1 = buffer[1];
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let len = b1 & 0x7f;
      let offset = 2;

      if (len === 126) {
        if (buffer.length < 4) return;
        len = buffer.readUInt16BE(2);
        offset = 4;
      } else if (len === 127) {
        if (buffer.length < 10) return;
        const bigLen = buffer.readBigUInt64BE(2);
        if (bigLen > 1024n * 256n) { cleanupClient(client); return; }
        len = Number(bigLen);
        offset = 10;
      }

      const maskLen = masked ? 4 : 0;
      if (buffer.length < offset + maskLen + len) return;

      let payload = buffer.subarray(offset + maskLen, offset + maskLen + len);
      if (masked) {
        const mask = buffer.subarray(offset, offset + 4);
        const unmasked = Buffer.alloc(len);
        for (let i = 0; i < len; i++) unmasked[i] = payload[i] ^ mask[i & 3];
        payload = unmasked;
      }
      buffer = buffer.subarray(offset + maskLen + len);

      if (opcode === 0x8) { // close
        cleanupClient(client);
        return;
      }
      if (opcode === 0x9) { // ping
        try { socket.write(encodeWsFrame(payload, 0xA)); } catch (_) {}
        continue;
      }
      if (opcode === 0x1) { // text
        handleMessage(client, payload.toString('utf8'));
      }
    }
  });

  socket.on('close', () => cleanupClient(client));
  socket.on('error', () => cleanupClient(client));
});

// 清理长时间无人操作的过期房间
setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms.entries()) {
    if (now - room.lastActive > 1000 * 60 * 30) {
      if (room.p1) cleanupClient(room.p1);
      if (room.p2) cleanupClient(room.p2);
      rooms.delete(code);
    }
  }
}, 60 * 1000).unref();

server.listen(PORT, HOST, () => {
  console.log(`super-chick-ws listening on ws://${HOST}:${PORT}`);
});
