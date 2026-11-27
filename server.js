const http = require('http');
const { URL } = require('url');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 10000;
const rooms = new Map(); // roomId -> Map<ip, ws>

const server = http.createServer((req, res) => {
  let players = 0;
  for (const r of rooms.values()) players += r.size;
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end(`Albakry Ranger Relay Online | Rooms: ${rooms.size} | Players: ${players}`);
});

const wss = new WebSocketServer({ server });

wss.on('connection', (ws, req) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const roomId = (url.searchParams.get('room') || 'lobby').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 40) || 'lobby';
  const role = url.searchParams.get('role') || 'guest';

  if (!rooms.has(roomId)) rooms.set(roomId, new Map());
  const roomMap = rooms.get(roomId);

  let assignedIp = null;
  if (role === 'host' && !roomMap.has('10.99.0.1')) {
    assignedIp = '10.99.0.1';
  } else {
    for (let i = 2; i <= 250; i++) {
      const candidate = `10.99.0.${i}`;
      if (!roomMap.has(candidate)) {
        assignedIp = candidate;
        break;
      }
    }
  }

  if (!assignedIp) {
    ws.close(1013, 'Room full');
    return;
  }

  roomMap.set(assignedIp, ws);
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.send(JSON.stringify({
    type: 'assign',
    room: roomId,
    ip: assignedIp,
    hostIp: '10.99.0.1'
  }));

  ws.on('message', (data, isBinary) => {
    if (!isBinary || data.length < 20) return;
    if ((data[0] >> 4) !== 4) return; // IPv4 only

    const dstIp = `${data[16]}.${data[17]}.${data[18]}.${data[19]}`;
    const isBroadcast =
      dstIp === '10.99.0.255' ||
      dstIp === '255.255.255.255' ||
      (data[16] & 0xF0) === 0xE0; // Multicast

    if (isBroadcast) {
      for (const [peerIp, peerWs] of roomMap.entries()) {
        if (peerIp !== assignedIp && peerWs.readyState === 1) {
          peerWs.send(data, { binary: true });
        }
      }
    } else {
      const target = roomMap.get(dstIp);
      if (target && target !== ws && target.readyState === 1) {
        target.send(data, { binary: true });
      }
    }
  });

  const cleanup = () => {
    if (roomMap.get(assignedIp) === ws) {
      roomMap.delete(assignedIp);
      if (roomMap.size === 0) rooms.delete(roomId);
    }
  };
  ws.on('close', cleanup);
  ws.on('error', cleanup);
});

setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 20000);

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Albakry Ranger Relay listening on port ${PORT}`);
});
