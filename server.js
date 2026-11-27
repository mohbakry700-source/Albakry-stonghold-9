const http = require('http');
const { URL } = require('url');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 10000;
const clients = new Map(); // uniqueIp -> { ws, room }
const hostCache = new Map(); // hostIp -> { payload: Buffer, ts: number }
let ipCounter = 1;

function allocateUniqueIp() {
  for (let tries = 0; tries < 60000; tries++) {
    ipCounter = (ipCounter % 60000) + 1;
    const third = Math.floor(ipCounter / 250) + 1;
    const fourth = (ipCounter % 250) + 2;
    const ip = `10.99.${third}.${fourth}`;
    if (!clients.has(ip)) return ip;
  }
  return null;
}

function ipv4Checksum(buf) {
  let sum = 0;
  for (let i = 0; i < 20; i += 2) sum += buf.readUInt16BE(i);
  while (sum > 0xffff) sum = (sum & 0xffff) + (sum >>> 16);
  return (~sum) & 0xffff;
}

function buildFastUdpReply(reqPkt, payload) {
  const totalLen = 20 + 8 + payload.length;
  const pkt = Buffer.alloc(totalLen);
  pkt[0] = 0x45;
  pkt[1] = 0x00;
  pkt.writeUInt16BE(totalLen, 2);
  pkt.writeUInt16BE(Math.floor(Math.random() * 65535), 4);
  pkt.writeUInt16BE(0x4000, 6);
  pkt[8] = 64;
  pkt[9] = 17; // UDP
  pkt.writeUInt16BE(0, 10);
  reqPkt.copy(pkt, 12, 16, 20); // src = Host IP
  reqPkt.copy(pkt, 16, 12, 16); // dst = Guest IP
  pkt.writeUInt16BE(ipv4Checksum(pkt), 10);

  const ihl = (reqPkt[0] & 0x0f) * 4;
  const guestPort = reqPkt.readUInt16BE(ihl);
  const hostPort = reqPkt.readUInt16BE(ihl + 2);
  pkt.writeUInt16BE(hostPort, 20);
  pkt.writeUInt16BE(guestPort, 22);
  pkt.writeUInt16BE(8 + payload.length, 24);
  pkt.writeUInt16BE(0, 26); // UDP checksum 0 is valid in IPv4
  payload.copy(pkt, 28);
  return pkt;
}

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end(`Albakry Ranger Switch Online | Players: ${clients.size} | IPs: ${[...clients.keys()].join(', ')}`);
});

const wss = new WebSocketServer({ server });

wss.on('connection', (ws, req) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const room = (url.searchParams.get('room') || 'global').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 40) || 'global';
  const assignedIp = allocateUniqueIp();

  if (!assignedIp) {
    ws.close(1013, 'Server full');
    return;
  }

  clients.set(assignedIp, { ws, room });
  console.log(`[JOIN] ${assignedIp} room=${room}`);

  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.send(JSON.stringify({ type: 'assign', ip: assignedIp, room }));

  ws.on('message', (data, isBinary) => {
    if (!isBinary || data.length < 20) return;
    if ((data[0] >> 4) !== 4) return;

    const dstIp = `${data[16]}.${data[17]}.${data[18]}.${data[19]}`;
    const proto = data[9];
    const ihl = (data[0] & 0x0f) * 4;

    if (proto === 17 && data.length >= ihl + 13) {
      const sport = data.readUInt16BE(ihl);
      const dport = data.readUInt16BE(ihl + 2);
      const tag = data.subarray(ihl + 8, ihl + 13).toString('ascii');

      if (sport === 47626 && tag === 'SHL7P') {
        hostCache.set(assignedIp, { payload: Buffer.from(data.subarray(ihl + 8)), ts: Date.now() });
      } else if (dport === 47626 && tag === 'SHL7H') {
        const cached = hostCache.get(dstIp);
        if (cached && Date.now() - cached.ts < 15000 && ws.readyState === 1) {
          const fastPkt = buildFastUdpReply(data, cached.payload);
          ws.send(fastPkt, { binary: true });
          console.log(`[FAST-REPLY] ${dstIp}:47626 -> ${assignedIp}:${sport} (${fastPkt.length}B)`);
        }
      }
    }

    const isBroadcast =
      dstIp === '10.99.255.255' ||
      dstIp === '255.255.255.255' ||
      (data[16] & 0xF0) === 0xE0;

    if (isBroadcast) {
      for (const [peerIp, peer] of clients.entries()) {
        if (peerIp !== assignedIp && peer.room === room && peer.ws.readyState === 1) {
          peer.ws.send(data, { binary: true });
        }
      }
    } else {
      const target = clients.get(dstIp);
      if (target && target.ws !== ws && target.ws.readyState === 1) {
        target.ws.send(data, { binary: true });
      }
    }
  });

  const cleanup = () => {
    const entry = clients.get(assignedIp);
    if (entry && entry.ws === ws) {
      clients.delete(assignedIp);
      hostCache.delete(assignedIp);
      console.log(`[LEAVE] ${assignedIp}`);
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
  console.log(`Albakry Ranger Switch listening on port ${PORT}`);
});
