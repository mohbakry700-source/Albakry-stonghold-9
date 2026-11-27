const http = require('http');
const { URL } = require('url');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 10000;
const clients = new Map(); // uniqueIp -> { ws, room }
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
    const sport = (proto === 6 || proto === 17) && data.length >= ihl + 4 ? data.readUInt16BE(ihl) : 0;
    const dport = (proto === 6 || proto === 17) && data.length >= ihl + 4 ? data.readUInt16BE(ihl + 2) : 0;
    const preview = data.slice(ihl + 8).toString('utf8').replace(/[^\x20-\x7E]/g, '.').slice(0, 70);
    console.log(`[PKT] p=${proto} ${assignedIp}:${sport} -> ${dstIp}:${dport} (${data.length}B) ${preview}`);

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
