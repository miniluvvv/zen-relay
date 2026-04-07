const http = require('http');
const WebSocket = require('ws');

const PORT = process.env.PORT || 3580;

// Create HTTP server (Render needs HTTP health check)
const httpServer = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({
      status: 'ok',
      clients: clients.size,
      uptime: process.uptime()
    }));
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('젠 메신저 중계 서버 가동 중');
});

const wss = new WebSocket.Server({ server: httpServer });

// Connected clients: id -> { ws, nickname, id }
const clients = new Map();

wss.on('connection', (ws) => {
  let clientId = null;

  ws.on('message', (data, isBinary) => {
    // Binary frame = file chunk relay
    if (isBinary || Buffer.isBuffer(data)) {
      // Binary messages are prefixed with target ID (first 36 bytes = UUID)
      // Format: [targetId(36 bytes)][binary data]
      const targetId = data.slice(0, 36).toString('utf-8');
      const chunk = data.slice(36);
      const target = clients.get(targetId);
      if (target && target.ws.readyState === WebSocket.OPEN) {
        // Forward with sender ID prefix
        const forwarded = Buffer.concat([
          Buffer.from(clientId.padEnd(36), 'utf-8'),
          chunk
        ]);
        target.ws.send(forwarded);
      }
      return;
    }

    // Text frame = JSON
    try {
      const msg = JSON.parse(data.toString());

      switch (msg.type) {
        case 'register': {
          clientId = msg.id;
          clients.set(clientId, { ws, nickname: msg.nickname, id: clientId });
          console.log(`[+] ${msg.nickname} (${clientId}) 접속`);

          // Confirm registration
          ws.send(JSON.stringify({ type: 'registered', id: clientId }));

          // Notify all other clients about this user coming online
          broadcastStatus(clientId, msg.nickname, 'online');
          break;
        }

        case 'get-online': {
          // Send list of online users
          const online = [];
          for (const [id, client] of clients) {
            if (id !== clientId) {
              online.push({ id, nickname: client.nickname });
            }
          }
          ws.send(JSON.stringify({ type: 'online-list', users: online }));
          break;
        }

        case 'text':
        case 'file-start':
        case 'file-end': {
          // Relay to target
          const target = clients.get(msg.to);
          if (target && target.ws.readyState === WebSocket.OPEN) {
            target.ws.send(JSON.stringify({
              ...msg,
              from: clientId,
              fromNickname: clients.get(clientId)?.nickname || clientId
            }));
          } else {
            ws.send(JSON.stringify({
              type: 'error',
              message: '상대방이 오프라인입니다'
            }));
          }
          break;
        }

        case 'ping': {
          ws.send(JSON.stringify({ type: 'pong' }));
          break;
        }
      }
    } catch (err) {
      // Ignore malformed messages
    }
  });

  ws.on('close', () => {
    if (clientId) {
      const client = clients.get(clientId);
      console.log(`[-] ${client?.nickname || clientId} 접속 해제`);
      broadcastStatus(clientId, client?.nickname, 'offline');
      clients.delete(clientId);
    }
  });

  ws.on('error', () => {
    if (clientId) clients.delete(clientId);
  });
});

function broadcastStatus(id, nickname, status) {
  const msg = JSON.stringify({ type: 'peer-status', id, nickname, status });
  for (const [cid, client] of clients) {
    if (cid !== id && client.ws.readyState === WebSocket.OPEN) {
      client.ws.send(msg);
    }
  }
}

// Keepalive: disconnect dead connections
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
});

httpServer.listen(PORT, () => {
  console.log(`젠 메신저 중계 서버 시작 - 포트 ${PORT}`);
});
