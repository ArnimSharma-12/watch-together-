// server.js
// Very small signaling server using ws
// Run: node server.js
const WebSocket = require('ws');

const wss = new WebSocket.Server({ port: 8080 }, () => {
  console.log('Signaling server listening on ws://localhost:8080');
});

// rooms: Map roomId -> Set of ws
const rooms = new Map();

wss.on('connection', (ws) => {
  ws.on('message', (msg) => {
    let data;
    try { data = JSON.parse(msg); } catch (e) { return; }
    const { type, room } = data;
    if (!room) return;

    if (type === 'join') {
      // add to room
      if (!rooms.has(room)) rooms.set(room, new Set());
      rooms.get(room).add(ws);
      ws.room = room;
      // reply with peers count
      const count = rooms.get(room).size - 1; // excluding the joining ws
      ws.send(JSON.stringify({ type: 'peers', count }));
      // notify others that someone joined
      broadcast(room, { type: 'peer-joined' }, ws);
    } else if (type === 'ready') {
      // broadcast ready to other peers so they can create offer
      broadcast(room, { type: 'peer-ready' }, ws);
    } else if (type === 'offer' || type === 'answer' || type === 'ice') {
      // forward to other peers in room
      broadcast(room, data, ws);
    } else if (type === 'leave') {
      // handle leaving
      removeFromRoom(ws, room);
      broadcast(room, { type: 'peer-left' }, ws);
    }
  });

  ws.on('close', () => {
    const r = ws.room;
    if (r) {
      removeFromRoom(ws, r);
      broadcast(r, { type:'peer-left' }, ws);
    }
  });
});

function broadcast(room, message, exceptWs) {
  const set = rooms.get(room);
  if (!set) return;
  const raw = JSON.stringify(message);
  for (const client of set) {
    if (client !== exceptWs && client.readyState === WebSocket.OPEN) {
      client.send(raw);
    }
  }
}

function removeFromRoom(ws, room) {
  if (!rooms.has(room)) return;
  rooms.get(room).delete(ws);
  if (rooms.get(room).size === 0) rooms.delete(room);
}
