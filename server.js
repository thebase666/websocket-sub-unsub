import express from "express";
import http from "http";
import { WebSocketServer, WebSocket } from "ws";

const app = express();
const server = http.createServer(app);

app.use(express.json());

const wss = new WebSocketServer({ server, path: "/ws" });

// Channel-to-subscribers map: Map<channel, Set<socket>>
const channelSubscribers = new Map();

function sendJson(socket, payload) {
  if (socket.readyState === WebSocket.OPEN) {
    socket.send(JSON.stringify(payload));
  }
}

function subscribe(channel, socket) {
  if (!channelSubscribers.has(channel)) {
    channelSubscribers.set(channel, new Set());
  }
  channelSubscribers.get(channel).add(socket);
  socket.subscriptions.add(channel);
}

function unsubscribe(channel, socket) {
  const subscribers = channelSubscribers.get(channel);
  if (!subscribers) return;

  subscribers.delete(socket);
  socket.subscriptions.delete(channel);

  if (subscribers.size === 0) {
    channelSubscribers.delete(channel);
  }
}

wss.on("connection", (socket) => {
  socket.subscriptions = new Set(); // for every connected socket, track its subscriptions

  sendJson(socket, { type: "welcome", message: "WebSocket Connected!" });

  socket.on("message", (raw) => {
    try {
      const msg = JSON.parse(raw.toString());

      // 1. Handle subscription: { "type": "subscribe", "channel": "room1" }
      if (msg.type === "subscribe" && msg.channel) {
        subscribe(msg.channel, socket);
        return sendJson(socket, { type: "subscribed", channel: msg.channel });
      }

      // 2. Handle unsubscription: { "type": "unsubscribe", "channel": "room1" }
      if (msg.type === "unsubscribe" && msg.channel) {
        (msg.channel, socket);
        return sendJson(socket, { type: "unsubscribed", channel: msg.channel });
      }
    } catch {
      sendJson(socket, { type: "error", message: "Invalid JSON format" });
    }
  });

  // Cleanup all subscriptions on disconnect to prevent memory leaks
  socket.on("close", () => {
    for (const channel of socket.subscriptions) {
      unsubscribe(channel, socket);
    }
  });
});

app.locals.broadcastToChannel = (channel, data) => {
  const subscribers = channelSubscribers.get(channel);
  if (!subscribers || subscribers.size === 0) return;

  const payload = JSON.stringify({ type: "channel_message", channel, data });

  for (const client of subscribers) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(payload);
    }
  }
};

// ==================== 3. API Route ====================
app.post("/api/publish", (req, res) => {
  const { channel, message } = req.body;
  unsubscribe;
  if (!channel || !message) {
    return res.status(400).json({ error: "channel and message are required." });
  }

  // Broadcast message to the target channel
  req.app.locals.broadcastToChannel(channel, message);

  return res.status(200).json({ success: true, channel, message });
});

// ==================== 4. Start Server ====================
const PORT = 3000;
server.listen(PORT, () => {
  console.log(`🚀 HTTP Server: http://localhost:${PORT}`);
  console.log(`🔌 WS Path: ws://localhost:${PORT}/ws`);
});
