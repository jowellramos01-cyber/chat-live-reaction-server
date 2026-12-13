
import express from "express";
import { createServer } from "http";
import { WebSocketServer } from "ws";
import {
  TikTokLiveConnection,
  WebcastEvent
} from "tiktok-live-connector";

const app = express();
const server = createServer(app);
const wss = new WebSocketServer({ server });

app.use(express.json());

app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");

  if (req.method === "OPTIONS") return res.sendStatus(204);
  next();
});

let connection = null;
let currentUser = null;

function broadcast(data) {
  const message = JSON.stringify(data);

  wss.clients.forEach(client => {
    if (client.readyState === 1) {
      client.send(message);
    }
  });
}

app.get("/", (req, res) => {
  res.json({
    name: "CHAT LIVE REACTION",
    status: "Servidor funcionando"
  });
});

app.post("/connect", async (req, res) => {
  const username = String(req.body.username || "")
    .trim()
    .replace(/^@/, "");

  if (!/^[a-zA-Z0-9._]{2,24}$/.test(username)) {
    return res.status(400).json({
      error: "Usuario de TikTok no válido"
    });
  }

  try {
    if (connection) {
      await connection.disconnect().catch(() => {});
    }

    currentUser = username;

    connection = new TikTokLiveConnection(username, {
      processInitialData: false
    });

    connection.on(WebcastEvent.CHAT, data => {
      broadcast({
        type: "chat",
        username: data.user?.nickname || data.user?.displayId || "Usuario",
        comment: data.content || ""
      });
    });

    connection.on(WebcastEvent.GIFT, data => {
      broadcast({
        type: "gift",
        username: data.user?.nickname || "Usuario",
        gift: data.gift?.name || "Regalo"
      });
    });

    connection.on(WebcastEvent.LIKE, data => {
      broadcast({
        type: "like",
        username: data.user?.nickname || "Usuario",
        likes: data.likeCount || 1
      });
    });

    connection.on(WebcastEvent.MEMBER, data => {
      broadcast({
        type: "member",
        username: data.user?.nickname || "Nuevo espectador"
      });
    });

    connection.on("error", error => {
      console.error("TikTok:", error.message);
      broadcast({
        type: "error",
        message: "Error en la conexión con TikTok"
      });
    });

    await connection.connect();

    broadcast({
      type: "connected",
      username
    });

    res.json({
      success: true,
      username
    });

  } catch (error) {
    console.error(error);

    connection = null;

    broadcast({
      type: "error",
      message: "No se pudo conectar. Comprueba que el LIVE esté activo."
    });

    res.status(500).json({
      error: "No se pudo conectar con el LIVE"
    });
  }
});

app.post("/disconnect", async (req, res) => {
  if (connection) {
    await connection.disconnect().catch(() => {});
    connection = null;
    currentUser = null;
  }

  broadcast({ type: "disconnected" });
  res.json({ success: true });
});

wss.on("connection", socket => {
  socket.send(JSON.stringify({
    type: "server",
    status: "connected",
    username: currentUser
  }));
});

const PORT = process.env.PORT || 3000;

server.listen(PORT, "0.0.0.0", () => {
  console.log("CHAT LIVE REACTION activo en puerto " + PORT);
});
