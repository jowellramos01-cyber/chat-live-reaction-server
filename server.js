
import express from "express";
import { createServer } from "http";
import { WebSocketServer, WebSocket } from "ws";

import {
  TikTokLiveConnection,
  WebcastEvent,
  ControlEvent
} from "tiktok-live-connector";

// ==========================================
// CHAT LIVE REACTION
// Backend principal
// ==========================================

const app = express();
const server = createServer(app);

const PORT = process.env.PORT || 3000;

// ==========================================
// CONFIGURACIÓN CORS
// ==========================================

const allowedOrigins = new Set([
  "https://chatlivereaction.netlify.app",
  "http://localhost:3000",
  "http://localhost:8888",
  ...(process.env.ALLOWED_ORIGINS || "")
    .split(",")
    .map(origin => origin.trim())
    .filter(Boolean)
]);

app.use((req, res, next) => {
  const origin = req.headers.origin;

  res.setHeader("Vary", "Origin");

  if (origin) {
    if (!allowedOrigins.has(origin)) {
      return res.status(403).json({
        success: false,
        error: "Origen no autorizado"
      });
    }

    res.setHeader("Access-Control-Allow-Origin", origin);
  }

  res.setHeader(
    "Access-Control-Allow-Methods",
    "GET, POST, OPTIONS"
  );

  res.setHeader(
    "Access-Control-Allow-Headers",
    "Content-Type"
  );

  if (req.method === "OPTIONS") {
    return res.sendStatus(204);
  }

  next();
});

app.use(express.json({ limit: "20kb" }));

// ==========================================
// WEBSOCKET
// ==========================================

const wss = new WebSocketServer({
  server,
  maxPayload: 1024 * 16
});

// ==========================================
// ESTADO GLOBAL
// ==========================================

let connection = null;
let currentUsername = null;
let connectionStatus = "disconnected";
let connectPromise = null;

// ==========================================
// FUNCIONES AUXILIARES
// ==========================================

function broadcast(data) {
  const message = JSON.stringify(data);

  for (const client of wss.clients) {
    if (client.readyState === WebSocket.OPEN) {
      try {
        client.send(message);
      } catch (error) {
        console.error("Error enviando WebSocket:", error.message);
      }
    }
  }
}

function getUsername(user) {
  return (
    user?.nickname ||
    user?.displayId ||
    user?.uniqueId ||
    "Usuario"
  );
}

function normalizeUsername(value) {
  return String(value ?? "")
    .trim()
    .replace(/^@/, "");
}

function getErrorMessage(error) {
  return (
    error?.exception?.message ||
    error?.message ||
    "Error desconocido"
  );
}

// ==========================================
// DESCONECTAR TIKTOK
// ==========================================

async function disconnectTikTok() {
  const oldConnection = connection;

  // Limpiar el estado antes de desconectar.
  // Así evitamos que eventos antiguos se publiquen.
  connection = null;
  currentUsername = null;
  connectionStatus = "disconnected";

  if (oldConnection) {
    try {
      await oldConnection.disconnect();
    } catch (error) {
      console.error(
        "Error al desconectar TikTok:",
        error.message
      );
    }
  }

  broadcast({
    type: "disconnected",
    message: "LIVE desconectado"
  });
}

// ==========================================
// CONECTAR A TIKTOK LIVE
// ==========================================

async function connectTikTok(username) {
  const client = new TikTokLiveConnection(username, {
    processInitialData: false
  });

  connection = client;
  currentUsername = username;
  connectionStatus = "connecting";

  broadcast({
    type: "connecting",
    username,
    message: "Conectando con TikTok LIVE..."
  });

  // ----------------------------------------
  // COMENTARIOS
  // ----------------------------------------

  client.on(WebcastEvent.CHAT, data => {
    if (connection !== client) return;

    const comment = String(data.content ?? "").trim();

    if (!comment) return;

    broadcast({
      type: "chat",
      username: getUsername(data.user),
      comment,
      timestamp: Date.now()
    });
  });

  // ----------------------------------------
  // REGALOS
  // ----------------------------------------

  client.on(WebcastEvent.GIFT, data => {
    if (connection !== client) return;

    // Evitar contar varias veces las actualizaciones
    // de un mismo regalo enviado en racha.
    if (
      data.gift?.type === 1 &&
      Number(data.repeatEnd) !== 1
    ) {
      return;
    }

    const giftName =
      data.gift?.name ||
      data.extendedGiftInfo?.name ||
      (data.giftId
        ? `Regalo #${data.giftId}`
        : "Regalo");

    broadcast({
      type: "gift",
      username: getUsername(data.user),
      gift: giftName,
      count: Number(data.repeatCount) || 1,
      timestamp: Date.now()
    });
  });

  // ----------------------------------------
  // LIKES
  // ----------------------------------------

  client.on(WebcastEvent.LIKE, data => {
    if (connection !== client) return;

    broadcast({
      type: "like",
      username: getUsername(data.user),
      likes: Number(data.count) || 1,
      totalLikes: Number(data.total) || 0,
      timestamp: Date.now()
    });
  });

  // ----------------------------------------
  // NUEVOS ESPECTADORES
  // ----------------------------------------

  client.on(WebcastEvent.MEMBER, data => {
    if (connection !== client) return;

    broadcast({
      type: "member",
      username: getUsername(data.user),
      timestamp: Date.now()
    });
  });

  // ----------------------------------------
  // INFORMACIÓN DE ESPECTADORES
  // ----------------------------------------

  client.on(WebcastEvent.ROOM_USER, data => {
    if (connection !== client) return;

    broadcast({
      type: "viewers",
      totalViewers: Number(
        data.total ?? data.totalUser ?? 0
      ),
      timestamp: Date.now()
    });
  });

  // ----------------------------------------
  // ERRORES DE TIKTOK
  // ----------------------------------------

  client.on(ControlEvent.ERROR, error => {
    if (connection !== client) return;

    console.error(
      "Error de TikTok:",
      getErrorMessage(error)
    );

    broadcast({
      type: "error",
      message: "Se produjo un error en la conexión con TikTok."
    });
  });

  // ----------------------------------------
  // DESCONEXIÓN INESPERADA
  // ----------------------------------------

  client.on(ControlEvent.DISCONNECTED, data => {
    if (connection !== client) return;

    console.log("TikTok desconectado:", data);

    connection = null;
    currentUsername = null;
    connectionStatus = "disconnected";

    broadcast({
      type: "disconnected",
      message: "La transmisión se ha desconectado."
    });
  });

  // ----------------------------------------
  // CONEXIÓN REAL
  // ----------------------------------------

  try {
    await client.connect();

    // Comprobar que nadie haya desconectado
    // o reemplazado esta conexión mientras esperaba.
    if (connection !== client) {
      return false;
    }

    connectionStatus = "connected";

    broadcast({
      type: "connected",
      username,
      message: "Conectado a TikTok LIVE"
    });

    console.log(
      `CHAT LIVE REACTION conectado a @${username}`
    );

    return true;

  } catch (error) {
    console.error(
      "No se pudo conectar a TikTok:",
      getErrorMessage(error)
    );

    if (connection === client) {
      connection = null;
      currentUsername = null;
      connectionStatus = "error";
    }

    try {
      await client.disconnect();
    } catch {
      // La conexión puede no haberse establecido.
    }

    broadcast({
      type: "error",
      message: "No se pudo conectar. Comprueba que el usuario tenga un LIVE público activo."
    });

    throw error;
  }
}

// ==========================================
// RUTA PRINCIPAL
// ==========================================

app.get("/", (req, res) => {
  res.json({
    name: "CHAT LIVE REACTION",
    status: "Servidor funcionando",
    version: "2.0.0"
  });
});

// ==========================================
// ESTADO DEL SERVIDOR
// ==========================================

app.get("/status", (req, res) => {
  res.json({
    name: "CHAT LIVE REACTION",
    server: "online",
    connection: connectionStatus,
    username: currentUsername
  });
});

// ==========================================
// CONECTAR LIVE
// ==========================================

app.post("/connect", async (req, res) => {
  const username = normalizeUsername(
    req.body?.username
  );

  // Validar nombre de usuario.
  if (!/^[a-zA-Z0-9._]{2,24}$/.test(username)) {
    return res.status(400).json({
      success: false,
      error: "Usuario de TikTok no válido."
    });
  }

  // Evitar conexiones duplicadas.
  if (connectPromise) {
    return res.status(409).json({
      success: false,
      error: "Ya existe un intento de conexión."
    });
  }

  // Si ya está conectado al mismo usuario,
  // no crear otra conexión.
  if (
    connection &&
    currentUsername === username &&
    connectionStatus === "connected"
  ) {
    return res.json({
      success: true,
      alreadyConnected: true,
      username
    });
  }

  try {
    // Cerrar una conexión anterior.
    if (connection) {
      await disconnectTikTok();
    }

    // Iniciar una sola conexión.
    const task = connectTikTok(username);

    connectPromise = task;

    const connected = await task;

    if (!connected) {
      return res.status(409).json({
        success: false,
        error: "La conexión fue cancelada."
      });
    }

    return res.json({
      success: true,
      username,
      message: "Conectado a TikTok LIVE."
    });

  } catch (error) {
    return res.status(502).json({
      success: false,
      error: "No se pudo conectar con el LIVE.",
      details: getErrorMessage(error)
    });

  } finally {
    connectPromise = null;
  }
});

// ==========================================
// DESCONECTAR LIVE
// ==========================================

app.post("/disconnect", async (req, res) => {
  try {
    await disconnectTikTok();

    res.json({
      success: true,
      message: "LIVE desconectado."
    });

  } catch (error) {
    console.error(error);

    res.status(500).json({
      success: false,
      error: "No se pudo completar la desconexión."
    });
  }
});

// ==========================================
// CONEXIONES DE NAVEGADORES
// ==========================================

wss.on("connection", socket => {
  console.log("Nuevo navegador conectado.");

  socket.send(JSON.stringify({
    type: "server",
    status: "connected",
    connection: connectionStatus,
    username: currentUsername
  }));

  socket.on("error", error => {
    console.error(
      "Error WebSocket:",
      error.message
    );
  });
});

// ==========================================
// VALIDACIÓN DEL ORIGEN WEBSOCKET
// ==========================================

server.on("upgrade", (request, socket, head) => {
  const origin = request.headers.origin;

  if (origin && !allowedOrigins.has(origin)) {
    socket.write("HTTP/1.1 403 Forbidden\r\n\r\n");
    socket.destroy();
    return;
  }
});

// ==========================================
// ERRORES DEL SERVIDOR
// ==========================================

server.on("error", error => {
  console.error(
    "Error del servidor HTTP:",
    error.message
  );
});

// ==========================================
// INICIAR SERVIDOR
// ==========================================

server.listen(PORT, "0.0.0.0", () => {
  console.log(
    `CHAT LIVE REACTION activo en puerto ${PORT}`
  );
});
