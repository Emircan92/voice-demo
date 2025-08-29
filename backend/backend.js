const express = require("express");
const { Server } = require("ws");
const path = require("path");

const SIGNALING_HOST = process.env.SIGNALING_HOST || "localhost";
const SIGNALING_PORT = process.env.SIGNALING_PORT || 3000;
const MEDIA_ENV = process.env.MEDIA_ENV || "local"; // "local" or "remote"

const media =
  MEDIA_ENV === "remote"
    ? require("./adapters/media-remote")
    : require("./adapters/media-local");

const app = express();
app.use(express.static(path.join(__dirname, "public")));

const httpServer = app.listen(SIGNALING_PORT, () =>
  console.log(`Backend running at ws://${SIGNALING_HOST}:${SIGNALING_PORT}`)
);

const wss = new Server({ server: httpServer });

(async () => {
  await media.init();
})();

wss.on("connection", (ws) => {
  console.log("New client connected");

  ws.on("message", async (msg) => {
    let data;
    try {
      data = JSON.parse(msg);
    } catch {
      console.error("Invalid JSON:", msg);
      return;
    }

    console.log("Received:", data);

    // 👇 delegate to media adapter
    await media.handleMessage(ws, data, wss);
  });

  ws.on("close", async () => {
    console.log("Client disconnected");
    if (media.cleanupPeer) {
      await media.cleanupPeer(ws);
    }
  });
});

app.get("/config.json", (req, res) => {
  const scheme = req.secure ? "wss" : "ws";
  res.json({
    signalingUrl: `${scheme}://${SIGNALING_HOST}:${SIGNALING_PORT}`,
  });
});
