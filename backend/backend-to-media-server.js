// backend.js
const express = require("express");
const { Server } = require("ws");
const fetch = require("node-fetch"); // or axios

const app = express();
app.use(express.static("public"));

const httpServer = app.listen(3000, () =>
  console.log("Backend running on http://localhost:3000")
);

const wss = new Server({ server: httpServer });

// Helper to call media-server
async function mediaRequest(path, options = {}) {
  const res = await fetch(`http://localhost:4000${path}`, {
    headers: { "Content-Type": "application/json" },
    ...options,
    body: options.body ? JSON.stringify(options.body) : undefined,
  });
  return res.json();
}

wss.on("connection", (ws) => {
  ws.on("message", async (msg) => {
    let data = JSON.parse(msg);

    if (data.action === "join") {
      // backend doesn’t manage mediasoup state, just acknowledges
      ws.send(JSON.stringify({ action: "joined", roomId: data.roomId }));
      return;
    }

    if (data.action === "getRtpCapabilities") {
      const caps = await mediaRequest(`/rooms/${data.roomId}/rtpCapabilities`);
      ws.send(
        JSON.stringify({ action: "rtpCapabilities", rtpCapabilities: caps })
      );
    }

    if (data.action === "createTransport") {
      const params = await mediaRequest(`/rooms/${data.roomId}/transports`, {
        method: "POST",
        body: {
          direction: data.direction,
          peerId: ws._id || Date.now().toString(),
        },
      });
      ws.send(
        JSON.stringify({
          action: "transportCreated",
          direction: data.direction,
          params,
        })
      );
    }

    if (data.action === "connectTransport") {
      await mediaRequest(
        `/rooms/${data.roomId}/transports/${data.direction}/connect`,
        {
          method: "POST",
          body: { dtlsParameters: data.dtlsParameters, peerId: ws._id },
        }
      );
    }

    if (data.action === "produce") {
      const producer = await mediaRequest(`/rooms/${data.roomId}/produce`, {
        method: "POST",
        body: {
          kind: data.kind,
          rtpParameters: data.rtpParameters,
          peerId: ws._id,
        },
      });
      ws.send(JSON.stringify({ action: "produced", id: producer.id }));
    }

    if (data.action === "consume") {
      const consumer = await mediaRequest(`/rooms/${data.roomId}/consume`, {
        method: "POST",
        body: {
          producerId: data.producerId,
          rtpCapabilities: data.rtpCapabilities,
          peerId: ws._id,
        },
      });
      ws.send(JSON.stringify({ action: "consumeReady", params: consumer }));
    }
  });
});
