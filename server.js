const express = require("express");
const { Server } = require("ws");
const mediasoup = require("mediasoup");

const app = express();
app.use(express.static("public"));

const httpServer = app.listen(3000, () =>
  console.log("Server running on http://localhost:3000")
);

const wss = new Server({ server: httpServer });

let worker;
let router;
const peers = new Map();

(async () => {
  worker = await mediasoup.createWorker();
  worker.on("died", () => {
    console.error("Mediasoup worker died, exiting...");
    process.exit(1);
  });

  router = await worker.createRouter({
    mediaCodecs: [
      { kind: "audio", mimeType: "audio/opus", clockRate: 48000, channels: 2 },
    ],
  });

  console.log("Mediasoup worker + router ready");
})();

wss.on("connection", (ws) => {
  console.log("New client connected");
  peers.set(ws, { consumers: [] });

  ws.on("message", async (msg) => {
    let data;
    try {
      data = JSON.parse(msg);
    } catch {
      console.error("Invalid JSON:", msg);
      return;
    }

    const peer = peers.get(ws);
    console.log("Received:", data);

    if (data.action === "getRtpCapabilities") {
      ws.send(
        JSON.stringify({
          action: "rtpCapabilities",
          rtpCapabilities: router.rtpCapabilities,
        })
      );
    }

    if (data.action === "createTransport") {
      const transport = await router.createWebRtcTransport({
        listenIps: [{ ip: "0.0.0.0", announcedIp: "127.0.0.1" }], // replace with public IP when deploying
        enableUdp: true,
        enableTcp: true,
        preferUdp: true,
      });

      if (data.direction === "send") peer.sendTransport = transport;
      else peer.recvTransport = transport;

      ws.send(
        JSON.stringify({
          action: "transportCreated",
          direction: data.direction,
          params: {
            id: transport.id,
            iceParameters: transport.iceParameters,
            iceCandidates: transport.iceCandidates,
            dtlsParameters: transport.dtlsParameters,
          },
        })
      );
    }

    if (data.action === "connectTransport") {
      try {
        const transport =
          data.direction === "send" ? peer.sendTransport : peer.recvTransport;
        await transport.connect({ dtlsParameters: data.dtlsParameters });
        console.log(`${data.direction} transport connected`);
      } catch (err) {
        console.error("Transport connect failed:", err);
      }
    }

    if (data.action === "produce") {
      if (!peer.sendTransport) {
        console.error("No sendTransport for this peer yet");
        return;
      }
      const producer = await peer.sendTransport.produce({
        kind: data.kind,
        rtpParameters: data.rtpParameters,
      });
      peer.producer = producer;
      console.log("Producer created:", producer.id);

      ws.send(JSON.stringify({ action: "produced", id: producer.id }));

      // 🔔 Notify other peers that a new producer is available
      for (const [otherWs, otherPeer] of peers.entries()) {
        if (otherWs !== ws && otherPeer.recvTransport) {
          otherWs.send(
            JSON.stringify({
              action: "newProducer",
              producerId: producer.id,
            })
          );
        }
      }
    }

    if (data.action === "consume") {
      const { producerId, rtpCapabilities } = data;

      if (!router.canConsume({ producerId, rtpCapabilities })) {
        console.error("Client cannot consume this producer");
        return;
      }

      const consumer = await peer.recvTransport.consume({
        producerId,
        rtpCapabilities,
        paused: true,
      });

      peer.consumers.push(consumer);

      ws.send(
        JSON.stringify({
          action: "consumeReady",
          params: {
            id: consumer.id,
            producerId: consumer.producerId,
            kind: consumer.kind,
            rtpParameters: consumer.rtpParameters,
          },
        })
      );

      await consumer.resume();
      console.log("Consumer created:", consumer.id);
    }
  });

  ws.on("close", () => {
    console.log("Client disconnected");
    const peer = peers.get(ws);
    if (peer?.producer) peer.producer.close();
    if (peer?.sendTransport) peer.sendTransport.close();
    if (peer?.recvTransport) peer.recvTransport.close();
    if (peer?.consumers) peer.consumers.forEach((c) => c.close());
    peers.delete(ws);
  });
});
