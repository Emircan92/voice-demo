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
const rooms = new Map(); // roomId -> { router, peers: Map(ws -> peerObj) }

(async () => {
  worker = await mediasoup.createWorker();
  worker.on("died", () => {
    console.error("Mediasoup worker died, exiting...");
    process.exit(1);
  });

  console.log("Mediasoup worker ready");
})();

async function getOrCreateRoom(roomId) {
  let room = rooms.get(roomId);
  if (!room) {
    const router = await worker.createRouter({
      mediaCodecs: [
        {
          kind: "audio",
          mimeType: "audio/opus",
          clockRate: 48000,
          channels: 2,
        },
      ],
    });
    room = { router, peers: new Map() };
    rooms.set(roomId, room);
    console.log(`Created new room ${roomId}`);
  }
  return room;
}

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

    if (data.action === "join") {
      const { roomId } = data;

      // 1. Clean up from any old room this socket was part of
      for (const [oldRoomId, room] of rooms.entries()) {
        const oldPeer = room.peers.get(ws);
        if (oldPeer) {
          if (oldPeer.producer) oldPeer.producer.close();
          if (oldPeer.sendTransport) oldPeer.sendTransport.close();
          if (oldPeer.recvTransport) oldPeer.recvTransport.close();
          if (oldPeer.consumers) oldPeer.consumers.forEach((c) => c.close());

          room.peers.delete(ws);
          if (room.peers.size === 0) {
            rooms.delete(oldRoomId);
            console.log(`Room ${oldRoomId} deleted`);
          }
          console.log(`Peer cleaned up from ${oldRoomId}`);
        }
      }

      // 2. Create / get the new room
      const room = await getOrCreateRoom(roomId);

      // 3. Register new peer state for this ws in that room
      const newPeer = { roomId, consumers: [] };
      room.peers.set(ws, newPeer);

      // 4. Acknowledge
      ws.send(JSON.stringify({ action: "joined", roomId }));
      return;
    }

    // look up peer + room
    const peer = [...rooms.values()].map((r) => r.peers.get(ws)).find(Boolean);
    if (!peer) {
      console.error("Peer not found in any room");
      return;
    }
    const room = rooms.get(peer.roomId);
    const router = room.router;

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
        listenIps: [{ ip: "0.0.0.0", announcedIp: "127.0.0.1" }],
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

      // 🔑 After recv transport is created, send existing producers
      if (data.direction === "recv") {
        const existingProducers = [];
        for (const [otherWs, otherPeer] of room.peers.entries()) {
          if (otherWs !== ws && otherPeer.producer) {
            existingProducers.push(otherPeer.producer.id);
          }
        }
        if (existingProducers.length > 0) {
          ws.send(
            JSON.stringify({
              action: "existingProducers",
              producers: existingProducers,
            })
          );
        }
      }
    }

    if (data.action === "connectTransport") {
      const transport =
        data.direction === "send" ? peer.sendTransport : peer.recvTransport;
      await transport.connect({ dtlsParameters: data.dtlsParameters });
      console.log(`${data.direction} transport connected`);
    }

    if (data.action === "produce") {
      const producer = await peer.sendTransport.produce({
        kind: data.kind,
        rtpParameters: data.rtpParameters,
      });
      peer.producer = producer;
      console.log("Producer created:", producer.id);

      ws.send(JSON.stringify({ action: "produced", id: producer.id }));

      // notify others in the same room
      for (const [otherWs, otherPeer] of room.peers.entries()) {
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

    if (data.action === "mute") {
      if (peer.producer) {
        await peer.producer.pause();
        console.log("Producer muted:", peer.producer.id);

        // Acknowledge to self
        ws.send(JSON.stringify({ action: "muted" }));

        // 🔔 Broadcast to others in room
        for (const [otherWs] of room.peers.entries()) {
          if (otherWs !== ws) {
            otherWs.send(
              JSON.stringify({
                action: "peerMuted",
                producerId: peer.producer.id,
              })
            );
          }
        }
      }
    }

    if (data.action === "unmute") {
      if (peer.producer) {
        await peer.producer.resume();
        console.log("Producer unmuted:", peer.producer.id);

        // Acknowledge to self
        ws.send(JSON.stringify({ action: "unmuted" }));

        // 🔔 Broadcast to others in room
        for (const [otherWs] of room.peers.entries()) {
          if (otherWs !== ws) {
            otherWs.send(
              JSON.stringify({
                action: "peerUnmuted",
                producerId: peer.producer.id,
              })
            );
          }
        }
      }
    }
  });

  ws.on("close", () => {
    console.log("Client disconnected");
    for (const [roomId, room] of rooms.entries()) {
      const peer = room.peers.get(ws);
      if (peer) {
        // 🔔 If this peer had a producer, notify others
        if (peer.producer) {
          for (const [otherWs, otherPeer] of room.peers.entries()) {
            if (otherWs !== ws) {
              otherWs.send(
                JSON.stringify({
                  action: "producerClosed",
                  producerId: peer.producer.id,
                })
              );
            }
          }
          peer.producer.close();
        }

        if (peer?.sendTransport) peer.sendTransport.close();
        if (peer?.recvTransport) peer.recvTransport.close();
        if (peer?.consumers) peer.consumers.forEach((c) => c.close());

        room.peers.delete(ws);
        if (room.peers.size === 0) {
          rooms.delete(roomId);
          console.log(`Room ${roomId} deleted`);
        }
      }
    }
  });
});
