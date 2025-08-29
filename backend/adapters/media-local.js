const mediasoup = require("mediasoup");

let worker;
const rooms = new Map(); // roomId -> { router, peers: Map(ws -> peerObj) }

async function init() {
  worker = await mediasoup.createWorker();
  worker.on("died", () => {
    console.error("Mediasoup worker died, exiting...");
    process.exit(1);
  });
  console.log("Mediasoup worker ready");
}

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
    console.log(`Created room ${roomId}`);
  }
  return room;
}

function getPeer(ws) {
  for (const room of rooms.values()) {
    if (room.peers.has(ws)) {
      return { room, peer: room.peers.get(ws) };
    }
  }
  return null;
}

async function handleMessage(ws, data) {
  if (data.action === "join") {
    const { roomId } = data;
    const room = await getOrCreateRoom(roomId);
    room.peers.set(ws, { roomId, consumers: [] });
    ws.send(JSON.stringify({ action: "joined", roomId }));
    return;
  }

  const ref = getPeer(ws);
  if (!ref) return console.error("Peer not found");
  const { room, peer } = ref;
  const router = room.router;

  // 👉 implement all the existing mediasoup logic here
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
      listenIps: [
        {
          ip: "0.0.0.0",
          announcedIp: process.env.PUBLIC_IP || "104.248.20.6",
        },
      ],
      enableUdp: true,
      enableTcp: true,
      preferUdp: true,
      webRtcServerOptions: {
        iceServers: [
          { urls: "stun:104.248.20.6:3478" },
          {
            urls: "turn:104.248.20.6:3478",
            username: "testuser",
            credential: "testpassword",
          },
        ],
      },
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

    if (data.direction === "recv") {
      const existing = [];
      for (const [otherWs, otherPeer] of room.peers.entries()) {
        if (otherWs !== ws && otherPeer.producer)
          existing.push(otherPeer.producer.id);
      }
      if (existing.length) {
        ws.send(
          JSON.stringify({ action: "existingProducers", producers: existing })
        );
      }
    }
  }

  if (data.action === "connectTransport") {
    const transport =
      data.direction === "send" ? peer.sendTransport : peer.recvTransport;
    await transport.connect({ dtlsParameters: data.dtlsParameters });
  }

  if (data.action === "produce") {
    const producer = await peer.sendTransport.produce({
      kind: data.kind,
      rtpParameters: data.rtpParameters,
    });
    peer.producer = producer;
    ws.send(JSON.stringify({ action: "produced", id: producer.id }));

    for (const [otherWs, otherPeer] of room.peers.entries()) {
      if (otherWs !== ws && otherPeer.recvTransport) {
        otherWs.send(
          JSON.stringify({ action: "newProducer", producerId: producer.id })
        );
      }
    }
  }

  if (data.action === "consume") {
    const { producerId, rtpCapabilities } = data;
    if (!router.canConsume({ producerId, rtpCapabilities })) return;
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
  }

  if (data.action === "mute" && peer.producer) {
    await peer.producer.pause();
    ws.send(JSON.stringify({ action: "muted" }));
    for (const [otherWs] of room.peers.entries()) {
      if (otherWs !== ws)
        otherWs.send(
          JSON.stringify({ action: "peerMuted", producerId: peer.producer.id })
        );
    }
  }

  if (data.action === "unmute" && peer.producer) {
    await peer.producer.resume();
    ws.send(JSON.stringify({ action: "unmuted" }));
    for (const [otherWs] of room.peers.entries()) {
      if (otherWs !== ws)
        otherWs.send(
          JSON.stringify({
            action: "peerUnmuted",
            producerId: peer.producer.id,
          })
        );
    }
  }
}

async function cleanupPeer(ws) {
  for (const [roomId, room] of rooms.entries()) {
    const peer = room.peers.get(ws);
    if (peer) {
      if (peer.producer) {
        for (const [otherWs] of room.peers.entries()) {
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
      if (peer.sendTransport) peer.sendTransport.close();
      if (peer.recvTransport) peer.recvTransport.close();
      if (peer.consumers) peer.consumers.forEach((c) => c.close());
      room.peers.delete(ws);
      if (room.peers.size === 0) rooms.delete(roomId);
    }
  }
}

module.exports = { init, handleMessage, cleanupPeer };
