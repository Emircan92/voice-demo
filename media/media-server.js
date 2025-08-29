const express = require("express");
const bodyParser = require("body-parser");
const { initWorker, getOrCreateRoom, getPeer, rooms } = require("./media");

const app = express();
app.use(bodyParser.json());

(async () => {
  await initWorker();
})();

// Get router RTP capabilities
app.get("/rooms/:roomId/rtpCapabilities", async (req, res) => {
  const room = await getOrCreateRoom(req.params.roomId);
  res.json(room.router.rtpCapabilities);
});

// Create transport
app.post("/rooms/:roomId/transports", async (req, res) => {
  const { direction, peerId } = req.body;
  const room = await getOrCreateRoom(req.params.roomId);

  const transport = await room.router.createWebRtcTransport({
    listenIps: [{ ip: "0.0.0.0", announcedIp: "127.0.0.1" }],
    enableUdp: true,
    enableTcp: true,
    preferUdp: true,
  });

  let peer = room.peers.get(peerId);
  if (!peer) {
    peer = { consumers: [] };
    room.peers.set(peerId, peer);
  }
  if (direction === "send") peer.sendTransport = transport;
  else peer.recvTransport = transport;

  res.json({
    id: transport.id,
    iceParameters: transport.iceParameters,
    iceCandidates: transport.iceCandidates,
    dtlsParameters: transport.dtlsParameters,
  });
});

// Connect transport
app.post("/rooms/:roomId/transports/:direction/connect", async (req, res) => {
  const { dtlsParameters, peerId } = req.body;
  const room = await getOrCreateRoom(req.params.roomId);
  const peer = room.peers.get(peerId);
  const transport =
    req.params.direction === "send" ? peer.sendTransport : peer.recvTransport;
  await transport.connect({ dtlsParameters });
  res.json({ connected: true });
});

// Produce
app.post("/rooms/:roomId/produce", async (req, res) => {
  const { kind, rtpParameters, peerId } = req.body;
  const room = await getOrCreateRoom(req.params.roomId);
  const peer = room.peers.get(peerId);

  const producer = await peer.sendTransport.produce({ kind, rtpParameters });
  peer.producer = producer;
  res.json({ id: producer.id });
});

// Consume
app.post("/rooms/:roomId/consume", async (req, res) => {
  const { producerId, rtpCapabilities, peerId } = req.body;
  const room = await getOrCreateRoom(req.params.roomId);
  const peer = room.peers.get(peerId);

  if (!room.router.canConsume({ producerId, rtpCapabilities })) {
    return res.status(400).json({ error: "Cannot consume" });
  }

  const consumer = await peer.recvTransport.consume({
    producerId,
    rtpCapabilities,
    paused: true,
  });

  peer.consumers.push(consumer);
  await consumer.resume();

  res.json({
    id: consumer.id,
    producerId: consumer.producerId,
    kind: consumer.kind,
    rtpParameters: consumer.rtpParameters,
  });
});

app.listen(4000, () => console.log("Media server running on :4000"));
