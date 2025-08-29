// media.js
const mediasoup = require("mediasoup");

let worker;
const rooms = new Map(); // roomId -> { router, peers }

async function initWorker() {
  if (worker) return worker;
  worker = await mediasoup.createWorker();
  worker.on("died", () => {
    console.error("Mediasoup worker died, exiting...");
    process.exit(1);
  });
  console.log("Mediasoup worker ready");
  return worker;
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
    console.log(`Created new room ${roomId}`);
  }
  return room;
}

function getPeer(roomId, peerId) {
  const room = rooms.get(roomId);
  if (!room) return null;
  return room.peers.get(peerId);
}

module.exports = {
  initWorker,
  getOrCreateRoom,
  getPeer,
  rooms,
};
