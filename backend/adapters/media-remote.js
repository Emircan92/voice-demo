const fetch = require("node-fetch");
const MEDIA_URL = process.env.MEDIA_URL || "http://localhost:4000";

async function init() {
  return true;
}

async function handleMessage(ws, data) {
  // 🚨 Instead of local mediasoup logic, just POST to the remote media server
  const res = await fetch(`${MEDIA_URL}/ws-proxy`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ clientId: ws._socket.remoteAddress, data }),
  });

  const reply = await res.json();
  if (reply) ws.send(JSON.stringify(reply));
}

async function cleanupPeer(ws) {
  await fetch(`${MEDIA_URL}/peers/cleanup`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ clientId: ws._socket.remoteAddress }),
  });
}

module.exports = { init, handleMessage, cleanupPeer };
