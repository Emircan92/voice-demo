import * as mediasoupClient from "https://esm.sh/mediasoup-client";

let device, ws, sendTransport, recvTransport;
let isMuted = false;
let myProducerId = null;

function log(msg) {
  console.log(msg);
  const el = document.getElementById("log");
  el.textContent += msg + "\n";
}

document.getElementById("joinBtn").onclick = join;
document.getElementById("muteBtn").onclick = toggleMute;

async function join() {
  const roomId = document.getElementById("roomInput").value || "default";
  const config = await fetch("/config.json").then((r) => r.json());
  ws = new WebSocket(config.signalingUrl);

  ws.onopen = () => {
    log("Connected to signaling server");
    ws.send(JSON.stringify({ action: "join", roomId }));
  };

  ws.onmessage = async (event) => {
    const data = JSON.parse(event.data);
    log("Received: " + JSON.stringify(data));

    if (data.action === "joined") {
      log(`Joined room ${data.roomId}`);
      ws.send(JSON.stringify({ action: "getRtpCapabilities" }));
    }

    if (data.action === "rtpCapabilities") {
      device = new mediasoupClient.Device();
      await device.load({ routerRtpCapabilities: data.rtpCapabilities });
      log("Device loaded 🎉");

      ws.send(JSON.stringify({ action: "createTransport", direction: "send" }));
    }

    if (data.action === "transportCreated" && data.direction === "send") {
      const params = data.params;
      sendTransport = device.createSendTransport(params);

      sendTransport.on("connect", ({ dtlsParameters }, callback) => {
        ws.send(
          JSON.stringify({
            action: "connectTransport",
            direction: "send",
            dtlsParameters,
          })
        );
        callback();
      });

      sendTransport.on("produce", ({ kind, rtpParameters }, callback) => {
        ws.send(JSON.stringify({ action: "produce", kind, rtpParameters }));
        callback({ id: "placeholder" });
      });

      const stream = await navigator.mediaDevices.getUserMedia({
        audio: true,
      });
      const track = stream.getAudioTracks()[0];
      await sendTransport.produce({ track });

      ws.send(JSON.stringify({ action: "createTransport", direction: "recv" }));
    }

    if (data.action === "transportCreated" && data.direction === "recv") {
      const params = data.params;
      recvTransport = device.createRecvTransport(params);

      recvTransport.on("connect", ({ dtlsParameters }, callback) => {
        ws.send(
          JSON.stringify({
            action: "connectTransport",
            direction: "recv",
            dtlsParameters,
          })
        );
        callback();
      });

      log("Recv transport created ✅");
    }

    if (data.action === "produced") {
      if (data.action === "produced") {
        myProducerId = data.id;

        // Add myself to participants list
        const container = document.createElement("div");
        container.className = "participant";
        container.id = `participant-${myProducerId}`;

        const label = document.createElement("span");
        label.textContent = "You";
        container.appendChild(label);

        const indicator = document.createElement("span");
        indicator.className = "mute-indicator";
        indicator.textContent = isMuted ? " 🔇" : " 🎤";
        container.appendChild(indicator);

        document.getElementById("participants").appendChild(container);

        log("Added myself to participants list");
      }
    }

    if (data.action === "newProducer") {
      const producerId = data.producerId;
      ws.send(
        JSON.stringify({
          action: "consume",
          producerId,
          rtpCapabilities: device.rtpCapabilities,
        })
      );
    }

    if (data.action === "existingProducers") {
      if (!device) {
        log("Device not ready yet, skipping existing producers");
        return;
      }
      for (const producerId of data.producers) {
        log("Requesting to consume existing producer " + producerId);
        ws.send(
          JSON.stringify({
            action: "consume",
            producerId,
            rtpCapabilities: device.rtpCapabilities,
          })
        );
      }
    }

    if (data.action === "consumeReady") {
      const consumer = await recvTransport.consume(data.params);
      const producerId = data.params.producerId;

      // Create participant container
      const container = document.createElement("div");
      container.className = "participant";
      container.id = `participant-${producerId}`;

      // Label
      const label = document.createElement("span");
      label.textContent = `Peer ${producerId.slice(0, 6)}`;
      container.appendChild(label);

      // Mute indicator
      const indicator = document.createElement("span");
      indicator.className = "mute-indicator";
      indicator.textContent = " 🎤";
      container.appendChild(indicator);

      // Hidden audio element
      const audio = document.createElement("audio");
      audio.hidden = true;
      audio.controls = false;
      audio.srcObject = new MediaStream([consumer.track]);
      audio.autoplay = true;
      audio.dataset.producerId = producerId;
      container.appendChild(audio);

      document.getElementById("participants").appendChild(container);
      log("Consuming remote audio 🎧 from " + producerId);
    }

    if (data.action === "producerClosed") {
      const { producerId } = data;
      const container = document.getElementById(`participant-${producerId}`);
      if (container) {
        container.remove();
        log("Removed participant for producer " + producerId);
      }
    }

    if (data.action === "muted") {
      if (myProducerId) {
        const el = document.querySelector(
          `#participant-${myProducerId} .mute-indicator`
        );
        if (el) el.textContent = " 🔇";
      }
      log("Server confirmed: muted");
    }
    if (data.action === "unmuted") {
      if (myProducerId) {
        const el = document.querySelector(
          `#participant-${myProducerId} .mute-indicator`
        );
        if (el) el.textContent = " 🎤";
      }
      log("Server confirmed: unmuted");
    }

    if (data.action === "peerMuted") {
      const el = document.querySelector(
        `#participant-${data.producerId} .mute-indicator`
      );
      if (el) el.textContent = " 🔇";
      log("Peer muted: " + data.producerId);
    }

    if (data.action === "peerUnmuted") {
      const el = document.querySelector(
        `#participant-${data.producerId} .mute-indicator`
      );
      if (el) el.textContent = " 🎤";
      log("Peer unmuted: " + data.producerId);
    }
  };
}

function toggleMute() {
  if (!ws || ws.readyState !== WebSocket.OPEN) return log("Not connected");
  if (isMuted) {
    ws.send(JSON.stringify({ action: "unmute" }));
    isMuted = false;
    document.getElementById("muteBtn").textContent = "Mute";
    muteBtn.classList.remove("muted");
  } else {
    ws.send(JSON.stringify({ action: "mute" }));
    isMuted = true;
    document.getElementById("muteBtn").textContent = "Unmute";
    muteBtn.classList.add("muted");
  }
}
