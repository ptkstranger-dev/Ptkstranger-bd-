const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const path = require("path");

const app = express();
const server = http.createServer(app);
const io = new Server(server);

app.use(express.static(path.join(__dirname, "public")));

const waitingQueues = new Map();
const partnerMap = new Map();
const userAreaMap = new Map();

function getQueue(area) {
  if (!waitingQueues.has(area)) {
    waitingQueues.set(area, []);
  }
  return waitingQueues.get(area);
}

function removeFromQueues(socketId) {
  for (const [area, queue] of waitingQueues.entries()) {
    const idx = queue.indexOf(socketId);
    if (idx !== -1) {
      queue.splice(idx, 1);
    }
    if (queue.length === 0) {
      waitingQueues.delete(area);
    }
  }
}

function findMatch(socketId, preferredArea) {
  removeFromQueues(socketId);

  const areasToCheck =
    preferredArea && preferredArea !== "ANY"
      ? [preferredArea, "ANY"]
      : ["ANY"];

  for (const area of areasToCheck) {
    const queue = getQueue(area);
    while (queue.length > 0) {
      const candidateId = queue.shift();
      if (candidateId === socketId) continue;

      const candidateSocket = io.sockets.sockets.get(candidateId);
      if (!candidateSocket) continue;

      partnerMap.set(socketId, candidateId);
      partnerMap.set(candidateId, socketId);

      io.to(socketId).emit("matched", { area: preferredArea || "ANY" });
      io.to(candidateId).emit("matched", {
        area: userAreaMap.get(candidateId) || "ANY"
      });
      return true;
    }
  }

  const queueKey = preferredArea || "ANY";
  const queue = getQueue(queueKey);
  if (!queue.includes(socketId)) {
    queue.push(socketId);
  }
  io.to(socketId).emit("waiting");
  return false;
}

function disconnectPartner(socketId, reason = "partner_left") {
  const partnerId = partnerMap.get(socketId);
  if (partnerId) {
    partnerMap.delete(partnerId);
    partnerMap.delete(socketId);
    io.to(partnerId).emit("partner_disconnected", { reason });
  }
}

io.on("connection", (socket) => {
  userAreaMap.set(socket.id, "ANY");

  socket.on("find_match", ({ area } = {}) => {
    disconnectPartner(socket.id, "skipped");
    const cleanArea = area || "ANY";
    userAreaMap.set(socket.id, cleanArea);
    findMatch(socket.id, cleanArea);
  });

  socket.on("chat_message", (text) => {
    if (typeof text !== "string") return;
    const trimmed = text.trim().slice(0, 500);
    if (!trimmed) return;

    const partnerId = partnerMap.get(socket.id);
    if (partnerId) {
      io.to(partnerId).emit("chat_message", {
        text: trimmed,
        time: Date.now()
      });
    }
  });

  socket.on("typing", (isTyping) => {
    const partnerId = partnerMap.get(socket.id);
    if (partnerId) {
      io.to(partnerId).emit("typing", Boolean(isTyping));
    }
  });

  socket.on("skip", () => {
    disconnectPartner(socket.id, "skipped");
    const area = userAreaMap.get(socket.id) || "ANY";
    findMatch(socket.id, area);
  });

  socket.on("report_partner", () => {
    const partnerId = partnerMap.get(socket.id);
    console.log(`[REPORT] ${socket.id} reported ${partnerId || "unknown"}`);
    disconnectPartner(socket.id, "reported");
    const area = userAreaMap.get(socket.id) || "ANY";
    findMatch(socket.id, area);
  });

  socket.on("disconnect", () => {
    removeFromQueues(socket.id);
    disconnectPartner(socket.id, "disconnected");
    partnerMap.delete(socket.id);
    userAreaMap.delete(socket.id);
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`ptkstranger.bd server running on port ${PORT}`);
});
