const { Server } = require("socket.io");
const redis = require("../config/redis");
const providerSocket = require("./websocketService");
const logger = require("../utils/logger");
const { validSession } = require("../middleware/adminAuth");
const { antEventPayload } = require("../routes/antPublicRoutes");

// The ant client and admin connect here: the same events as the default namespace, filtered as
// their /ant REST feed is (cricket only, without Match Odds or Bookmaker2).
const ANT = "/ant";

let io;

function validEventId(value) {
  return /^\d+$/.test(String(value)) && Number(value) > 0;
}

function validMarketId(value) {
  return (
    typeof value === "string" && value.length > 0 && value.length <= 100 && /^[A-Za-z0-9._-]+$/.test(value)
  );
}

function allowedOrigins() {
  const configured = String(process.env.FRONTEND_ORIGINS || "http://localhost:5173")
    .split(",")
    .map((value) => value.trim().replace(/\/$/, ""))
    .filter(Boolean);
  return configured.includes("*") ? true : configured;
}

function adminSocketAuthorized(socket) {
  const required = process.env.INTERNAL_API_KEY;
  return (
    validSession(socket.request) ||
    (required && socket.handshake.auth?.apiKey === required) ||
    (!required && !process.env.ADMIN_PANEL_PASSWORD)
  );
}

// subscribe:event for one namespace; shape filters each payload that namespace's clients receive.
function handleEventSubscriptions(client, shape) {
  client.on("subscribe:event", async (eventId, acknowledge = () => {}) => {
    if (!validEventId(eventId)) return acknowledge({ status: "error", message: "Invalid event ID" });
    const room = `event:${eventId}`;
    await client.join(room);
    try {
      const [snapshot, score] = await Promise.all([redis.getEventSnapshot(eventId), redis.getScore(eventId)]);
      const shaped = shape(snapshot);
      const stale = Object.values(shaped).every((items) => !Array.isArray(items) || items.length === 0);
      acknowledge({
        status: "ok",
        eventId: String(eventId),
        snapshot: shaped,
        score,
        snapshotAt: new Date().toISOString(),
        stale,
      });
    } catch (error) {
      acknowledge({ status: "error", message: error.message });
    }
  });
  client.on("unsubscribe:event", (eventId) => {
    if (validEventId(eventId)) void client.leave(`event:${eventId}`);
  });
}

// The ant namespace only builds its filtered copy when an ant client is watching the event.
function emitToEvent(eventId, name, build) {
  const room = `event:${eventId}`;
  io.to(room).emit(
    name,
    build((payload) => payload),
  );
  const ant = io.of(ANT);
  if (ant.adapter.rooms.has(room)) ant.to(room).emit(name, build(antEventPayload));
}

function attachFrontendSocket(server) {
  io = new Server(server, {
    path: process.env.FRONTEND_SOCKET_PATH || "/socket.io",
    cors: { origin: allowedOrigins(), credentials: true },
  });
  io.of(ANT).on("connection", (client) => handleEventSubscriptions(client, antEventPayload));
  io.on("connection", (client) => {
    handleEventSubscriptions(client, (payload) => payload);
    client.on("subscribe:admin:market", async (marketId, acknowledge = () => {}) => {
      if (!adminSocketAuthorized(client)) return acknowledge({ status: "error", message: "Unauthorized" });
      const normalized = String(marketId || "").trim();
      if (!validMarketId(normalized)) return acknowledge({ status: "error", message: "Invalid market ID" });
      await client.join(`admin:market:${normalized}`);
      acknowledge({ status: "ok", marketId: normalized });
    });
    client.on("unsubscribe:admin:market", (marketId) => {
      const normalized = String(marketId || "").trim();
      if (validMarketId(normalized)) void client.leave(`admin:market:${normalized}`);
    });
  });
  providerSocket.setTickPublisher((eventId, payload, receivedAtMs) => {
    if (eventId == null) return;
    const data = redis.frontendEventPayload(payload);
    emitToEvent(eventId, "tick", (shape) => ({
      eventId: String(eventId),
      data: shape(data),
      receivedAt: new Date(receivedAtMs || Date.now()).toISOString(),
    }));
  });
  providerSocket.setScorePublisher((eventId, payload, receivedAtMs) => {
    if (eventId == null) return;
    emitToEvent(eventId, "score", () => ({
      eventId: String(eventId),
      data: payload,
      receivedAt: new Date(receivedAtMs || Date.now()).toISOString(),
    }));
  });
  providerSocket.setRawTickPublisher((tick, receivedAtMs) => {
    const marketId = String(tick?.mid || "").trim();
    if (!validMarketId(marketId)) return;
    io.to(`admin:market:${marketId}`).emit("raw:market", {
      type: "provider.socket.raw",
      marketId,
      timestamp: new Date(receivedAtMs || Date.now()).toISOString(),
      payload: tick,
    });
  });
  logger.info("Frontend Socket.IO attached", { path: process.env.FRONTEND_SOCKET_PATH || "/socket.io" });
  return io;
}

async function publishEventSnapshot(eventId) {
  if (!io || !validEventId(eventId)) return false;
  const snapshot = await redis.getEventSnapshot(eventId);
  emitToEvent(eventId, "tick", (shape) => ({
    eventId: String(eventId),
    data: shape(snapshot),
    receivedAt: new Date().toISOString(),
    snapshot: true,
  }));
  return true;
}

function publishEventRemoved(eventId, reason = "inactive") {
  if (!io || !validEventId(eventId)) return false;
  emitToEvent(eventId, "event:removed", () => ({
    eventId: String(eventId),
    reason,
    removedAt: new Date().toISOString(),
  }));
  return true;
}

async function closeFrontendSocket() {
  if (!io) return;
  const current = io;
  io = undefined;
  providerSocket.setTickPublisher(null);
  providerSocket.setScorePublisher(null);
  providerSocket.setRawTickPublisher(null);
  await new Promise((resolve) => current.close(resolve));
}

module.exports = { attachFrontendSocket, publishEventSnapshot, publishEventRemoved, closeFrontendSocket };
