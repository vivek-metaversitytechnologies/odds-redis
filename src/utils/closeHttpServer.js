// server.close() (also called inside socket.io's io.close()) waits for every open connection to
// end. A frontend WebSocket whose client never answers the close frame (backgrounded phone tab,
// dead mobile link) stays open for ws's 30s CLOSE_TIMEOUT, holding each PM2 restart that long.
// Connections still open after a short grace period are destroyed. Sockets are tracked here
// because server.closeAllConnections() skips upgraded (WebSocket) connections.
function trackConnections(server) {
  const sockets = new Set();
  let closed = false;
  server.on("connection", (socket) => {
    sockets.add(socket);
    socket.once("close", () => sockets.delete(socket));
  });
  server.once("close", () => {
    closed = true;
  });
  // Start before io.close(): it resolves only once the HTTP server has fully closed.
  return (graceMs = 5000) =>
    new Promise((resolve) => {
      if (closed) return resolve();
      const timer = setTimeout(() => sockets.forEach((socket) => socket.destroy()), graceMs);
      timer.unref();
      server.once("close", () => {
        clearTimeout(timer);
        resolve();
      });
      if (server.listening) server.close();
    });
}

module.exports = { trackConnections };
