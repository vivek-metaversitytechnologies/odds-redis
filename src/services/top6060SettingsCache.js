// A client site's backend (top6060 first) caches each market's limits in its own Redis as
// `matchsettings:<eventId>:<marketId>` and reads max bet from there, not from its database.
// Match Odds max bet changes are copied into that cache with the mirror's floor. Only keys the
// backend already created are changed; their other fields and TTL are kept. top6060's backend
// Redis is the one below; an extra database's is named in MIRROR_SETTINGS_REDIS_URLS as
// `<database>=<url>`, comma-separated. A database without one skips this cache.
const { createClient } = require("redis");
const logger = require("../utils/logger");
const { MIRROR_MIN_MAX_BET } = require("../utils/marketLimits");
const mirrorDb = require("../config/mirrorDb");

const TOP6060_REDIS_URL =
  "redis://default:J8IlyWVg6tL7IIQP876173vX9VPxRn5p@mutual-brown-frame-35964.db.redis.io:14000";

// Per mirror target ("MIRROR_DB" or a database name): { client, connecting }.
const clients = new Map();

function settingsRedisUrl(prefix) {
  if (prefix === "MIRROR_DB") return TOP6060_REDIS_URL;
  for (const pair of String(process.env.MIRROR_SETTINGS_REDIS_URLS || "").split(",")) {
    const at = pair.indexOf("=");
    if (at > 0 && pair.slice(0, at).trim() === prefix) return pair.slice(at + 1).trim();
  }
  return null;
}

async function getClient(prefix = "MIRROR_DB") {
  const entry = clients.get(prefix) || {};
  clients.set(prefix, entry);
  if (entry.client?.isOpen) return entry.client;
  if (entry.connecting) return entry.connecting;
  // Only a process that mirrors to this client (prod) may touch its live cache; local runs never do.
  if (!mirrorDb.mirrorTargets().includes(prefix)) return null;
  const url = settingsRedisUrl(prefix);
  if (!url) return null;
  const client = createClient({
    url,
    socket: { connectTimeout: Number(process.env.REDIS_TIMEOUT_MS || 15000) },
  });
  entry.client = client;
  client.on("error", (error) =>
    logger.error("[ClientSettingsRedis] client error", { prefix, error: error.message }),
  );
  entry.connecting = client
    .connect()
    .then(() => client)
    .catch((error) => {
      logger.error("[ClientSettingsRedis] connection failed", { prefix, error: error.message });
      entry.client = undefined;
      return null;
    })
    .finally(() => {
      entry.connecting = undefined;
    });
  return entry.connecting;
}

// Returns the new max bet when the key was changed, otherwise null.
async function floorMatchOdds(eventId, marketId, maxBet, prefix = "MIRROR_DB") {
  const redis = await getClient(prefix);
  if (!redis) return null;
  const key = `matchsettings:${eventId}:${marketId}`;
  const raw = await redis.get(key);
  if (!raw) return null;
  const settings = JSON.parse(raw);
  const floored = Math.max(Number(maxBet), MIRROR_MIN_MAX_BET);
  if (settings.type !== "market" || Number(settings.maxBet) === floored) return null;
  await redis.set(key, JSON.stringify({ ...settings, maxBet: floored }), { KEEPTTL: true });
  return floored;
}

// Floors the cached value in every client backend's Redis; a failure is logged per client.
function floorMatchOddsEverywhere(eventId, marketId, maxBet) {
  return Promise.all(
    mirrorDb.mirrorTargets().map((prefix) =>
      floorMatchOdds(eventId, marketId, maxBet, prefix).catch((error) =>
        logger.error("[ClientSettingsRedis] match settings update failed", {
          prefix,
          eventId,
          marketId,
          error: error.message,
        }),
      ),
    ),
  );
}

async function closeTop6060Cache() {
  const open = [...clients.values()].map((entry) => entry.client).filter((client) => client?.isOpen);
  clients.clear();
  await Promise.allSettled(open.map((client) => client.quit()));
}

module.exports = {
  getClient,
  floorMatchOdds,
  floorMatchOddsEverywhere,
  closeTop6060Cache,
  __testing__: {
    settingsRedisUrl,
    setClient(value, prefix = "MIRROR_DB") {
      clients.set(prefix, { client: value });
    },
  },
};
