// The top6060 site's backend caches each market's limits in its own Redis as
// `matchsettings:<eventId>:<marketId>` and reads max bet from there, not from the top6060
// database. Match Odds max bet changes are copied into that cache with the mirror's floor.
// Only keys the backend already created are changed; their other fields and TTL are kept.
const { createClient } = require("redis");
const logger = require("../utils/logger");
const { MIRROR_MIN_MAX_BET } = require("../utils/marketLimits");
const { mirrorEnabled } = require("../config/mirrorDb");

const TOP6060_REDIS_URL =
  "redis://default:J8IlyWVg6tL7IIQP876173vX9VPxRn5p@mutual-brown-frame-35964.db.redis.io:14000";

let client;
let connecting;

async function getClient() {
  if (client?.isOpen) return client;
  if (connecting) return connecting;
  // Only a process that mirrors to top6060 (prod) may touch its live cache; local runs never do.
  if (!mirrorEnabled()) return null;
  client = createClient({
    url: TOP6060_REDIS_URL,
    socket: { connectTimeout: Number(process.env.REDIS_TIMEOUT_MS || 15000) },
  });
  client.on("error", (error) => logger.error("[Top6060Redis] client error", { error: error.message }));
  connecting = client
    .connect()
    .then(() => client)
    .catch((error) => {
      logger.error("[Top6060Redis] connection failed", { error: error.message });
      client = undefined;
      return null;
    })
    .finally(() => {
      connecting = undefined;
    });
  return connecting;
}

// Returns the new max bet when the key was changed, otherwise null.
async function floorMatchOdds(eventId, marketId, maxBet) {
  const redis = await getClient();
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

async function closeTop6060Cache() {
  if (client?.isOpen) await client.quit();
  client = undefined;
}

module.exports = {
  getClient,
  floorMatchOdds,
  closeTop6060Cache,
  __testing__: {
    setClient(value) {
      client = value;
    },
  },
};
