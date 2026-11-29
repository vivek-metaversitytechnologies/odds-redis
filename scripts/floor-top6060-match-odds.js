// One-time fix for the top6060 backend's Redis cache: raises every cached Match Odds max bet
// below the mirror's floor to it. Dry run by default; pass --apply to write.
// Run on the prod box (needs MIRROR_DB_ENABLED): node scripts/floor-top6060-match-odds.js [--apply]
require("dotenv").config({ quiet: true });
const db = require("../src/config/sourceDb");
const cache = require("../src/services/top6060SettingsCache");
const { MIRROR_MIN_MAX_BET, isMirrorMatchOdds } = require("../src/utils/marketLimits");

async function main(apply) {
  const redis = await cache.getClient();
  if (!redis) throw new Error("top6060 Redis unreachable, or the mirror is not enabled in .env");
  const low = [];
  for await (const keys of redis.scanIterator({ MATCH: "matchsettings:*", COUNT: 1000 })) {
    const batch = Array.isArray(keys) ? keys : [keys];
    if (!batch.length) continue;
    const values = await redis.mGet(batch);
    values.forEach((raw, index) => {
      const settings = raw ? JSON.parse(raw) : null;
      if (settings?.type === "market" && Number(settings.maxBet) < MIRROR_MIN_MAX_BET) {
        const [, eventId, marketId] = batch[index].split(":");
        low.push({ eventId, marketId, maxBet: Number(settings.maxBet) });
      }
    });
  }
  const names = new Map();
  for (let index = 0; index < low.length; index += 500) {
    const ids = low.slice(index, index + 500).map((row) => row.marketId);
    const [rows] = await db
      .getSourcePool()
      .query("SELECT marketid,marketname FROM t_market WHERE marketid IN (?)", [ids]);
    for (const row of rows) names.set(String(row.marketid), row.marketname);
  }
  const targets = low.filter((row) => isMirrorMatchOdds(names.get(row.marketId), row.marketId));
  let changed = 0;
  if (apply) {
    for (const row of targets)
      if (await cache.floorMatchOdds(row.eventId, row.marketId, row.maxBet)) changed += 1;
  }
  console.log({
    lowMarketKeys: low.length,
    matchOdds: targets.length,
    notMatchOdds: low.length - targets.length,
    changed,
    mode: apply ? "applied" : "dry run (pass --apply to write)",
    sample: targets.slice(0, 5),
  });
}

main(process.argv.includes("--apply"))
  .catch((error) => {
    console.error(error.message);
    process.exitCode = 1;
  })
  .finally(async () => {
    await cache.closeTop6060Cache();
    await db.closeSourceDb();
  });
