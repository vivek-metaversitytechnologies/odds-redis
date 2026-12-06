function limitNumber(value) {
  if (!["number", "string"].includes(typeof value) || String(value).trim() === "") return null;
  const number = Number(value);
  return Number.isFinite(number) && number >= 0 ? number : null;
}

// Only the provider's max stake (`mas`) is applied. minbet is a fixed business rule: it is set to
// 100 when discovery creates the market and is never changed by the settings API or the room.
function providerLimits(settings) {
  const max = limitNumber(settings?.mas);
  return max === null ? {} : { providerMaxBet: max };
}

// No client site (unicric on the primary DB, top6060 and the other mirrors) shows a Match Odds max
// stake below this; higher provider values and every other market type pass through unchanged.
const MIRROR_MIN_MAX_BET = 10000;

// JS form of the statement's condition below.
function isMirrorMatchOdds(marketName, marketId) {
  return (
    String(marketName || "")
      .trim()
      .toLowerCase() === "match odds" && !/-BM2$/i.test(String(marketId || ""))
  );
}

async function persistLimits(connection, rows, fancy = false) {
  const supplied = rows.filter((row) => row.providerMaxBet != null);
  if (!supplied.length) return;
  const table = fancy ? "t_matchfancy" : "t_market";
  const id = fancy ? "fancyid" : "marketid";
  const selects = supplied.map(() => "SELECT ? AS marketid, ? AS eventid, ? AS maxbet").join(" UNION ALL ");
  const sql = (value) =>
    `UPDATE ${table} AS target JOIN (${selects}) AS limits_update
       ON target.${id}=limits_update.marketid AND target.eventid=limits_update.eventid
     SET target.maxbet=${value}`;
  const params = supplied.flatMap((row) => [row.marketId, row.eventId, row.providerMaxBet]);
  if (fancy) return connection.query(sql("limits_update.maxbet"), params);
  // Every database gets the same statement through the wrapped connection.
  return connection.query(
    sql(
      // A Bookmaker2 clone (`-BM2`) can carry the Match Odds name but is a bookmaker market.
      `IF(LOWER(target.marketname)='match odds' AND target.marketid NOT LIKE '%-BM2',` +
        `GREATEST(limits_update.maxbet,${MIRROR_MIN_MAX_BET}),limits_update.maxbet)`,
    ),
    params,
  );
}

// The max stake a market keeps for the provider's value.
function storedMaxBet(marketName, marketId, providerMaxBet) {
  return isMirrorMatchOdds(marketName, marketId) ? Math.max(providerMaxBet, MIRROR_MIN_MAX_BET) : providerMaxBet;
}

module.exports = { MIRROR_MIN_MAX_BET, isMirrorMatchOdds, storedMaxBet, providerLimits, persistLimits };
