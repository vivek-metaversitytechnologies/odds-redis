// Public feed for the ant client and admin, whose database is testant: the /betfair_api paths they
// used on oddsapi.247idhub.com, limited to what testant holds (cricket only, without Match Odds or
// Bookmaker2). Mounted at /ant, so their VITE_ODDS_API is https://<public api host>/ant.
const express = require("express");
const redis = require("../config/redis");
const redisController = require("../controllers/redisController");

const CRICKET = 4;
const isMatchOdds = (name) =>
  String(name ?? "")
    .trim()
    .toLowerCase() === "match odds";
const isBookmaker2 = (id) => /-BM2$/i.test(String(id ?? ""));

// An event of another sport comes back empty, as an unknown event does.
function antEventPayload(payload) {
  const items = Object.values(payload).filter(Array.isArray).flat();
  const sport = items.find((item) => item?.sportId != null)?.sportId;
  const empty = Object.fromEntries(Object.keys(payload).map((group) => [group, []]));
  if (sport != null && Number(sport) !== CRICKET) return empty;
  return {
    ...payload,
    Odds: (payload.Odds || []).filter(
      (market) => !isMatchOdds(market.Name) && !isBookmaker2(market.marketId),
    ),
    Bookmaker: (payload.Bookmaker || []).filter((row) => !isBookmaker2(row.mid)),
  };
}

// List prices come from Match Odds, which ant does not offer: zeroed, as oddsapi returned them.
function antMatch({ marketId: _marketId, ...match }) {
  return { ...match, team1Back: 0, team1Lay: 0, team2Back: 0, team2Lay: 0, drawBack: 0, drawLay: 0 };
}

function ok(res, data) {
  res.set("Cache-Control", "no-store");
  res.json({ status: true, message: "Data Fetch Successfully", data });
}

async function cricketMatches(res) {
  const data = await redisController.loadActiveMatches(CRICKET, {});
  if (data === null) {
    res.status(503).json({ status: false, message: "Active-match data is not available in Redis", data: [] });
    return null;
  }
  return data.map(antMatch);
}

const router = express.Router();

router.get("/betfair_api/fancy/score/:eventId", redisController.eventScore);

router.get(["/betfair_api/fancy/sap/:eventId", "/betfair_api/fancy/:eventId"], async (req, res, next) => {
  try {
    const eventId = String(req.params.eventId || "").trim();
    if (!/^\d+$/.test(eventId) || Number(eventId) <= 0) {
      return res.status(400).json({ status: "error", message: "A positive numeric event ID is required" });
    }
    res.set("Cache-Control", "no-store");
    res.json(antEventPayload(await redis.getEventSnapshot(eventId)));
  } catch (error) {
    next(error);
  }
});

router.get(
  ["/betfair_api/active_match/v5/:sportId", "/betfair_api/active_match/:sportId"],
  async (req, res, next) => {
    try {
      if (!/^\d+$/.test(req.params.sportId) || Number(req.params.sportId) <= 0) {
        return res
          .status(400)
          .json({ status: false, message: "A positive numeric sport ID is required", data: [] });
      }
      if (Number(req.params.sportId) !== CRICKET) return ok(res, []);
      const matches = await cricketMatches(res);
      if (matches) ok(res, matches);
    } catch (error) {
      next(error);
    }
  },
);

// In-play matches grouped by sport, as oddsapi's /active_match returned them.
router.get("/betfair_api/active_match", async (req, res, next) => {
  try {
    const matches = await cricketMatches(res);
    if (!matches) return;
    const inPlay = matches.filter((match) => match.inPlay);
    ok(res, inPlay.length ? [{ sportid: CRICKET, name: "Cricket", matchList: inPlay }] : []);
  } catch (error) {
    next(error);
  }
});

// The caller's address, which the frontends attach to bets. nginx sets X-Real-IP from the
// connection; X-Forwarded-For's first entry can be supplied by the client, so it only comes second.
router.get("/betfair_api/my-ip", (req, res) => {
  const forwarded = String(req.headers["x-forwarded-for"] || "")
    .split(",")[0]
    .trim();
  const ip = String(req.headers["x-real-ip"] || "") || forwarded || req.socket.remoteAddress || "";
  res.set("Cache-Control", "no-store");
  res.json({ ip: ip.replace(/^::ffff:/, "") });
});

module.exports = { router, antEventPayload, antMatch };
