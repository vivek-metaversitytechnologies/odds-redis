require("dotenv").config();
const { createApp } = require("./app");
const { closeSourceDb } = require("./config/sourceDb");
const { startMirrorWorker, closeMirror } = require("./config/mirrorDb");
const { closeRedis } = require("./config/redis");
const { fetchActiveMarkets, startMarketSync, syncMarketSubscriptions } = require("./cron/marketSync");
const { startCompetitionSync, syncCompetitions } = require("./cron/competitionSync");
const { startEventSync, syncEvents } = require("./cron/eventSync");
const { startMarketDiscoverySync } = require("./cron/marketDiscoverySync");
const { startResultSync, syncResults, handleSocketGameOver } = require("./cron/resultSync");
const resultRecall = require("./services/resultRecall");
const { startCasinoResultChase, stopCasinoResultChase } = require("./cron/casinoResultChaser");
const { startClosedFancyChase, stopClosedFancyChase } = require("./cron/closedFancyResultChaser");
const { startRedisEventCleanup } = require("./cron/redisEventCleanup");
const { startStaleFancyClose } = require("./cron/staleFancyClose");
const { startMirrorFancyReconcile } = require("./cron/mirrorFancyReconcile");
const { startLimitsPollPipelines, stopLimitsPollPipelines } = require("./services/limitsPollPipeline");
const websocket = require("./services/websocketService");
const subscriptions = require("./services/marketSubscriptionService");
const frontendSocket = require("./services/frontendSocketService");
const logger = require("./utils/logger");
const { closeProviderLog } = require("./utils/providerFileLogger");
const { closeMarketLimitsLog } = require("./utils/marketLimitsFileLogger");
const { closeBallByBallLog } = require("./utils/ballByBallFileLogger");
const { closeMarketTrace } = require("./utils/marketTrace");
const { closeBetPauseCache } = require("./services/betPauseCacheService");
const { closeTop6060Cache } = require("./services/top6060SettingsCache");
const { trackConnections } = require("./utils/closeHttpServer");
const cronConfig = require("./config/cron");
const { closeProviderRequests } = require("./services/providerApi");
const providerMetrics = require("./services/providerMetrics");
const { runStartupPreflight } = require("./services/startupPreflight");
const { startHealthSupervisor, stopHealthSupervisor } = require("./services/healthSupervisor");

async function startServer() {
  const preflight = await runStartupPreflight();
  logger.info("Startup preflight passed", preflight);
  const app = createApp();
  const server = await new Promise((resolve, reject) => {
    const listener = app.listen(Number(process.env.PORT || 3000), () => resolve(listener));
    listener.once("error", reject);
  });
  const closeServer = trackConnections(server);
  frontendSocket.attachFrontendSocket(server);
  logger.info("HTTP server started", { port: server.address().port });
  websocket.setResultHandler(handleSocketGameOver);
  websocket.setRecallHandler((ticks) => resultRecall.recordRecalls(ticks, { source: "socket" }));
  // Establish the replacement socket before any optional provider cleanup. Redis remains
  // the durable frontend snapshot and must not be touched during a process restart.
  websocket.connectSocket();
  subscriptions.startSkippedRetries();
  const competitionCronTask = startCompetitionSync();
  const eventCronTask = startEventSync();
  const marketDiscoveryCronTask = startMarketDiscoverySync();
  const resultCronTask = startResultSync();
  resultRecall.startResultRecallRecheck();
  startCasinoResultChase();
  startClosedFancyChase();
  const redisEventCleanupCronTask = startRedisEventCleanup();
  const staleFancyCloseCronTask = startStaleFancyClose();
  const mirrorFancyReconcileCronTask = startMirrorFancyReconcile();
  startLimitsPollPipelines();
  startHealthSupervisor();
  startMirrorWorker();
  if (cronConfig.competition.runOnStart) {
    syncCompetitions()
      .then(() => {
        if (cronConfig.event.runOnStart) return syncEvents();
        return null;
      })
      .catch(() => {});
  } else if (cronConfig.event.runOnStart) {
    syncEvents().catch(() => {});
  }
  const cronTask = startMarketSync();
  // Keep startup non-blocking, but serialize provider cleanup and subscription.
  // Running these concurrently can unsubscribe IDs that the initial sync just added.
  const reconcileOnStart =
    String(process.env.RECONCILE_SUBSCRIPTIONS_ON_START || "false").toLowerCase() === "true";
  if (reconcileOnStart || cronConfig.marketSubscription.runOnStart) {
    setImmediate(() => {
      void (async () => {
        if (reconcileOnStart) {
          const markets = await fetchActiveMarkets();
          await subscriptions.reconcileProviderSubscriptions(
            markets.map((market) => market.marketid).filter(Boolean),
          );
        }
        if (cronConfig.marketSubscription.runOnStart) await syncMarketSubscriptions("active");
      })().catch((error) =>
        logger.error("Initial market subscription reconciliation failed", { error: error.message }),
      );
    });
  }
  if (cronConfig.result.runOnStart) {
    syncResults().catch((error) => logger.error("Initial result sync failed", { error: error.message }));
  }

  let shutdownPromise;
  const shutdown = (signal) => {
    if (shutdownPromise) return shutdownPromise;
    shutdownPromise = (async () => {
      logger.info("Shutdown started", { signal });
      cronTask.stop();
      competitionCronTask.stop();
      eventCronTask.stop();
      marketDiscoveryCronTask.stop();
      resultCronTask.stop();
      resultRecall.stopResultRecallRecheck();
      redisEventCleanupCronTask.stop();
      staleFancyCloseCronTask.stop();
      mirrorFancyReconcileCronTask.stop();
      const limitsPollStopped = stopLimitsPollPipelines();
      const casinoChaseStopped = stopCasinoResultChase();
      const closedFancyChaseStopped = stopClosedFancyChase();
      stopHealthSupervisor();
      // Requests owned by the outgoing process must not keep PM2 waiting through
      // provider timeouts and retries. The replacement process establishes fresh work.
      await closeProviderRequests();
      // In-flight settings polls end once their provider requests are aborted above.
      await limitsPollStopped;
      await casinoChaseStopped;
      await closedFancyChaseStopped;
      await providerMetrics.stop();
      await subscriptions.stopSkippedRetries();
      websocket.setResultHandler(null);
      const serverClosed = closeServer();
      await frontendSocket.closeFrontendSocket();
      await serverClosed;
      // Do not bulk-unsubscribe on SIGTERM/SIGINT. PM2 restarts replace this process and
      // the new socket immediately restores subscriptions. Explicit admin/result/event
      // unsubscribe operations still use the provider unsubscribe API.
      await websocket.stopSocket();
      // Source writes finish above; their mirror entries must reach the outbox before Redis closes.
      await closeSourceDb();
      await closeMirror();
      await closeRedis();
      await closeBetPauseCache();
      // Client settings Redis connections otherwise keep the event loop alive until PM2 SIGKILLs.
      await closeTop6060Cache();
      await closeProviderLog();
      await require("./services/marketSettingsService").stopRetries();
      await closeMarketLimitsLog();
      await closeBallByBallLog();
      await closeMarketTrace();
      await logger.close();
    })();
    return shutdownPromise;
  };
  process.once("SIGINT", () => void shutdown("SIGINT"));
  process.once("SIGTERM", () => void shutdown("SIGTERM"));
  return { app, server, shutdown };
}

if (require.main === module) {
  let running;
  // An uncaught error still ends the process and PM2 restarts it (seen: an assertion inside Node's
  // bundled HTTP client when the provider closed a TLS connection mid-response). Record it with
  // its stack and close sockets and logs first, bounded so a hung close cannot delay the restart.
  process.once("uncaughtException", (error, origin) => {
    logger.error("Uncaught exception; process exiting", { origin, error: error?.message, stack: error?.stack });
    const exit = () => process.exit(1);
    setTimeout(exit, 10000).unref();
    Promise.resolve(running?.shutdown("uncaughtException")).catch(() => {}).finally(exit);
  });
  startServer().then((value) => {
    running = value;
  }).catch(async (error) => {
    logger.error("Startup failed", { error: error.message });
    await Promise.allSettled([
      closeRedis(),
      closeBetPauseCache(),
      closeTop6060Cache(),
      closeSourceDb().then(closeMirror),
      closeProviderLog(),
      closeMarketLimitsLog(),
      logger.close(),
    ]);
    process.exitCode = 1;
  });
}

module.exports = { startServer };
