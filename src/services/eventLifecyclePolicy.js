const logger = require("../utils/logger");
const { boolean, integer } = require("../config/env");
const { setBounded } = require("../utils/boundedMap");
const { audit } = require("../utils/eventAudit");

const observations = new Map();
// Event id -> the sources that confirmed it finished.
const confirmedEvents = new Map();

function requiredConfirmations() {
  return integer("EVENT_TERMINAL_CONFIRMATIONS", 2, { min: 1, max: 10 });
}

function dryRun() {
  return boolean("EVENT_TERMINAL_DRY_RUN", false);
}

function confirmationWindowMs() {
  return integer("EVENT_TERMINAL_CONFIRMATION_WINDOW_MS", 120000, { min: 1000, max: 3600000 });
}

// How far back (by open_date) event sync may carry over, and so reopen, an event.
function carryOverMaxDays() {
  return integer("EVENT_CARRY_OVER_MAX_DAYS", 6, { min: 1, max: 30 });
}

function observationKey(eventId, source) {
  return `${Number(eventId)}:${String(source || "unknown")}`;
}

function observe({ eventId, source, terminal, evidence = null, required: needed }) {
  const id = Number(eventId);
  if (!Number.isInteger(id) || id <= 0) {
    return { valid: false, confirmed: false, execute: false, count: 0 };
  }
  const key = observationKey(id, source);
  if (!terminal) {
    const previous = observations.get(key);
    observations.delete(key);
    if (previous) {
      // A streak that broke is the evidence a vendor needs to see: what it said instead.
      audit("terminal.cleared", id, { source, previousCount: previous.count, evidence });
      logger.info("[EventLifecycle] terminal observation cleared", { eventId: id, source });
    }
    return { valid: true, confirmed: false, execute: false, count: 0 };
  }
  const previous = observations.get(key);
  const now = Date.now();
  const previousAt = Date.parse(previous?.observedAt || "");
  const consecutive = Number.isFinite(previousAt) && now - previousAt <= confirmationWindowMs();
  const count = (consecutive ? previous.count : 0) + 1;
  const required = needed ?? requiredConfirmations();
  const confirmed = count >= required;
  setBounded(observations, key, { count, evidence, observedAt: new Date().toISOString() }, 10000);
  if (confirmed) {
    if (!confirmedEvents.has(id)) confirmedEvents.set(id, new Set());
    confirmedEvents.get(id).add(String(source || "unknown"));
  }
  const execute = confirmed && !dryRun();
  // A finished match keeps reporting game-over for days; once confirmed, repeats are not audited.
  if (count <= required) {
    audit("terminal.observed", id, { source, count, required, confirmed, execute, dryRun: dryRun(), evidence });
  }
  logger[confirmed ? "warn" : "info"]("[EventLifecycle] terminal observation", {
    eventId: id,
    source,
    count,
    required,
    confirmed,
    dryRun: dryRun(),
    execute,
    evidence,
  });
  return { valid: true, confirmed, execute, count, required, dryRun: dryRun() };
}

// With `source`, withdraws only that source's confirmation; the event stays confirmed while
// another source still holds it.
function clearConfirmed(eventId, reason = "active-authoritative-state", source = null) {
  const id = Number(eventId);
  const sources = confirmedEvents.get(id);
  if (!sources) return false;
  if (source !== null) {
    if (!sources.delete(String(source))) return false;
    if (sources.size) return false;
  }
  confirmedEvents.delete(id);
  logger.info("[EventLifecycle] confirmed terminal state cleared", { eventId: id, reason });
  return true;
}

function isConfirmed(eventId) {
  return confirmedEvents.has(Number(eventId));
}

function getStatus() {
  return {
    dryRun: dryRun(),
    requiredConfirmations: requiredConfirmations(),
    confirmationWindowMs: confirmationWindowMs(),
    pendingObservations: observations.size,
    confirmedEvents: confirmedEvents.size,
    confirmedEventIds: [...confirmedEvents.keys()].slice(0, 100),
  };
}

function resetForTests() {
  observations.clear();
  confirmedEvents.clear();
}

module.exports = {
  observe,
  clearConfirmed,
  isConfirmed,
  getStatus,
  requiredConfirmations,
  dryRun,
  confirmationWindowMs,
  carryOverMaxDays,
  resetForTests,
};
