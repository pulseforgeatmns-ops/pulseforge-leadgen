'use strict';

/**
 * MAX-P0-006 -- operational alerts through the EXISTING Mira Telegram integration, rate limited per alert key. Credentials are never read
 * here (the integration owns them); when it has none the alert is reported on stderr instead and the objective carries on. Alert text
 * carries ids and reason codes only -- no credentials, no business names, no candidate data.
 */
const COOLDOWN_MS = 6 * 3_600_000;

function createAlertSink({ send, now = () => Date.now(), log = console } = {}) {
  const sender = send || ((text) => require('../../utils/miraCorrections').sendMiraTelegramMessage(text));
  const last = new Map();
  return (alert) => {
    const key = `${alert && alert.type}:${alert && alert.rootTaskId || ''}`;
    if (now() - (last.get(key) || 0) < COOLDOWN_MS) return;
    last.set(key, now());
    const text = `[Anchor research objective] ${String(alert && alert.type).slice(0, 80)}`
      + (alert && alert.rootTaskId ? ` root=${String(alert.rootTaskId).slice(0, 36)}` : '')
      + (alert && alert.reason ? ` reason=${String(alert.reason).slice(0, 80)}` : '')
      + (alert && alert.cyclesUsed !== undefined ? ` cycles=${Number(alert.cyclesUsed)}` : '');
    Promise.resolve().then(() => sender(text)).then((res) => {
      if (res === null || res === undefined) log.warn && log.warn(`[research-objective] alert not delivered (no Telegram credentials): ${text}`);
    }).catch(() => { log.warn && log.warn(`[research-objective] alert delivery failed: ${text}`); });
  };
}
module.exports = { createAlertSink, COOLDOWN_MS };
