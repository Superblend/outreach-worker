import { createHash } from 'crypto';

/**
 * How long a delay step waits, in ms.
 *
 * `delay_value` + `delay_unit` (minutes | hours | days) as before. Optional `delay_value_max`: when it is
 * larger than `delay_value`, the wait is a random value in [delay_value, delay_value_max] (same unit) that
 * is STABLE per execution and step (hash of both ids). Every place that schedules the wait, checks that it
 * was served, or recovers a stranded one gets the same number, so nothing reschedules forever.
 * Used for "visit, then connect a few minutes later" (5–20 minutes) so it is never the exact same gap.
 */
export function stepDelayMs(step: any, executionId: string): number {
  const cfg = step?.configuration || {};
  const value = Number(cfg.delay_value ?? step?.delay_value) || 1;
  const unit = String(cfg.delay_unit || step?.delay_unit || 'days');
  const max = Number(cfg.delay_value_max ?? step?.delay_value_max);
  let v = value;
  if (Number.isFinite(max) && max > value) {
    const h = createHash('sha256').update(`${executionId}:${step?.id || ''}`).digest();
    const frac = h.readUInt32BE(0) / 0xffffffff;
    v = value + frac * (max - value);
  }
  switch (unit) {
    case 'minutes': return Math.round(v * 60_000);
    case 'hours': return Math.round(v * 3_600_000);
    default: return Math.round(v * 86_400_000);
  }
}
