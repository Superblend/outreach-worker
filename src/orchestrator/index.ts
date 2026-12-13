/**
 * outreach-orchestrator service entrypoint.
 *
 * Wiring only — no logic. The actual decision-making lives in scheduler.ts.
 * This file boots the subscribers and the HTTP health server.
 *
 * Started as a separate Railway service from the worker. Same repo, same
 * Dockerfile, different `start` script:
 *
 *     "start:orchestrator": "node dist/orchestrator/index.js"
 *
 * Build command stays `npm run build` (esbuild already bundles src/index.ts
 * and src/orchestrator/index.ts is bundled separately via an additional
 * esbuild target — see package.json).
 */

import express from 'express';
import { config } from '../config';
import { startRealtimeSubscriber, isRealtimeHealthy, subscriberStats } from './realtime-subscriber';
import { startPollFallback } from './poll-fallback';
import { handleWakeEvent } from './scheduler';
import { modeCacheStats } from './mode-reader';
import { clearAllInflightCounters, listInflightCounters, resetInflightCounter } from './dispatch-budget';
import { startDispatchBudgetReconciler, runReconcile } from './dispatch-budget-reconciler';

const app = express();
app.use(express.json());

/**
 * Admin: list current per-(account, sequence) in-flight dispatch counters.
 * Useful for diagnosing stuck-counter situations where a sequence has
 * dispatched 0 jobs despite being eligible — symptoms include orchestrator
 * logs emitting `inflight_budget_full` for that sequence on every wake.
 */
app.get('/admin/dispatch-budget', async (_req, res) => {
  try {
    const rows = await listInflightCounters();
    res.json({ ok: true, count: rows.length, counters: rows });
  } catch (err) {
    res.status(500).json({ ok: false, error: (err as Error).message });
  }
});

/**
 * Admin: clear a stuck in-flight counter for one (account, sequence) pair,
 * or wipe all counters with `?all=1`. Used to recover from desync when the
 * 24h TTL is too slow and a manual redeploy didn't restart the process.
 *
 * Counters re-INCR naturally on the next wake; this is safe.
 */
/**
 * Admin: force a one-shot reconcile cycle. Returns the counts of examined
 * and corrected counters. The reconciler also runs on a 60s timer in the
 * background — this endpoint is for manual intervention when waiting a
 * minute is too long.
 */
app.post('/admin/dispatch-budget/reconcile', async (_req, res) => {
  try {
    const result = await runReconcile();
    res.json({ ok: true, ...result });
  } catch (err) {
    res.status(500).json({ ok: false, error: (err as Error).message });
  }
});

app.post('/admin/dispatch-budget/reset', async (req, res) => {
  try {
    if (req.query.all === '1') {
      const n = await clearAllInflightCounters();
      res.json({ ok: true, cleared: n });
      return;
    }
    const { account_id, sequence_id } = req.body ?? {};
    if (typeof account_id !== 'string' || typeof sequence_id !== 'string') {
      res.status(400).json({ ok: false, error: 'account_id and sequence_id are required (or pass ?all=1)' });
      return;
    }
    await resetInflightCounter(account_id, sequence_id);
    res.json({ ok: true, reset: `${account_id}:${sequence_id}` });
  } catch (err) {
    res.status(500).json({ ok: false, error: (err as Error).message });
  }
});

app.get('/health', (_req, res) => {
  res.json({
    ok: true,
    service: 'outreach-orchestrator',
    realtimeHealthy: isRealtimeHealthy(),
    realtime: subscriberStats(),
    modeCache: modeCacheStats(),
    dryRun: config.dryRun,
  });
});

async function main() {
  console.log('🎼 Outreach Orchestrator starting...');
  console.log(`   Supabase: ${config.supabase.url}`);
  console.log(`   DRY_RUN: ${config.dryRun}`);

  // Wipe any stale `dispatch:inflight:*` counters from a previous
  // orchestrator session. If the prior process crashed between INCRing
  // a counter and successfully enqueueing the BullMQ job, those
  // reservations would never have been released and the next startup
  // would see a sequence apparently stuck at the cap forever (until
  // the 24h TTL). Clearing on boot keeps the cap aligned with reality;
  // genuine in-flight jobs that complete during the recovery window
  // call releaseDispatchSlot, which is a clamped DECR — safe.
  //
  // The HTTP server (and /health) starts FIRST. The counter sweep scans the
  // whole Redis keyspace; on a busy Redis that takes longer than Railway's
  // 30s healthcheck window, so every deploy was killed before it listened
  // (staging: all deploys FAILED since 2026-12-08, the July build kept running).
  const port = config.port;
  app.listen(port, () => {
    console.log(`✅ Orchestrator HTTP on port ${port}`);
    console.log(`   Health: http://localhost:${port}/health`);
  });

  try {
    const cleared = await clearAllInflightCounters();
    if (cleared > 0) {
      console.log(`🧹 Cleared ${cleared} stale dispatch-budget counter(s)`);
    }
  } catch (err) {
    console.warn('Failed to clear dispatch-budget counters on startup:', err);
  }

  // Subscribers wired into the same handler. Realtime is primary; poll
  // fallback is recovery. Both call handleWakeEvent. They start after the
  // sweep, so no dispatch reserves a slot that the sweep then wipes.
  startRealtimeSubscriber(handleWakeEvent);
  startPollFallback(handleWakeEvent);

  // Periodic safety net that snaps Redis dispatch-budget counters down
  // to the actual BullMQ queue depth. Eliminates the "stuck counter
  // freezes a sequence at the cap" failure mode that the 24h TTL alone
  // is too slow to recover from.
  startDispatchBudgetReconciler();
  console.log('✅ Orchestrator ready');
}

main().catch((err) => {
  console.error('Orchestrator boot failed:', err);
  process.exit(1);
});
