import { randomBytes } from 'crypto';
import { Worker, Job } from 'bullmq';
import { connection, executionQueue, getAccountQueue } from '../queues/definitions';
import { workerHealth } from '../health';
import { supabase, invokeEdgeFunction } from '../supabase';
import { localMinutesOfDay, localWeekday, isWithinActiveWindow, nextValidSendUtc, isInDailyWindow, enforceDailyWindow } from '../lib/time-utils';
import { config } from '../config';
import { sendEmail } from '../lib/unipile-send-email';
import { verifyEmailSent } from '../lib/unipile-verify-email-sent';
import { sendLinkedInInvitation } from '../lib/unipile-send-linkedin-invitation';
import { sendLinkedInMessage } from '../lib/unipile-send-linkedin-message';
import { visitProfile } from '../lib/unipile-visit-profile';
import { checkConnection } from '../lib/unipile-check-connection';
import { unipileFetch } from '../lib/unipile-fetch';
import { engagePost } from '../lib/unipile-engage-post';
import { BatchWriter } from '../lib/batch-db';
import { isPhantomMessageResult, isLinkedInMessageFollowUp } from '../lib/linkedin-helpers';
import { isProviderUnavailableError } from '../lib/error-classification';
import {
  RESULT_BEARING_STEP_TYPES,
  isSnapshotStale,
  buildHealedCompletedEntry,
  buildReusedInvitationEntry,
  acceptanceRecheckDelayMs,
  type PriorInvitation,
} from '../lib/execution-heal';

// Acceptance gate tuning (post-invitation follow-up messages). A regular
// follow-up message can only land on a 1st-degree connection, so if the invite
// hasn't been accepted yet we wait instead of firing a doomed attempt. Bounded
// so a never-accepter eventually falls through to the normal send path.
// Recheck cadence backs off with the invite's age — see acceptanceRecheckDelayMs.
const ACCEPTANCE_MAX_WAIT_MS = 21 * 24 * 60 * 60 * 1000; // wait up to 21 days from the invite

/** Most recent linkedin_invitation executed_at (ms) found in an execution_log, or null. */
function lastInvitationAtFromLog(log: any[]): number | null {
  if (!Array.isArray(log)) return null;
  let latest: number | null = null;
  for (const entry of log) {
    if (entry?.step_type === 'linkedin_invitation' && entry?.executed_at) {
      const t = new Date(entry.executed_at).getTime();
      if (!Number.isNaN(t) && (latest === null || t > latest)) latest = t;
    }
  }
  return latest;
}
import { releaseDispatchSlot } from '../orchestrator/dispatch-budget';

/** Release the in-flight dispatch budget slot if the job carries one. */
async function releaseInflightSlot(data: any): Promise<void> {
  const seqId = data?.sequence_id;
  const acctId = data?.account_id;
  if (typeof seqId === 'string' && typeof acctId === 'string' && seqId && acctId) {
    try {
      await releaseDispatchSlot(acctId, seqId);
    } catch (err) {
      console.warn('[dispatch-budget] release failed:', (err as Error).message);
    }
  }
}

interface ExecutionJobData {
  execution_id: string;
  group_key: string;
  channel: string;
  step_id?: string;   // current_step_id at enqueue time — used for freshness checks
  step_type?: string; // step type at enqueue time — gates pacing to outbound steps only
  // Set by the router when enqueueing to a per-account queue. Lets the
  // worker release the per-(account, sequence) in-flight dispatch budget
  // counter on job completion without an extra DB read.
  sequence_id?: string;
  account_id?: string;
}

// Stable per-process session ID — rotates on restart so pacing-defer jobIds never
// collide with stale jobs from a previous session.
const WORKER_SESSION_ID = randomBytes(4).toString('hex');

// Only these step types make outbound LinkedIn API calls and should acquire a pacing slot.
// Internal steps (delay, conditional, etc.) must bypass pacing even on a LinkedIn queue.
const PACEABLE_LINKEDIN_STEP_TYPES = new Set([
  'linkedin_invitation',
  'linkedin_message',
  'linkedin_profile_visit',
  'linkedin_engage_post',
  'linkedin_endorse',
  'linkedin_voice_note',
]);

const LINKEDIN_STEP_TYPES = [
  'linkedin_invitation', 'linkedin_message', 'linkedin_profile_visit',
  'linkedin_voice_note', 'linkedin_engage_post', 'linkedin_endorse',
];

const SENDING_STEP_TYPES = ['linkedin_invitation', 'linkedin_message', 'email'];

// Email "indeterminate send" reconciliation (gateway timeout / 5xx / network error).
// When a send gives us no clear answer, we do not fail-and-move-on and we do not
// blindly re-send. We record an 'email_send_unconfirmed' log marker, wait, then
// verify against the Sent folder before deciding to confirm-or-resend.
const EMAIL_RECONCILE_DELAY_MS = 3 * 60_000; // wait before verifying, lets Unipile settle
const MAX_EMAIL_RECONCILE = 3;               // resend attempts before giving up (email_failed)

// Upstream provider (Gmail/Outlook/LinkedIn) unreachable from Unipile. Sized to
// outlast a reconnect by a human rather than a network blip: 4h between tries,
// clamped into the sequence's send window, 8 tries ≈ 3–4 active days.
// A queued job whose execution isn't due for longer than this is a leftover
// duplicate and is acked without running (see the freshness check).
const NOT_DUE_GRACE_MS = 2 * 60_000;

const PROVIDER_DEFER_MS = 4 * 60 * 60_000;
const MAX_PROVIDER_DEFERRALS = 8;

// LinkedIn pacing classes. Different LinkedIn actions carry very different
// account-safety risk, so we pace them separately. Each class has its own
// Redis key, so e.g. a profile_visit firing does NOT slow down an
// invitation about to fire on the same account — they're on independent
// "tracks." Daily caps still enforced by check_and_increment_daily_limit
// RPC, so account-day-level limits can't be exceeded regardless.
//
//   write  — invitations, messages, voice notes. Highest ban risk; keep
//            the conservative 45-90s. This is where LinkedIn enforcement
//            kicks in hardest.
//   engage — post likes/comments, endorsements. Moderate risk, less
//            sensitive to cadence than writes. 15-30s.
//   read   — profile visits. Very tolerated by LinkedIn (the "who viewed
//            your profile" feature literally surfaces these). Bot-like
//            volume can still trip detection but cadence within tens of
//            seconds is well within normal user behavior. 8-18s.
//
// All env-var overridable so we can tighten any class without redeploying
// if an account-level flag surfaces.
const LINKEDIN_PACING_WRITE_MIN_MS = Number(process.env.LINKEDIN_PACING_WRITE_MIN_MS ?? 45_000);
const LINKEDIN_PACING_WRITE_MAX_MS = Number(process.env.LINKEDIN_PACING_WRITE_MAX_MS ?? 90_000);
const LINKEDIN_PACING_ENGAGE_MIN_MS = Number(process.env.LINKEDIN_PACING_ENGAGE_MIN_MS ?? 15_000);
const LINKEDIN_PACING_ENGAGE_MAX_MS = Number(process.env.LINKEDIN_PACING_ENGAGE_MAX_MS ?? 30_000);
const LINKEDIN_PACING_READ_MIN_MS = Number(process.env.LINKEDIN_PACING_READ_MIN_MS ?? 8_000);
const LINKEDIN_PACING_READ_MAX_MS = Number(process.env.LINKEDIN_PACING_READ_MAX_MS ?? 18_000);
const LINKEDIN_PACING_TTL_S = 300; // safety TTL: 5 min

type LinkedInPacingClass = 'write' | 'engage' | 'read';

function linkedInPacingClass(stepType: string): LinkedInPacingClass {
  switch (stepType) {
    case 'linkedin_invitation':
    case 'linkedin_message':
    case 'linkedin_voice_note':
      return 'write';
    case 'linkedin_engage_post':
    case 'linkedin_endorse':
      return 'engage';
    case 'linkedin_profile_visit':
      return 'read';
    default:
      // Unknown LinkedIn step type — be safe, treat as write.
      return 'write';
  }
}

function pacingBoundsForClass(cls: LinkedInPacingClass): { minMs: number; maxMs: number } {
  switch (cls) {
    case 'write':  return { minMs: LINKEDIN_PACING_WRITE_MIN_MS,  maxMs: LINKEDIN_PACING_WRITE_MAX_MS };
    case 'engage': return { minMs: LINKEDIN_PACING_ENGAGE_MIN_MS, maxMs: LINKEDIN_PACING_ENGAGE_MAX_MS };
    case 'read':   return { minMs: LINKEDIN_PACING_READ_MIN_MS,   maxMs: LINKEDIN_PACING_READ_MAX_MS };
  }
}

// Atomically checks and acquires the per-account, per-class LinkedIn pacing
// slot. Returns 0 if the slot is acquired (caller may proceed), or the
// number of ms to wait if the slot is still locked by a recent send.
// Uses a Lua script so the read-compare-set is atomic against Redis.
const PACING_LUA = `
local key = KEYS[1]
local now = tonumber(ARGV[1])
local minGap = tonumber(ARGV[2])
local lastSend = redis.call('GET', key)
if lastSend then
  local elapsed = now - tonumber(lastSend)
  if elapsed < minGap then
    return redis.call('PTTL', key)
  end
end
redis.call('SET', key, tostring(now), 'EX', math.ceil(minGap / 1000))
return 0
`;

async function acquireLinkedInSlot(accountId: string, stepType: string): Promise<number> {
  const cls = linkedInPacingClass(stepType);
  const { minMs, maxMs } = pacingBoundsForClass(cls);
  // Class-keyed so classes don't compete with each other on the same
  // account. `linkedin:{account}` (legacy) is no longer used — see PR
  // notes; the new scheme is `linkedin:{class}:{account}`. Stale legacy
  // keys naturally expire via the 5-min TTL.
  const key = `linkedin:${cls}:${accountId}`;
  const now = Date.now();
  const gap = Math.round(minMs + Math.random() * (maxMs - minMs));
  const waitMs = await connection.eval(PACING_LUA, 1, key, String(now), String(gap), String(LINKEDIN_PACING_TTL_S)) as number;
  return waitMs;
}

const EMAIL_PACING_MIN_MS = 2_000;
const EMAIL_PACING_MAX_MS = 3_000;
const EMAIL_PACING_TTL_S = 120;

const EMAIL_PACING_LUA = `
local key = KEYS[1]
local now = tonumber(ARGV[1])
local gap = tonumber(ARGV[2])
local last = tonumber(redis.call('GET', key) or '0')
local elapsed = now - last
if elapsed >= gap then
  redis.call('SET', key, tostring(now), 'EX', math.ceil(gap / 1000))
  return 0
else
  return redis.call('PTTL', key)
end
`;

async function acquireEmailSlot(accountId: string): Promise<number> {
  // Phase 4: pacing keyed by account (the unit that deliverability cares
  // about), not by client. Previously this was keyed by client_id, which
  // throttled all of a client's mailboxes together — a client with 5
  // accounts had the same effective rate as one with 1. Per-account
  // keying lets each mailbox have its own rate.
  const key = `pacing:email:acct:${accountId}`;
  const now = Date.now();
  const gap = Math.round(EMAIL_PACING_MIN_MS + Math.random() * (EMAIL_PACING_MAX_MS - EMAIL_PACING_MIN_MS));
  const waitMs = await connection.eval(EMAIL_PACING_LUA, 1, key, String(now), String(gap), String(EMAIL_PACING_TTL_S)) as number;
  return waitMs;
}

function calculateDelay(value: number, unit: string): number {
  switch (unit) {
    case 'minutes': return value * 60 * 1000;
    case 'hours': return value * 60 * 60 * 1000;
    case 'days': return value * 24 * 60 * 60 * 1000;
    default: return value * 24 * 60 * 60 * 1000;
  }
}

function convertToUTC(dateStr: string, hour: number, minute: number, timezone: string): Date {
  const timeStr = `${String(hour).padStart(2, '0')}:${String(minute).padStart(2, '0')}:00`;
  const isoString = `${dateStr}T${timeStr}.000Z`;
  const date = new Date(isoString);
  const utcDate = new Date(date.toLocaleString('en-US', { timeZone: 'UTC' }));
  const tzDate = new Date(date.toLocaleString('en-US', { timeZone: timezone }));
  const offsetMs = tzDate.getTime() - utcDate.getTime();
  return new Date(date.getTime() - offsetMs);
}

function isRetryableError(message: string): boolean {
  const lower = message.toLowerCase();
  return (
    lower.includes('rate limit') ||
    lower.includes('429') ||
    lower.includes('503') ||
    lower.includes('timeout') ||
    lower.includes('network') ||
    lower.includes('500') ||
    lower.includes('502') ||
    lower.includes('edge function')
  );
}


function isNonRetryableError(message: string): boolean {
  const lower = message.toLowerCase();
  return (
    lower.includes('already connected') ||
    lower.includes('profile not found') ||
    lower.includes('unauthorized') ||
    lower.includes('invalid') ||
    lower.includes('missing required') ||
    lower.includes('follow_up_threading_rejected')
  );
}

const CONNECTION_STATUS_ERROR_PATTERNS = [
  'not connected', 'not first degree', 'cannot create chat', 'chat create failed',
  'already connected', 'connection exists', 'pending invitation', 'already_invited',
  'already_invited_recently', 'recipient cannot be reached', 'profile not found',
  'cannot message', 'cannot invite',
];

const LINKEDIN_CONNECTION_STEP_TYPES = ['linkedin_invitation', 'linkedin_message', 'linkedin_engage_post'];

function isConnectionStatusError(message: string): boolean {
  const lower = message.toLowerCase();
  if (CONNECTION_STATUS_ERROR_PATTERNS.some(pattern => lower.includes(pattern))) return true;
  // Any 4xx from the profile fetch is terminal — the profile is inaccessible or the
  // account is disabled/restricted. Only 5xx (transient server errors) should retry.
  // "profile fetch failed: 4xx" — the '4' prefix catches 400, 403, 404, 422, etc.
  if (lower.includes('profile fetch failed: 4')) return true;
  return false;
}

function getConnectionStatusReason(message: string): string {
  const lower = message.toLowerCase();
  if (lower.includes('already connected') || lower.includes('connection exists')) return 'already_connected';
  if (lower.includes('pending invitation') || lower.includes('already_invited') || lower.includes('already_invited_recently')) return 'invitation_pending';
  if (lower.includes('profile not found')) return 'profile_not_found';
  // 422 = account disabled or unavailable on Unipile's side
  if (lower.includes('profile fetch failed: 422')) return 'linkedin_account_disabled';
  // Other 4xx profile fetch failures (400, 403, 404) — profile inaccessible
  if (lower.includes('profile fetch failed: 4')) return 'profile_not_found';
  return 'not_connected';
}

async function getNextStepId(currentStepId: string, handle?: string): Promise<string | null> {
  const query = supabase
    .from('unipile_sequence_edges')
    .select('target_step_id')
    .eq('source_step_id', currentStepId);

  if (handle) {
    (query as any).eq('source_handle', handle);
  }

  const { data } = await (query as any).maybeSingle();
  return data?.target_step_id || null;
}

/**
 * Move an execution past a step that was already handled (completed in the log,
 * or with a success/skipped result row) without re-running it.
 *
 * Guarded on the current_step_id observed at the start of the job, like the main
 * advance, so a concurrent advance wins cleanly instead of being overwritten.
 * `newLog` replaces execution_log when the step's `completed` entry has to be
 * backfilled; pass null to leave the log alone. `opts.extra` is merged into the
 * update; `opts.completedReason` is recorded if this was the last step.
 */
async function advancePastHandledStep(
  execution_id: string,
  execution: any,
  currentStep: any,
  sequence: any,
  newLog: any[] | null,
  opts: { extra?: Record<string, unknown>; completedReason?: string } = {},
): Promise<void> {
  const nextStepId = await getNextStepId(currentStep.id);
  const update: any = { ...opts.extra, updated_at: new Date().toISOString() };
  if (newLog) update.execution_log = newLog;
  if (nextStepId) {
    update.current_step_id = nextStepId;
    update.next_execution_at = (await enforceTimeWindow(new Date(), sequence)).toISOString();
    if (execution.priority_cohort === 'low_priority') update.priority_cohort = 'in_flight';
  } else {
    update.status = 'completed';
    if (opts.completedReason) {
      update.completed_at = new Date().toISOString();
      update.completed_reason = opts.completedReason;
    }
  }

  const expectedStepId = (execution.current_step_id ?? null) as string | null;
  const base = supabase.from('unipile_sequence_executions').update(update).eq('id', execution_id);
  const guarded = expectedStepId === null
    ? base.is('current_step_id', null)
    : base.eq('current_step_id', expectedStepId);
  const { data: advanced, error } = await guarded.select('id').maybeSingle();

  if (error) throw error;
  if (!advanced) {
    console.log(`🪦 [stale-job] exec=${execution_id} step=${currentStep.id} reason=already_advanced (handled-step guard)`);
    return;
  }
  console.log(`➡️ Execution ${execution_id} moved past handled step ${currentStep.id} → ${nextStepId ?? 'completed'}`);
}

/**
 * Most recent successful invite from this LinkedIn account to the same person in
 * another sequence, or null. Fail-open: any error (e.g. the RPC not deployed yet)
 * returns null so the invite is sent exactly as before.
 */
async function findPriorInvitation(
  execution_id: string,
  accountId: string,
  sequenceId: string,
  linkedinUrl: string | null | undefined,
): Promise<PriorInvitation | null> {
  if (!linkedinUrl) return null;
  const { data, error } = await (supabase.rpc('find_prior_linkedin_invitation', {
    p_account_id: accountId,
    p_exclude_sequence_id: sequenceId,
    p_linkedin: linkedinUrl,
  }) as any);
  if (error) {
    console.warn(`⚠️ [${execution_id}] prior-invitation lookup failed, sending normally: ${error.message}`);
    return null;
  }
  const row = Array.isArray(data) ? data[0] : data;
  return row?.step_result_id ? (row as PriorInvitation) : null;
}

async function enforceTimeWindow(proposedTime: Date, sequence: any): Promise<Date> {
  if (!sequence?.scheduled_start_time || !sequence?.scheduled_end_time) {
    return proposedTime;
  }
  // enforceDailyWindow is overnight-aware (start > end wraps past midnight) and
  // carries the same 15-min past-end grace. Uses formatToParts internally to avoid
  // the "2 AM" / NaN bug from toLocaleString hour12:false on some Node images.
  return enforceDailyWindow(
    proposedTime,
    sequence.scheduled_start_time,
    sequence.scheduled_end_time,
    sequence.timezone || 'UTC',
  );
}

/**
 * Cap-rejection reschedule: when the daily-cap RPC says "no", try again later
 * TODAY if there's still room in the active window. Falls back to
 * `smartReschedule` (next active day) only if we'd land outside today's
 * window with the standard 15-min grace.
 *
 * Only used for `check_and_increment_daily_limit` rejections. Other reschedule
 * reasons (window-out, inactive-day, permanent failure) keep their existing
 * "push to tomorrow" path — that's still correct for them.
 *
 * Rationale: account caps can be raised mid-day, other senders sharing the
 * account can free up headroom, etc. Pushing every cap-rejected exec to
 * tomorrow morning meant mid-day cap raises only took effect the next day.
 * Retrying +jitter keeps the execution eligible while the active window is
 * still open; the orchestrator's pre-flight cap check is the cheap path that
 * skips dispatch if the account is still at cap, so this doesn't create a
 * busy-loop at the worker.
 */
async function capRetryReschedule(
  execution: any,
  accountId: string,
  messageType: string,
  defaultLimit: number,
): Promise<string> {
  const sequence = execution.unipile_sequences as any;
  const timezone = sequence?.timezone || 'UTC';
  const endTime = sequence?.scheduled_end_time;

  // Random 5–15 minute backoff. Spreads concurrent retries across the window
  // so we don't slam the cap RPC in a burst the moment one slot opens up.
  const jitterMs = 5 * 60_000 + Math.random() * 10 * 60_000;
  const candidate = new Date(Date.now() + jitterMs);

  if (endTime) {
    const [endH, endM] = endTime.split(':').map(Number);
    const [startH, startM] = (sequence?.scheduled_start_time || '09:00').split(':').map(Number);
    const candidateMin = localMinutesOfDay(candidate, timezone);
    const endMin = endH * 60 + endM;
    const startMin = startH * 60 + startM;
    // If the jittered retry would land outside the active window (beyond the
    // 15-min past-end grace), there's no room left today — push to the next
    // active day. isInDailyWindow is overnight-aware (16:00–11:30 wraps midnight),
    // so an evening/early-morning retry inside an overnight window stays today.
    const stillRoomToday = isInDailyWindow(candidateMin, startMin, endMin)
      || (candidateMin > endMin && candidateMin <= endMin + 15);
    if (!stillRoomToday) {
      return smartReschedule(execution, accountId, messageType, defaultLimit);
    }
  }

  return candidate.toISOString();
}

async function smartReschedule(
  execution: any,
  _accountId: string,
  _messageType: string,
  _defaultLimit: number,
): Promise<string> {
  // Finds the next active working day and schedules within its window.
  // Does NOT call check_and_increment_daily_limit — that RPC increments the
  // counter and must only be called once, immediately before the API call in
  // step 9 below. The limit will be re-checked when the execution runs again.
  const sequence = execution.unipile_sequences as any;
  const timezone = sequence?.timezone || 'UTC';
  const activeDays = sequence?.active_days || [0, 1, 2, 3, 4, 5, 6];
  const [startH, startM] = (sequence?.scheduled_start_time || '09:00').split(':').map(Number);
  const [endH, endM] = (sequence?.scheduled_end_time || '17:00').split(':').map(Number);

  const now = new Date();
  // Start from tomorrow — today's limit is already exhausted.
  for (let dayOffset = 1; dayOffset <= 14; dayOffset++) {
    const candidate = new Date(now.getTime() + dayOffset * 86_400_000);
    const localDay = localWeekday(candidate, timezone);
    if (!activeDays.includes(localDay)) continue;

    // Overnight windows (start > end) wrap past midnight, so the naive
    // end-minus-start span would be negative — measure the wrapped length instead.
    const startMinTotal = startH * 60 + startM;
    const endMinTotal = endH * 60 + endM;
    const windowLenMin = endMinTotal >= startMinTotal
      ? endMinTotal - startMinTotal
      : 1440 - startMinTotal + endMinTotal;
    const windowMs = windowLenMin * 60 * 1000;
    const jitter = Math.random() * Math.min(windowMs, 3_600_000);
    const dateStr = candidate.toLocaleDateString('en-CA', { timeZone: timezone });
    const baseTime = convertToUTC(dateStr, startH, startM, timezone);
    return new Date(baseTime.getTime() + jitter).toISOString();
  }

  // Fallback: tomorrow at start time
  const tomorrow = new Date(now.getTime() + 86_400_000);
  const tomorrowStr = tomorrow.toLocaleDateString('en-CA', { timeZone: timezone });
  return convertToUTC(tomorrowStr, startH, startM, timezone).toISOString();
}

async function checkAndRerouteFromConditional(
  executionLog: any[],
  steps: any[],
): Promise<string | null> {
  const lastEntry = executionLog[executionLog.length - 1];
  if (!lastEntry || lastEntry.step_type !== 'conditional' || lastEntry.action !== 'condition_no') {
    return null;
  }

  const conditionalStep = steps.find((s: any) => s.id === lastEntry.step_id);
  if (!conditionalStep) return null;

  // A `has_email` conditional's branch has nothing to do with connection
  // status, so a later LinkedIn connection discovery must not reroute it.
  // Every other (connection-based) conditional reroutes exactly as before.
  const condType = conditionalStep.configuration?.condition_type ?? 'already_connected';
  if (condType === 'has_email') return null;

  // Plain select, not maybeSingle(): duplicate 'yes' edges would resolve to
  // null and silently drop the reroute.
  const { data: yesEdges } = await supabase
    .from('unipile_sequence_edges')
    .select('target_step_id')
    .eq('source_step_id', conditionalStep.id)
    .eq('source_handle', 'yes');

  return (yesEdges ?? [])[0]?.target_step_id || null;
}

async function executeStep(execution_id: string, stepResultWriter: BatchWriter, job: Job<ExecutionJobData>) {
  // 1. Fetch execution data
  const { data: execution, error: execError } = await supabase
    .from('unipile_sequence_executions')
    .select(`
      *, sequence_version,
      unipile_sequences(*, scheduled_start_time, scheduled_end_time, timezone, active_days, client_id, status),
      unipile_sequence_steps(*)
    `)
    .eq('id', execution_id)
    .single();

  if (execError || !execution) {
    throw new Error(`Failed to fetch execution ${execution_id}: ${execError?.message}`);
  }

  // Resolve entity (lead or contact) by explicit query
  const leadId = (execution as any).lead_id;
  const contactId = (execution as any).contact_id;
  console.log(`🔍 [${execution_id}] Resolving entity: lead_id=${leadId}, contact_id=${contactId}`);

  let lead: any;
  if (leadId) {
    const { data: leadData, error: leadErr } = await supabase
      .from('leads')
      .select('*')
      .eq('id', leadId)
      .single();
    if (leadErr) {
      console.error(`❌ [${execution_id}] Failed to fetch lead ${leadId}:`, leadErr.message);
    }
    lead = leadData;
  } else if (contactId) {
    const { data: contactData, error: contactErr } = await supabase
      .from('contacts')
      .select('*')
      .eq('id', contactId)
      .single();
    if (contactErr) {
      console.error(`❌ [${execution_id}] Failed to fetch contact ${contactId}:`, contactErr.message);
    }
    lead = contactData;
  } else {
    const msg = `Execution has neither lead_id nor contact_id`;
    console.error(`❌ [${execution_id}] ${msg}`);
    await supabase.from('unipile_sequence_executions')
      .update({ status: 'failed', error_message: msg, updated_at: new Date().toISOString() })
      .eq('id', execution_id);
    return;
  }

  if (!lead) {
    const msg = `Entity not found (lead_id=${leadId}, contact_id=${contactId})`;
    console.error(`❌ [${execution_id}] ${msg}`);
    await supabase.from('unipile_sequence_executions')
      .update({ status: 'failed', error_message: msg, updated_at: new Date().toISOString() })
      .eq('id', execution_id);
    return;
  }
  console.log(`✅ [${execution_id}] Resolved entity: ${lead.first_name} ${lead.last_name} <${lead.email}> linkedin=${lead.linkedin}`);
  const sequence = (execution as any).unipile_sequences as any;
  const executionLog: any[] = Array.isArray(execution.execution_log) ? execution.execution_log as any[] : [];

  // 4. Pre-checks
  if (execution.status !== 'running') {
    console.log(`⏭️ Execution ${execution_id} not running (${execution.status}), skipping`);
    return;
  }

  if (sequence?.status === 'paused') {
    await supabase.from('unipile_sequence_executions')
      .update({ status: 'paused', updated_at: new Date().toISOString() })
      .eq('id', execution_id);
    console.log(`⏸️ Execution ${execution_id} paused (sequence paused)`);
    return; // No claim acquired, no release needed
  }

  // Claim execution for processing (prevents duplicate sends across concurrent workers)
  const { data: claimed, error: claimError } = await supabase.rpc('claim_execution_for_processing', { p_execution_id: execution_id });
  console.log(`🔒 [${execution_id}] Claim result: claimed=${claimed}${claimError ? ` claimError=${claimError.message}` : ''}`);
  if (!claimed) {
    if (claimError) {
      console.error(`❌ [${execution_id}] Claim RPC failed:`, claimError.message);
    } else {
      console.log(`⏭️ [${execution_id}] Already claimed by another worker, skipping`);
    }
    return;
  }

  try {

  // Stale-snapshot guard. `execution` was read BEFORE the claim; if another job
  // advanced or deferred this execution in between, acting on our copy would
  // write old state back over the new (rewinding current_step_id, dropping log
  // entries). Re-read now that we hold the claim and bail if anything moved —
  // the finally block releases the claim and the next wake re-dispatches with
  // fresh state.
  {
    const { data: fresh, error: freshErr } = await supabase
      .from('unipile_sequence_executions')
      .select('status, current_step_id, execution_log')
      .eq('id', execution_id)
      .single();
    if (freshErr || !fresh) {
      throw new Error(`Post-claim re-read failed for ${execution_id}: ${freshErr?.message ?? 'not found'}`);
    }
    if (isSnapshotStale(execution as any, fresh as any)) {
      console.log(
        `🪦 [stale-job] exec=${execution_id} reason=snapshot_changed_before_claim ` +
          `(step ${(execution as any).current_step_id} → ${fresh.current_step_id}, status ${execution.status} → ${fresh.status})`,
      );
      return; // finally releases the claim
    }
  }

  // Defense-in-depth: re-check the time window here, even if the scanner already filtered.
  // A job can be enqueued during the window but processed after it closes (pacing requeue,
  // queue backlog, worker restart delay). Releasing the claim and rescheduling is safe
  // because the finally block will reset execution_state back to not_started.
  if (sequence?.scheduled_start_time && sequence?.scheduled_end_time) {
    const tz = sequence.timezone || 'UTC';
    const curMin = localMinutesOfDay(new Date(), tz);
    const [startH, startM] = sequence.scheduled_start_time.split(':').map(Number);
    const [endH, endM] = sequence.scheduled_end_time.split(':').map(Number);
    const startMin = startH * 60 + startM;
    const endMin = endH * 60 + endM;
    if (!isInDailyWindow(curMin, startMin, endMin)) {
      const nextAt = await enforceTimeWindow(new Date(), sequence);
      await supabase.from('unipile_sequence_executions')
        .update({ next_execution_at: nextAt.toISOString(), updated_at: new Date().toISOString() })
        .eq('id', execution_id);
      console.log(`⏸️ [${execution_id}] Outside time window (localMin=${curMin}, window=${startMin}-${endMin}, tz=${tz}), rescheduled to ${nextAt.toISOString()}`);
      return; // finally releases the claim
    }
  }

  // 3. Load all steps
  const { data: allSteps } = await supabase
    .from('unipile_sequence_steps')
    .select('*')
    .eq('unipile_sequence_id', execution.unipile_sequence_id)
    .order('step_order');

  const steps = (allSteps || []) as any[];
  const firstStep = steps[0];

  // 2. Account resolution
  let assignedEmailAccountId: string = (execution as any).assigned_email_account_id;
  let assignedLinkedInAccountId: string = (execution as any).assigned_linkedin_account_id;

  if (assignedEmailAccountId) {
    const { data: emailAccount } = await supabase
      .from('unipile_accounts')
      .select('id, status, email, client_id, provider')
      .eq('id', assignedEmailAccountId)
      .single();

    if (emailAccount?.status === 'disconnected') {
      const { data: replacement } = await (supabase
        .from('unipile_accounts')
        .select('id')
        .eq('status', 'active')
        .eq('email', emailAccount.email)
        .eq('client_id', emailAccount.client_id)
        .eq('provider', emailAccount.provider)
        .limit(1) as any).maybeSingle();

      if (replacement) {
        assignedEmailAccountId = replacement.id;
        await supabase.from('unipile_sequence_executions')
          .update({ assigned_email_account_id: replacement.id })
          .eq('id', execution_id);
      }
    }
  }

  console.log(`🏦 [${execution_id}] Accounts: linkedin=${assignedLinkedInAccountId || 'none'}, email=${assignedEmailAccountId || 'none'}`);

  // 5. First-step connection check
  const isFirstStep = executionLog.length === 0;

  // A `has_email` conditional is a pure local check and must NOT trigger a
  // LinkedIn connection lookup, even as the first step.
  const firstStepNeedsConnCheck =
    firstStep?.step_type === 'linkedin_invitation' ||
    (firstStep?.step_type === 'conditional' &&
      (firstStep.configuration?.condition_type ?? 'already_connected') !== 'has_email');

  if (isFirstStep && firstStep && firstStepNeedsConnCheck) {
    const linkedInAccountId = assignedLinkedInAccountId ||
      firstStep.configuration?.account_id ||
      steps.find((s: any) => LINKEDIN_STEP_TYPES.includes(s.step_type))?.configuration?.account_id;

    if (linkedInAccountId && lead) {
      const connResult = await checkConnection({ account_id: linkedInAccountId, lead });

      if (connResult.connected) {
        if (firstStep.step_type === 'conditional') {
          const { data: yesEdges } = await supabase
            .from('unipile_sequence_edges')
            .select('target_step_id')
            .eq('source_step_id', firstStep.id)
            .eq('source_handle', 'yes');
          const yesEdge = (yesEdges ?? [])[0] as { target_step_id: string } | undefined;

          if (yesEdge?.target_step_id) {
            await supabase.from('unipile_sequence_executions')
              .update({
                current_step_id: yesEdge.target_step_id,
                next_execution_at: new Date().toISOString(),
                execution_log: [...executionLog, {
                  step_id: firstStep.id,
                  step_type: 'conditional',
                  action: 'condition_yes',
                  executed_at: new Date().toISOString(),
                  result: { connected: true, chat_id: connResult.chat_id },
                }],
                chat_id: connResult.chat_id || (execution as any).chat_id,
                updated_at: new Date().toISOString(),
              })
              .eq('id', execution_id);
          } else {
            // No 'yes' branch wired, so an already-connected lead has nowhere to
            // go. That may be deliberate (the branch ends the sequence) or a
            // wiring mistake, and we cannot tell which — but either way it must
            // not complete with a NULL reason and an empty log, which in the UI
            // is indistinguishable from "we ran the sequence and it finished".
            console.warn(
              `⚠️ [${execution_id}] conditional ${firstStep.id} has no 'yes' edge — completing as conditional_no_branch`,
            );
            await supabase.from('unipile_sequence_executions')
              .update({
                status: 'completed',
                completed_at: new Date().toISOString(),
                completed_reason: 'conditional_no_branch',
                execution_log: [...executionLog, {
                  step_id: firstStep.id,
                  step_type: 'conditional',
                  action: 'condition_yes',
                  executed_at: new Date().toISOString(),
                  result: { connected: true, chat_id: connResult.chat_id },
                  error: "no outgoing edge for handle 'yes'",
                }],
                updated_at: new Date().toISOString(),
              })
              .eq('id', execution_id);
          }
        } else {
          // linkedin_invitation: already connected, complete
          await supabase.from('unipile_sequence_executions')
            .update({
              status: 'completed',
              execution_log: [...executionLog, {
                step_id: firstStep.id,
                step_type: 'linkedin_invitation',
                action: 'already_connected_completed',
                executed_at: new Date().toISOString(),
              }],
              updated_at: new Date().toISOString(),
            })
            .eq('id', execution_id);
        }
        return;
      }
    }
  }

  // 6. Get current step
  const currentStepId = execution.current_step_id;
  const currentStep = steps.find((s: any) => s.id === currentStepId) || firstStep;

  if (!currentStep) {
    const msg = `No step found (current_step_id=${currentStepId}, total_steps=${steps.length})`;
    console.error(`❌ [${execution_id}] ${msg}`);
    await supabase.from('unipile_sequence_executions')
      .update({
        error_message: msg,
        next_execution_at: new Date(Date.now() + 300_000).toISOString(),
        updated_at: new Date().toISOString(),
      })
      .eq('id', execution_id);
    return;
  }

  console.log(`🔄 [${execution_id}] Step: ${currentStep.step_type} (${currentStep.id})`);

  // Auto-resolve missing LinkedIn account for LinkedIn steps
  if (!assignedLinkedInAccountId && LINKEDIN_STEP_TYPES.includes(currentStep.step_type)) {
    const { data: linkedInAccount } = await (supabase
      .from('unipile_accounts')
      .select('id')
      .eq('client_id', sequence?.client_id)
      .eq('provider', 'LINKEDIN')
      .eq('status', 'active')
      .limit(1) as any).maybeSingle();

    if (linkedInAccount) {
      assignedLinkedInAccountId = linkedInAccount.id;
      await supabase.from('unipile_sequence_executions')
        .update({ assigned_linkedin_account_id: linkedInAccount.id })
        .eq('id', execution_id);
      console.log(`🔧 [${execution_id}] Auto-resolved LinkedIn account: ${linkedInAccount.id}`);
    } else {
      console.warn(`⚠️ [${execution_id}] No active LinkedIn account found for client ${sequence?.client_id}`);
    }
  }

  // Log the resolved account for send steps
  if (SENDING_STEP_TYPES.includes(currentStep.step_type)) {
    const sendAccountId = currentStep.step_type === 'email'
      ? (assignedEmailAccountId || currentStep.configuration?.account_id)
      : (assignedLinkedInAccountId || currentStep.configuration?.account_id);

    if (sendAccountId) {
      const { data: acctRow, error: acctErr } = await supabase
        .from('unipile_accounts')
        .select('id, account_id, status, provider')
        .eq('id', sendAccountId)
        .single();
      if (acctErr) {
        console.error(`❌ [${execution_id}] Account lookup failed for ${sendAccountId}:`, acctErr.message);
      } else {
        console.log(`🏦 [${execution_id}] Send account: internal=${sendAccountId} external=${acctRow?.account_id} status=${acctRow?.status} provider=${acctRow?.provider}`);
      }
    } else {
      console.warn(`⚠️ [${execution_id}] No account ID for ${currentStep.step_type} step — will fail`);
    }
  }

  // 7. Idempotency guard: check execution_log (in-memory, survives step_results loss and cascade deletes)
  if (SENDING_STEP_TYPES.includes(currentStep.step_type)) {
    const alreadySentInLog = executionLog.some(
      (entry: any) => entry.step_id === currentStep.id && entry.action === 'completed'
    );
    if (alreadySentInLog) {
      console.log(`⏭️ [${execution_id}] Idempotency guard: step ${currentStep.id} already completed per execution_log, advancing`);
      await advancePastHandledStep(execution_id, execution, currentStep, sequence, null);
      return;
    }
  }

  // 8. Duplicate execution check (step_results table — secondary guard, may be missing if BatchWriter failed or step was cascade-deleted)
  //
  // Also the heal path for an execution stranded after a successful action:
  // the result row exists but current_step_id never moved on. The queue-level
  // freshness check used to ack such jobs as `already_succeeded` and return,
  // so this guard never ran and the orchestrator re-dispatched the execution
  // forever at top priority — occupying the (sequence, account) in-flight
  // budget and starving the rest of the campaign. Covers every step type that
  // writes a result row, not only sends (a stranded profile visit starves the
  // same way).
  if (RESULT_BEARING_STEP_TYPES.includes(currentStep.step_type)) {
    // Also treat a phantom-guard skipped result as "already handled" so a retry doesn't
    // re-execute (and re-count) the step. The phantom guard writes 'skipped' before it
    // advances current_step_id; if that advance write failed and the job is retried we
    // land here with current_step_id still pointing at the skipped step.
    const { data: existingResult } = await (supabase
      .from('unipile_step_results')
      .select('id, status, created_at, executed_at, unipile_message_id, unipile_chat_id, response_data')
      .eq('execution_id', execution_id)
      .eq('step_id', currentStep.id)
      .in('status', ['success', 'skipped']) as any).maybeSingle();

    if (existingResult) {
      const label = existingResult.status === 'skipped' ? 'skipped (phantom guard)' : 'succeeded';
      console.log(`⏭️ Duplicate: step ${currentStep.id} already ${label}, advancing`);
      // A success whose `completed` entry never reached the log gets one now:
      // the delay step that usually follows anchors on the last log entry, and
      // the acceptance gate reads the invitation time from the log.
      const hasCompletedEntry = executionLog.some(
        (entry: any) => entry.step_id === currentStep.id && entry.action === 'completed',
      );
      // Same for an invitation satisfied by another sequence's invite whose
      // advance didn't land (see the linkedin_invitation dedupe): without the
      // entry, follow-ups wouldn't know an invite is pending.
      const rd = existingResult.response_data ?? {};
      const reusedInvite = existingResult.status === 'skipped' &&
        rd.reason === 'already_invited_by_other_campaign' && rd.invited_at;
      let healedLog: any[] | null = null;
      if (!hasCompletedEntry && existingResult.status === 'success') {
        healedLog = [...executionLog, buildHealedCompletedEntry(currentStep, existingResult)];
      } else if (!hasCompletedEntry && reusedInvite) {
        healedLog = [...executionLog, buildReusedInvitationEntry(currentStep, {
          step_result_id: rd.source_step_result_id,
          sequence_id: rd.source_sequence_id,
          invited_at: rd.invited_at,
          invitation_id: rd.invitation_id ?? null,
        })];
      }
      await advancePastHandledStep(execution_id, execution, currentStep, sequence, healedLog, reusedInvite ? {
        extra: {
          first_touch_done: true,
          first_touch_at: (execution as any).first_touch_at ?? new Date().toISOString(),
          ...((execution as any).priority_cohort === 'new_today' && { priority_cohort: 'in_flight' }),
        },
        completedReason: 'already_invited_by_other_campaign',
      } : {});
      return;
    }
  }

  // 8. Cooldown guard (LinkedIn only)
  if (currentStep.step_type === 'linkedin_message' || currentStep.step_type === 'linkedin_invitation') {
    const twoMinAgo = new Date(Date.now() - 120_000).toISOString();
    const { data: recentSend } = await (supabase
      .from('unipile_step_results')
      .select('id')
      .eq('execution_id', execution_id)
      .eq('step_type', currentStep.step_type)
      .eq('status', 'success')
      .gt('created_at', twoMinAgo) as any).maybeSingle();

    if (recentSend) {
      const deferUntil = new Date(Date.now() + 120_000).toISOString();
      await supabase.from('unipile_sequence_executions')
        .update({ next_execution_at: deferUntil, updated_at: new Date().toISOString() })
        .eq('id', execution_id);
      console.log(`⏳ Cooldown guard for ${execution_id}, deferred 120s`);
      return;
    }
  }

  // 9. Reply guard: if the lead already replied, completing this execution is the right
  // outcome — don't send another message on top of their reply. Defense-in-depth for
  // the edge case where the webhook was down or a race occurred between campaign resume
  // and the worker picking up the job (webhook fixed on Lovable side but this catches misses).
  if (SENDING_STEP_TYPES.includes(currentStep.step_type)) {
    const { data: existingReply } = await (supabase
      .from('unipile_message_events')
      .select('id')
      .eq('execution_id', execution_id)
      .eq('event_type', 'message_received')
      .limit(1) as any).maybeSingle();

    if (existingReply) {
      console.log(`⏹️ [${execution_id}] Reply already received (event ${existingReply.id}), marking completed`);
      await supabase.from('unipile_sequence_executions')
        .update({
          status: 'completed',
          completed_at: new Date().toISOString(),
          completed_reason: 'replied',
          updated_at: new Date().toISOString(),
        })
        .eq('id', execution_id);
      return;
    }
  }

  // 10. Email missing-address guard
  // Must run before daily-limit increment and before any Unipile API call.
  // Contact records often have no email; skip cleanly rather than burning retries.
  if (currentStep.step_type === 'email') {
    const emailAddr = (lead?.email as string | null | undefined)?.trim();
    if (!emailAddr) {
      console.log(`⏭️ [${execution_id}] No email address, skipping email step`);
      await stepResultWriter.add({
        execution_id,
        step_id: currentStep.id,
        lead_id: (execution as any).lead_id,
        contact_id: (execution as any).contact_id,
        step_type: 'email',
        status: 'skipped',
        error_message: 'No email address (contact)',
      });
      await stepResultWriter.flush();

      const skipNextStepId = await getNextStepId(currentStep.id);
      const skipLogEntry = {
        step_id: currentStep.id,
        step_type: 'email',
        action: 'skipped',
        executed_at: new Date().toISOString(),
        result: { reason: 'no_email_address' },
      };

      if (skipNextStepId) {
        const skipNextStep = steps.find((s: any) => s.id === skipNextStepId);
        let skipNextExecAt: Date = new Date();
        if (skipNextStep?.step_type === 'delay') {
          const dv = skipNextStep.configuration?.delay_value || skipNextStep.delay_value || 1;
          const du = skipNextStep.configuration?.delay_unit || skipNextStep.delay_unit || 'days';
          const rawDate = new Date(Date.now() + calculateDelay(dv, du));
          if (du === 'days' && sequence?.scheduled_start_time) {
            const tz = sequence.timezone || 'UTC';
            const [sH, sM] = sequence.scheduled_start_time.split(':').map(Number);
            const targetDayStr = rawDate.toLocaleDateString('en-CA', { timeZone: tz });
            skipNextExecAt = convertToUTC(targetDayStr, sH, sM, tz);
          } else {
            skipNextExecAt = rawDate;
          }
        }
        skipNextExecAt = await enforceTimeWindow(skipNextExecAt, sequence);
        await supabase.from('unipile_sequence_executions')
          .update({
            current_step_id: skipNextStepId,
            next_execution_at: skipNextExecAt.toISOString(),
            execution_log: [...executionLog, skipLogEntry],
            updated_at: new Date().toISOString(),
          })
          .eq('id', execution_id);
        console.log(`➡️ [${execution_id}] Skipped email step, advanced to ${skipNextStepId}`);
      } else {
        await supabase.from('unipile_sequence_executions')
          .update({
            status: 'completed',
            execution_log: [...executionLog, skipLogEntry],
            updated_at: new Date().toISOString(),
          })
          .eq('id', execution_id);
        console.log(`✅ [${execution_id}] Skipped email step, execution completed (no next step)`);
      }
      return;
    }
  }

  // 11. Daily limit GATE (dry-run). We only credit the counter AFTER a confirmed
  // send (see step 12b), so a stalled/hung/failed/phantom send can never inflate it.
  // NOTE: preIncremented* below are now referenced only by the inert legacy rollback
  // blocks (they stay null), and are safe to delete in a follow-up cleanup.
  let preIncrementedAccountId: string | null = null;
  let preIncrementedMessageType: string | null = null;
  let creditAccountId: string | null = null;
  let creditMessageType: string | null = null;

  if (SENDING_STEP_TYPES.includes(currentStep.step_type)) {
    const messageType = currentStep.step_type === 'email' ? 'emails'
      : currentStep.step_type === 'linkedin_invitation' ? 'linkedin_invitations' : 'linkedin_messages';

    const accountId = currentStep.step_type === 'email'
      ? (assignedEmailAccountId || currentStep.configuration?.account_id)
      : (assignedLinkedInAccountId || currentStep.configuration?.account_id);

    const defaultLimit = messageType === 'linkedin_invitations' ? 30 : 50;

    if (accountId) {
      // Dry-run: checks subscription + per-account cap WITHOUT incrementing.
      const { data: limitResult, error: limitError } = await supabase.rpc('check_and_increment_daily_limit', {
        p_account_id: accountId,
        p_message_type: messageType,
        p_max_default: currentStep.configuration?.daily_limit || defaultLimit,
        p_dry_run: true,
      });
      if (limitError) {
        console.error(`❌ [${execution_id}] check_and_increment_daily_limit RPC failed (${messageType}):`, limitError.message);
      }
      console.log(`📊 Daily limit check result for ${execution_id} (${messageType}): ${JSON.stringify(limitResult)}`);

      if (limitResult && !limitResult.allowed) {
        // Reschedule WITHIN today's active window if there's still time —
        // an account-cap raise or another sequence freeing headroom can
        // unblock these execs the same day. Falls through to "next active
        // day" only if we'd land past the window's end-of-day grace.
        const nextTime = await capRetryReschedule(execution, accountId, messageType, defaultLimit);
        await supabase.from('unipile_sequence_executions')
          .update({ next_execution_at: nextTime, updated_at: new Date().toISOString() })
          .eq('id', execution_id);
        console.log(`📅 Daily limit reached for ${execution_id}, rescheduled to ${nextTime}`);
        return;
      }

      if (limitResult?.allowed) {
        // Remember what to credit AFTER the send actually succeeds (step 12b).
        creditAccountId = accountId;
        creditMessageType = messageType;
      }
    }
  }

  // 10. Pre-step verification (LinkedIn message only)
  if (currentStep.step_type === 'linkedin_message') {
    const hasPriorInvitation = steps.some((s: any) =>
      s.step_type === 'linkedin_invitation' &&
      executionLog.some((l: any) => l.step_id === s.id && l.action === 'completed')
    );

    if (hasPriorInvitation) {
      const { data: acceptedEvent } = await (supabase
        .from('unipile_message_events')
        .select('id')
        .eq('execution_id', execution_id)
        .eq('event_type', 'invitation_accepted') as any).maybeSingle();

      if (!acceptedEvent) {
        await invokeEdgeFunction('verify-linkedin-connection', { execution_id });
      }
    }
  }

  // 11. Execute step
  let stepResult: any = null;
  let stepError: string | null = null;
  let nextStepId: string | null = null;
  let executedAt: string | null = null; // captured right after API responds

  try {
    switch (currentStep.step_type) {
      case 'linkedin_invitation': {
        const cfg = currentStep.configuration || {};
        const accountId = assignedLinkedInAccountId || cfg.account_id;
        if (!accountId) throw new Error('Missing required LinkedIn account');

        // Same-account dedupe. If another sequence already invited this person
        // from this account, LinkedIn rejects a second invite (422) and the lead
        // would be burned here. Reuse that invite instead and continue the
        // sequence: follow-ups wait for it to be accepted. Email is never
        // affected — this only runs at a LinkedIn invitation step.
        const priorInvite = await findPriorInvitation(
          execution_id, accountId, (execution as any).unipile_sequence_id, lead?.linkedin,
        );
        if (priorInvite) {
          console.log(
            `♻️ [${execution_id}] already invited from this account by sequence ${priorInvite.sequence_id} ` +
              `at ${priorInvite.invited_at} — reusing that invite, not sending another`,
          );
          // Result row first (skipped: no send happened here) so a retry takes the
          // duplicate guard instead of re-running this step.
          await stepResultWriter.add({
            execution_id,
            step_id: currentStep.id,
            lead_id: (execution as any).lead_id,
            contact_id: (execution as any).contact_id,
            step_type: 'linkedin_invitation',
            status: 'skipped',
            error_message: null,
            unipile_message_id: priorInvite.invitation_id,
            unipile_chat_id: null,
            executed_at: new Date().toISOString(),
            response_data: {
              reason: 'already_invited_by_other_campaign',
              source_sequence_id: priorInvite.sequence_id,
              source_step_result_id: priorInvite.step_result_id,
              invitation_id: priorInvite.invitation_id,
              invited_at: priorInvite.invited_at,
            },
          });
          await stepResultWriter.flush();
          await advancePastHandledStep(
            execution_id, execution, currentStep, sequence,
            [...executionLog, buildReusedInvitationEntry(currentStep, priorInvite)],
            {
              // The lead is in motion (invited by this account), so it must not
              // keep re-claiming a daily first-touch slot. The first-touch trigger
              // only fires on sends, so set it here.
              extra: {
                first_touch_done: true,
                first_touch_at: (execution as any).first_touch_at ?? new Date().toISOString(),
                ...((execution as any).priority_cohort === 'new_today' && { priority_cohort: 'in_flight' }),
              },
              completedReason: 'already_invited_by_other_campaign',
            },
          );
          return;
        }

        const result = await sendLinkedInInvitation({
          account_id: accountId,
          lead,
          message: cfg.message_body || cfg.message || '',
        });

        // Always capture result so webhook fields are persisted even on failure
        stepResult = result;
        if (result.success) executedAt = new Date().toISOString();

        if (result.success) {
          nextStepId = await getNextStepId(currentStep.id);
        } else {
          stepError = result.error || 'Unknown error';
          if (result.error?.toLowerCase().includes('already connected')) {
            const reroute = await checkAndRerouteFromConditional(executionLog, steps);
            if (reroute) {
              nextStepId = reroute;
              stepError = null;
            } else if (isFirstStep) {
              await supabase.from('unipile_sequence_executions')
                .update({ status: 'completed', updated_at: new Date().toISOString() })
                .eq('id', execution_id);
              if (preIncrementedAccountId) {
                try {
                  await supabase.rpc('rollback_daily_limit_increment', {
                    p_account_id: preIncrementedAccountId,
                    p_action_type: preIncrementedMessageType,
                    p_date: new Date().toISOString().split('T')[0],
                  });
                } catch (e: any) {
                  console.warn(`⚠️ Failed to rollback daily limit for ${preIncrementedAccountId}:`, e.message);
                }
              }
              return;
            }
          }
        }
        break;
      }

      case 'linkedin_message': {
        const cfg = currentStep.configuration || {};
        const accountId = assignedLinkedInAccountId || cfg.account_id;
        if (!accountId) throw new Error('Missing required LinkedIn account');

        const isFollowUp = isLinkedInMessageFollowUp(steps, executionLog, currentStep.id);

        // Hydrate chat_id for follow-ups when it is missing from the execution row.
        // Queries prior successful step results for this execution that captured a chat_id.
        let chatId: string | undefined = (execution as any).chat_id || cfg.chat_id;
        if (isFollowUp && !chatId) {
          const { data: priorResultWithChat } = await (supabase
            .from('unipile_step_results')
            .select('unipile_chat_id')
            .eq('execution_id', execution_id)
            .eq('status', 'success')
            .not('unipile_chat_id', 'is', null)
            .order('executed_at', { ascending: false })
            .limit(1) as any).maybeSingle();

          if (priorResultWithChat?.unipile_chat_id) {
            chatId = priorResultWithChat.unipile_chat_id;
            // Persist back so subsequent steps in this execution don't re-resolve.
            await supabase.from('unipile_sequence_executions')
              .update({ chat_id: chatId, updated_at: new Date().toISOString() })
              .eq('id', execution_id);
            console.log(`🔧 [${execution_id}] Hydrated chat_id from prior step results: ${chatId}`);
          }
        }

        // ── Acceptance gate: regular (non-InMail) follow-up messages ─────────
        // A normal follow-up message can only land on a 1st-degree connection.
        // If this message follows an invitation the lead hasn't accepted yet,
        // DEFER and re-check later instead of firing a doomed attempt (which
        // would phantom-skip and waste a LinkedIn action + an orchestrator
        // dispatch slot). Bounded to ACCEPTANCE_MAX_WAIT_MS from the invite;
        // past that we fall through to the normal send (which phantom-guards and
        // advances), so a never-accepter still progresses and a genuine
        // connection is never permanently skipped. Fail-open: a check error or a
        // "connected" result both fall through to the send below. InMail can
        // reach non-connections, so it bypasses the gate entirely.
        if (isFollowUp && !(cfg.use_inmail || false)) {
          try {
            const lastInviteMs = lastInvitationAtFromLog(executionLog);
            if (lastInviteMs && Date.now() - lastInviteMs < ACCEPTANCE_MAX_WAIT_MS) {
              const { data: acceptedEvt } = await (supabase
                .from('unipile_message_events')
                .select('id')
                .eq('execution_id', execution_id)
                .eq('event_type', 'invitation_accepted') as any).maybeSingle();
              if (!acceptedEvt) {
                const conn = await checkConnection({ account_id: accountId, lead });
                if (conn?.success && conn.connected === false) {
                  const recheckAt = new Date(Date.now() + acceptanceRecheckDelayMs(Date.now() - lastInviteMs)).toISOString();
                  await supabase.from('unipile_sequence_executions')
                    .update({
                      next_execution_at: recheckAt,
                      // Rechecks are not time-critical: rank them below fresh
                      // first-touches (cohortPriority: low_priority = 7) so a
                      // large pending-invite pool can't monopolise the account.
                      // Restored to in_flight when the lead moves on.
                      priority_cohort: 'low_priority',
                      execution_log: [...executionLog, {
                        step_id: currentStep.id,
                        step_type: 'linkedin_message',
                        action: 'waiting_for_acceptance',
                        executed_at: new Date().toISOString(),
                      }],
                      updated_at: new Date().toISOString(),
                    })
                    .eq('id', execution_id);
                  console.log(`⏳ [${execution_id}] follow-up message deferred — invite not accepted yet; recheck ${recheckAt}`);
                  return;
                }
                // Connected (send) or check failed (fail-open → send). Reuse a
                // chat_id the connection check resolved, if we don't have one.
                if (conn?.connected && (conn as any).chat_id && !chatId) chatId = (conn as any).chat_id;
              }
            }
          } catch (gateErr: any) {
            // Fail-open: never let the gate block a send. Worst case we attempt
            // a send that the phantom guard handles, exactly as before this gate.
            console.warn(`⚠️ [${execution_id}] acceptance gate errored, proceeding to send:`, gateErr?.message);
          }
        }

        const result = await sendLinkedInMessage({
          account_id: accountId,
          lead,
          message: cfg.message_body || cfg.message || '',
          use_inmail: cfg.use_inmail || false,
          chat_id: chatId,
          // Prevent the invite endpoint from being called on follow-up steps — invites there
          // are always phantoms (the connection already exists).
          allowInviteFallback: !isFollowUp,
        });

        // Not-connected guard: the recipient isn't a 1st-degree connection (invite not
        // accepted yet, or they disconnected so the stored chat 404s). Defer and re-check
        // later instead of recording a failed send. Covers the cases the pre-send
        // acceptance gate can't see (e.g. a follow-up with no prior invitation in-log).
        if ((result as any)?.notConnected) {
          const inviteMs = lastInvitationAtFromLog(executionLog);
          const recheckAt = new Date(
            Date.now() + acceptanceRecheckDelayMs(inviteMs ? Date.now() - inviteMs : null),
          ).toISOString();
          await supabase.from('unipile_sequence_executions')
            .update({
              next_execution_at: recheckAt,
              priority_cohort: 'low_priority', // see acceptance gate above
              execution_log: [...executionLog, {
                step_id: currentStep.id,
                step_type: 'linkedin_message',
                action: 'waiting_for_acceptance',
                reason: 'recipient_not_connected',
                executed_at: new Date().toISOString(),
              }],
              updated_at: new Date().toISOString(),
            })
            .eq('id', execution_id);
          console.log(`⏳ [${execution_id}] message recipient not connected; deferred to ${recheckAt}`);
          return;
        }

        // Phantom guard: invitation_id with no message_id / chat_id means the sender fell
        // back to the LinkedIn invitation endpoint instead of sending a real message.
        // Mark the step skipped, roll back the daily counter, and advance normally.
        if (isPhantomMessageResult(result)) {
          console.warn(`⚠️ [${execution_id}] Phantom message guard: got invitation_id only, skipping step`);

          await stepResultWriter.add({
            execution_id,
            step_id: currentStep.id,
            lead_id: (execution as any).lead_id,
            contact_id: (execution as any).contact_id,
            step_type: 'linkedin_message',
            status: 'skipped',
            error_message: null,
            unipile_message_id: null,
            unipile_chat_id: null,
            executed_at: new Date().toISOString(),
            response_data: {
              note: 'phantom_message_guard',
              invitation_id: result.invitation_id,
              provider_id: result.provider_id || null,
            },
          });
          await stepResultWriter.flush();

          if (preIncrementedAccountId) {
            try {
              await supabase.rpc('rollback_daily_limit_increment', {
                p_account_id: preIncrementedAccountId,
                p_action_type: preIncrementedMessageType,
                p_date: new Date().toISOString().split('T')[0],
              });
              console.log(`↩️ [${execution_id}] Daily limit rolled back (phantom_message_guard)`);
            } catch (e: any) {
              console.warn(`⚠️ Failed to rollback daily limit for ${preIncrementedAccountId}:`, e.message);
            }
          }

          // Advance per skip semantics — same logic as the normal success advance path.
          const skipNextStepId = await getNextStepId(currentStep.id);
          const skipLogEntry = {
            step_id: currentStep.id,
            step_type: 'linkedin_message',
            action: 'skipped',
            reason: 'phantom_message_guard',
            executed_at: new Date().toISOString(),
          };

          if (skipNextStepId) {
            const skipNextStep = steps.find((s: any) => s.id === skipNextStepId);
            let skipNextExecAt: Date = new Date();
            if (skipNextStep?.step_type === 'delay') {
              const dv = skipNextStep.configuration?.delay_value || skipNextStep.delay_value || 1;
              const du = skipNextStep.configuration?.delay_unit || skipNextStep.delay_unit || 'days';
              const rawDate = new Date(Date.now() + calculateDelay(dv, du));
              if (du === 'days' && sequence?.scheduled_start_time) {
                const tz = sequence.timezone || 'UTC';
                const [sH, sM] = sequence.scheduled_start_time.split(':').map(Number);
                const targetDayStr = rawDate.toLocaleDateString('en-CA', { timeZone: tz });
                skipNextExecAt = convertToUTC(targetDayStr, sH, sM, tz);
              } else {
                skipNextExecAt = rawDate;
              }
            }
            skipNextExecAt = await enforceTimeWindow(skipNextExecAt, sequence);

            await supabase.from('unipile_sequence_executions')
              .update({
                current_step_id: skipNextStepId,
                next_execution_at: skipNextExecAt.toISOString(),
                execution_log: [...executionLog, skipLogEntry],
                ...((execution as any).priority_cohort === 'low_priority' && { priority_cohort: 'in_flight' }),
                updated_at: new Date().toISOString(),
              })
              .eq('id', execution_id);
            console.log(`➡️ [${execution_id}] Advanced past phantom step to ${skipNextStepId}`);
          } else {
            await supabase.from('unipile_sequence_executions')
              .update({
                status: 'completed',
                execution_log: [...executionLog, skipLogEntry],
                updated_at: new Date().toISOString(),
              })
              .eq('id', execution_id);
            console.log(`✅ [${execution_id}] Execution completed after phantom step (no next step)`);
          }

          return; // exits try block → finally releases claim
        }

        if (result.success) {
          stepResult = result;
          executedAt = new Date().toISOString();
          nextStepId = await getNextStepId(currentStep.id);
        } else {
          stepError = result.error || 'Unknown error';
          if (result.error?.toLowerCase().includes('already connected') || result.error?.toLowerCase().includes('not connected')) {
            const reroute = await checkAndRerouteFromConditional(executionLog, steps);
            if (reroute) { nextStepId = reroute; stepError = null; }
          }
        }
        break;
      }

      case 'email': {
        const cfg = currentStep.configuration || {};
        const accountId = assignedEmailAccountId || cfg.account_id;
        if (!accountId) throw new Error('Missing required email account');

        // ── Reconciliation: a prior attempt for THIS step returned an ambiguous
        // result (gateway timeout / 5xx / network error). Before we ever re-send,
        // ask Unipile whether it actually went out. This is what makes the email
        // send idempotent under re-dispatch (orchestrator, scheduler, stalled job).
        const unconfirmedEntries = executionLog.filter(
          (l: any) => l.step_id === currentStep.id && l.action === 'email_send_unconfirmed'
        );
        const lastUnconfirmed = unconfirmedEntries[unconfirmedEntries.length - 1];
        if (lastUnconfirmed) {
          const verify = await verifyEmailSent({
            account_id: accountId,
            recipientEmail: lead.email,
            subject: lastUnconfirmed.subject || cfg.subject || '',
            sentAfterISO: lastUnconfirmed.executed_at,
          });
          if (verify.delivered) {
            // It WAS delivered — confirm without re-sending, then advance normally.
            console.log(`✅ [${execution_id}] email reconciled as DELIVERED (${verify.reason}, provider_id=${verify.provider_id || 'unknown'}) — not re-sending`);
            stepResult = {
              success: true,
              provider_id: verify.provider_id || null,
              tracking_id: null,
              subject: lastUnconfirmed.subject || cfg.subject || '',
              was_reply: !!lastUnconfirmed.was_reply,
              reconciled: true,
            };
            executedAt = lastUnconfirmed.executed_at || new Date().toISOString();
            nextStepId = await getNextStepId(currentStep.id);
            break; // → records success step_result, credits limit, advances
          }
          if (unconfirmedEntries.length >= MAX_EMAIL_RECONCILE) {
            // Verified NOT delivered after repeated attempts — stop, surface as failed.
            console.log(`❌ [${execution_id}] email unconfirmed & not found in Sent after ${unconfirmedEntries.length} attempts — completing as failed`);
            stepError = `email delivery unconfirmed after ${unconfirmedEntries.length} attempts`;
            break; // → failure block → completed_reason 'email_failed'
          }
          console.log(`🔁 [${execution_id}] prior email send unconfirmed & not found in Sent (attempt ${unconfirmedEntries.length}/${MAX_EMAIL_RECONCILE}) — re-sending`);
          // fall through to (re)send below
        }

        let inReplyToMessageId: string | undefined;
        let originalSubject: string | undefined;

        if (cfg.is_follow_up) {
          const { data: firstEmailResult } = await (supabase
            .from('unipile_step_results')
            .select('response_data')
            .eq('execution_id', execution_id)
            .eq('status', 'success')
            .eq('step_type', 'email')
            .not('response_data->provider_id', 'is', null)
            .order('executed_at', { ascending: true })
            .limit(1) as any).maybeSingle();

          if (firstEmailResult?.response_data) {
            inReplyToMessageId = firstEmailResult.response_data.provider_id;
            originalSubject = firstEmailResult.response_data.subject;
          }
          // If no previous email found, send as new (not a reply)
          console.log(`📧 [${execution_id}] step=${currentStep.id} is_follow_up=true previous_found=${!!firstEmailResult} in_reply_to=${inReplyToMessageId || 'none'} original_subject="${originalSubject || 'none'}" final_subject="${cfg.subject || ''}"`);
        }

        // Follow-up with no threading data and no subject: legacy campaign migrated from edge
        // function. The step config has subject: null (by design — follow-ups inherit the thread
        // subject). Fetch it from the first email step's configuration so we can send as a new
        // email rather than crashing.
        let emailSubject: string = cfg.subject || '';
        if (!emailSubject.trim() && !inReplyToMessageId) {
          const { data: firstEmailStep } = await (supabase
            .from('unipile_sequence_steps')
            .select('configuration')
            .eq('unipile_sequence_id', execution.unipile_sequence_id)
            .eq('step_type', 'email')
            .order('step_order', { ascending: true })
            .limit(1) as any).maybeSingle();

          if (firstEmailStep?.configuration?.subject) {
            emailSubject = firstEmailStep.configuration.subject;
            console.log(`📧 [${execution_id}] Legacy follow-up: no subject in step config and no prior email result found — using fallback subject from first email step: "${emailSubject}"`);
          }
          // If still empty, sendEmail will return the 'Missing required subject' error naturally
        }

        // Unsubscribe footer is a per-campaign opt-in stored on the sequence.
        // Only build a context when it's on AND the client is resolvable, so a
        // half-configured campaign sends a normal email instead of failing.
        const optOutCfg = (sequence?.configuration as any)?.email_opt_out;
        const optOut =
          optOutCfg?.enabled === true && sequence?.client_id
            ? {
                enabled: true,
                text: typeof optOutCfg.text === 'string' ? optOutCfg.text : undefined,
                sequenceId: execution.unipile_sequence_id,
                clientId: sequence.client_id,
                contactId,
                leadId,
              }
            : undefined;

        const result = await sendEmail({
          account_id: accountId,
          lead,
          subject: emailSubject,
          body: cfg.body || '',
          use_html: cfg.use_html || false,
          in_reply_to_message_id: inReplyToMessageId,
          original_subject: originalSubject,
          opt_out: optOut,
        });

        if (result.success) {
          stepResult = result;
          executedAt = new Date().toISOString();
          nextStepId = await getNextStepId(currentStep.id);
        } else if (result.indeterminate) {
          // Ambiguous outcome (gateway timeout / 5xx / network error): the message
          // MAY have been delivered. Do NOT fail, do NOT advance, do NOT re-send now.
          // Record an unconfirmed marker + reschedule so a later run verifies against
          // the Sent folder before confirming or re-sending. No step_result row is
          // written here, so nothing downstream treats this as success or failure.
          const reconcileAt = new Date(Date.now() + EMAIL_RECONCILE_DELAY_MS).toISOString();
          await supabase.from('unipile_sequence_executions')
            .update({
              next_execution_at: reconcileAt,
              execution_log: [...executionLog, {
                step_id: currentStep.id,
                step_type: 'email',
                action: 'email_send_unconfirmed',
                executed_at: new Date().toISOString(),
                subject: emailSubject,
                was_reply: !!inReplyToMessageId,
                http_status: result.httpStatus ?? null,
                error: result.error ?? null,
                attempt: (executionLog.filter((l: any) => l.step_id === currentStep.id && l.action === 'email_send_unconfirmed').length) + 1,
              }],
              updated_at: new Date().toISOString(),
            })
            .eq('id', execution_id);
          console.log(`🟡 [${execution_id}] email send INDETERMINATE (${result.error}) — will verify & reconcile in ${EMAIL_RECONCILE_DELAY_MS / 1000}s (no re-send yet)`);
          return; // exit cleanly; claim released in finally
        } else {
          // Keep the failed result so its provider_error reaches the step_result
          // row. Previously stepResult stayed null on failure, so `response_data`
          // was never populated and every rejection was unexplainable after the
          // fact — see the 64 rows that recorded only "Unprocessable Entity".
          stepResult = result;
          stepError = result.error || 'Unknown error';
          // 422 on a follow-up means threading data was rejected — pause so data can be corrected
          if (cfg.is_follow_up && (stepError.includes('422') || stepError.includes('Unprocessable'))) {
            stepError = `follow_up_threading_rejected: ${stepError}`;
          }
        }
        break;
      }

      case 'delay': {
        const cfg = currentStep.configuration || {};
        const delayValue = cfg.delay_value || currentStep.delay_value || 1;
        const delayUnit = cfg.delay_unit || currentStep.delay_unit || 'days';
        const delayMs = calculateDelay(delayValue, delayUnit);

        // Verify delay was actually served (use execution_log anchor, NOT updated_at)
        const lastEntry = executionLog[executionLog.length - 1];
        const anchorTime = lastEntry?.executed_at ? new Date(lastEntry.executed_at).getTime() : null;

        if (anchorTime) {
          const elapsed = Date.now() - anchorTime;
          if (elapsed < delayMs * 0.9) {
            const remaining = delayMs - elapsed;
            const nextExecAt = new Date(Date.now() + remaining).toISOString();
            await supabase.from('unipile_sequence_executions')
              .update({ next_execution_at: nextExecAt, updated_at: new Date().toISOString() })
              .eq('id', execution_id);
            console.log(`⏳ Delay not served for ${execution_id}, rescheduling in ${Math.round(remaining / 1000)}s`);
            return;
          }
        }

        const delayLogEntry = {
          step_id: currentStep.id,
          step_type: 'delay',
          action: 'completed',
          executed_at: new Date().toISOString(),
        };

        const delayNextStepId = await getNextStepId(currentStep.id);

        if (delayNextStepId) {
          const nextStep = steps.find((s: any) => s.id === delayNextStepId);
          let nextExecAt: Date = new Date();
          if (nextStep?.step_type === 'delay') {
            const nv = nextStep.configuration?.delay_value || nextStep.delay_value || 1;
            const nu = nextStep.configuration?.delay_unit || nextStep.delay_unit || 'days';
            const rawDate = new Date(Date.now() + calculateDelay(nv, nu));
            if (nu === 'days' && sequence?.scheduled_start_time) {
              const tz = sequence.timezone || 'UTC';
              const [sH, sM] = sequence.scheduled_start_time.split(':').map(Number);
              const targetDayStr = rawDate.toLocaleDateString('en-CA', { timeZone: tz }); // YYYY-MM-DD
              nextExecAt = convertToUTC(targetDayStr, sH, sM, tz);
            } else {
              nextExecAt = rawDate;
            }
          }
          nextExecAt = await enforceTimeWindow(nextExecAt, sequence);

          await supabase.from('unipile_sequence_executions')
            .update({
              current_step_id: delayNextStepId,
              next_execution_at: nextExecAt.toISOString(),
              execution_log: [...executionLog, delayLogEntry],
              updated_at: new Date().toISOString(),
            })
            .eq('id', execution_id);
        } else {
          await supabase.from('unipile_sequence_executions')
            .update({
              status: 'completed',
              execution_log: [...executionLog, delayLogEntry],
              updated_at: new Date().toISOString(),
            })
            .eq('id', execution_id);
        }
        return;
      }

      case 'conditional': {
        const cfg = currentStep.configuration || {};
        const conditionType = cfg.condition_type || 'already_connected';
        const accountId = assignedLinkedInAccountId || cfg.account_id;

        let conditionMet = false;
        let chatId: string | undefined;

        if (conditionType === 'already_connected' && accountId && lead) {
          const connResult = await checkConnection({ account_id: accountId, lead });
          conditionMet = connResult.connected;
          chatId = connResult.chat_id;
        } else if (conditionType === 'has_email') {
          // Pure local check — no LinkedIn account or API call needed.
          const emailAddr = (lead?.email as string | null | undefined)?.trim();
          conditionMet = !!emailAddr;
          console.log(`📧 [${execution_id}] has_email check: ${conditionMet ? 'YES' : 'NO'}`);
        } else if (conditionType === 'check_connection' && accountId) {
          let isContact = false;
          let relationError: string | undefined;
          let checkProviderId: string | undefined;

          try {
            // Resolve the contact's LinkedIn URL
            const linkedInUrl: string | null =
              lead?.linkedin || lead?.linkedin_url || null;

            const profileIdMatch = linkedInUrl?.match(/linkedin\.com\/in\/([^/?#]+)/i);
            const linkedinProfileId = profileIdMatch ? profileIdMatch[1] : null;

            if (!linkedinProfileId) {
              relationError = 'No LinkedIn URL found for contact';
            } else {
              const { data: accountRow } = await supabase
                .from('unipile_accounts')
                .select('provider_account_id, account_id, status')
                .eq('id', accountId)
                .single();

              if (!accountRow || accountRow.status !== 'active') {
                relationError = `Account not found or not active: ${accountId}`;
              } else {
                const apiUrl = config.unipile.apiUrl;
                const unipileAccountId = accountRow.account_id;

                // Check connection via Relation API
                const res = await unipileFetch(
                  `${apiUrl}/api/v1/users/${accountRow.provider_account_id}/relation/${linkedinProfileId}`,
                  { headers: { 'X-API-KEY': config.unipile.apiKey } }
                );
                const data = await res.json().catch(() => null);

                if (!res.ok) {
                  relationError = data?.error || `Relation API failed: ${res.status}`;
                } else {
                  isContact = data?.is_contact === true;
                }

                // When connected, resolve provider_id and find existing chat_id
                if (isContact && unipileAccountId) {
                  try {
                    const profileRes = await unipileFetch(
                      `${apiUrl}/api/v1/users/${linkedinProfileId}?account_id=${unipileAccountId}`,
                      { headers: { 'X-API-KEY': config.unipile.apiKey } }
                    );
                    const profileData = await profileRes.json().catch(() => null);
                    checkProviderId = profileData?.id || profileData?.provider_id;

                    if (checkProviderId) {
                      // Search chats: max 100, 5 pages of 20
                      const pageSize = 20;
                      let page = 1;
                      let fetched = 0;

                      while (fetched < 100) {
                        const chatsUrl = `${apiUrl}/api/v1/chats?account_id=${unipileAccountId}&provider=LINKEDIN&limit=${pageSize}&page=${page}`;
                        const chatsRes = await unipileFetch(chatsUrl, { headers: { 'X-API-KEY': config.unipile.apiKey } });
                        const chatsData = await chatsRes.json().catch(() => null);
                        const chats: any[] = chatsData?.items || chatsData?.chats || [];

                        const match = chats.find((c: any) => c.attendee_provider_id === checkProviderId);
                        if (match) {
                          chatId = match.id;
                          break;
                        }

                        fetched += chats.length;
                        if (chats.length < pageSize) break;
                        page++;
                      }
                    }
                  } catch (chatErr: any) {
                    console.warn(`[check_connection] Chat lookup failed (non-critical):`, chatErr.message);
                  }
                }
              }
            }
          } catch (err: any) {
            relationError = err.message || 'Unexpected error during check_connection';
            console.error(`❌ check_connection error for ${execution_id}:`, err);
          }

          conditionMet = isContact;

          await stepResultWriter.add({
            execution_id,
            step_id: currentStep.id,
            lead_id: (execution as any).lead_id,
            contact_id: (execution as any).contact_id,
            step_type: 'conditional',
            status: 'success',
            error_message: null,
            response_data: {
              condition_result: isContact ? 'yes' : 'no',
              is_contact: isContact,
              provider_id: checkProviderId || null,
              chat_id: chatId || null,
              ...(relationError ? { error: relationError } : {}),
            },
          });
        }

        const handle = conditionMet ? 'yes' : 'no';
        // Not maybeSingle(): the builder's handle safety-net can save two edges
        // on the same handle, and maybeSingle() turns that into `null` — which
        // used to look identical to "no edge exists" and silently completed the
        // lead. Take the first edge and warn instead of dropping the lead.
        const { data: condEdges } = await supabase
          .from('unipile_sequence_edges')
          .select('target_step_id')
          .eq('source_step_id', currentStep.id)
          .eq('source_handle', handle);

        const condEdge = (condEdges ?? [])[0] as { target_step_id: string } | undefined;
        if ((condEdges?.length ?? 0) > 1) {
          console.warn(
            `⚠️ [${execution_id}] conditional ${currentStep.id} has ${condEdges!.length} '${handle}' edges — taking the first`,
          );
        }

        const condLogEntry = {
          step_id: currentStep.id,
          step_type: 'conditional',
          action: `condition_${handle}`,
          executed_at: new Date().toISOString(),
          result: { conditionMet, chat_id: chatId },
        };

        if (condEdge?.target_step_id) {
          const nextExecAt = await enforceTimeWindow(new Date(), sequence);
          await supabase.from('unipile_sequence_executions')
            .update({
              current_step_id: condEdge.target_step_id,
              next_execution_at: nextExecAt.toISOString(),
              execution_log: [...executionLog, condLogEntry],
              chat_id: chatId || (execution as any).chat_id,
              updated_at: new Date().toISOString(),
            })
            .eq('id', execution_id);
        } else {
          // Branch not wired: either a deliberate end-of-branch or a builder
          // mistake. Record which handle ran out of graph so the two are
          // distinguishable from a sequence that actually ran to completion.
          console.warn(
            `⚠️ [${execution_id}] conditional ${currentStep.id} has no '${handle}' edge — completing as conditional_no_branch`,
          );
          await supabase.from('unipile_sequence_executions')
            .update({
              status: 'completed',
              completed_at: new Date().toISOString(),
              completed_reason: 'conditional_no_branch',
              execution_log: [...executionLog, {
                ...condLogEntry,
                error: `no outgoing edge for handle '${handle}'`,
              }],
              updated_at: new Date().toISOString(),
            })
            .eq('id', execution_id);
        }
        return;
      }

      case 'linkedin_profile_visit': {
        const cfg = currentStep.configuration || {};
        const accountId = assignedLinkedInAccountId || cfg.account_id;
        if (!accountId) throw new Error('Missing required LinkedIn account');

        const result = await visitProfile({ account_id: accountId, lead });
        stepResult = result;
        if (!result.success) stepError = result.error || 'Profile visit failed';
        nextStepId = await getNextStepId(currentStep.id);
        break;
      }

      case 'linkedin_voice_note': {
        const cfg = currentStep.configuration || {};
        const accountId = assignedLinkedInAccountId || cfg.account_id;
        if (!accountId) throw new Error('Missing required LinkedIn account');

        const result = await sendLinkedInMessage({
          account_id: accountId,
          lead,
          message: cfg.voice_note_text || cfg.message_body || '',
          use_inmail: false,
          chat_id: (execution as any).chat_id,
        });
        stepResult = result;
        if (!result.success) stepError = result.error || 'Voice note failed';
        nextStepId = await getNextStepId(currentStep.id);
        break;
      }

      case 'linkedin_engage_post': {
        const cfg = currentStep.configuration || {};
        const accountId = assignedLinkedInAccountId || cfg.account_id;
        if (!accountId) throw new Error('Missing required LinkedIn account');

        const result = await engagePost({
          account_id: accountId,
          lead,
          action_type: cfg.action_type || 'like',
          comment_text: cfg.comment_text,
        });

        stepResult = result;
        if (!result.success) stepError = result.error || 'Engage post failed';
        nextStepId = await getNextStepId(currentStep.id);
        break;
      }

      case 'linkedin_endorse': {
        const { data: efResult, error: efError } = await invokeEdgeFunction('unipile-endorse-skills', {
          execution_id,
          step_id: currentStep.id,
        });
        stepResult = efResult;
        if (efError) stepError = efError.message || 'Endorse failed';
        nextStepId = await getNextStepId(currentStep.id);
        break;
      }

      default:
        console.warn(`Unknown step type: ${currentStep.step_type}`);
        nextStepId = await getNextStepId(currentStep.id);
        break;
    }
  } catch (err: any) {
    stepError = err.message || 'Unexpected error during step execution';
    console.error(`❌ Step execution error for ${execution_id}:`, err);
  }

  // 11b. Connection-status error short-circuit for LinkedIn steps
  if (stepError && LINKEDIN_CONNECTION_STEP_TYPES.includes(currentStep.step_type) && isConnectionStatusError(stepError)) {
    const completedReason = getConnectionStatusReason(stepError);
    console.log(`🔌 Connection status error for ${execution_id} (${completedReason}): ${stepError}`);

    if (preIncrementedAccountId) {
      try {
        await supabase.rpc('rollback_daily_limit_increment', {
          p_account_id: preIncrementedAccountId,
          p_action_type: preIncrementedMessageType,
          p_date: new Date().toISOString().split('T')[0],
        });
      } catch (e: any) {
        console.warn(`⚠️ Failed to rollback daily limit for ${preIncrementedAccountId}:`, e.message);
      }
    }

    await stepResultWriter.add({
      execution_id,
      step_id: currentStep.id,
      lead_id: (execution as any).lead_id,
      contact_id: (execution as any).contact_id,
      step_type: currentStep.step_type,
      status: 'completed',
      response_data: { completed_reason: completedReason, connection_status_error: true, original_error: stepError },
      error_message: null,
      unipile_message_id: null,
      unipile_chat_id: null,
    });
    await stepResultWriter.flush();

    await supabase.from('unipile_sequence_executions')
      .update({
        status: 'completed',
        completed_at: new Date().toISOString(),
        execution_log: [...executionLog, {
          step_id: currentStep.id,
          step_type: currentStep.step_type,
          action: 'completed_connection_status',
          status: 'completed',
          reason: completedReason,
          executed_at: new Date().toISOString(),
        }],
        updated_at: new Date().toISOString(),
      })
      .eq('id', execution_id);

    console.log(`✅ Execution ${execution_id} completed (connection status: ${completedReason})`);
    return;
  }

  // 12. Record step result
  const stepSuccess = !stepError && stepResult?.success !== false;
  const resultRecord: any = {
    execution_id,
    step_id: currentStep.id,
    lead_id: (execution as any).lead_id,
    contact_id: (execution as any).contact_id,
    step_type: currentStep.step_type,
    status: stepSuccess ? 'success' : 'failed',
    error_message: stepError || null,
    unipile_message_id: stepResult?.provider_id || stepResult?.message_id || null,
    unipile_chat_id: stepResult?.chat_id || null,
    executed_at: executedAt || new Date().toISOString(),
  };

  if (currentStep.step_type === 'email' && stepResult) {
    resultRecord.tracking_id = stepResult.tracking_id || null;
    resultRecord.unipile_message_id = stepResult.provider_id || null;
    resultRecord.response_data = {
      provider_id: stepResult.provider_id,
      tracking_id: stepResult.tracking_id,
      subject: stepResult.subject,
      is_follow_up: !!stepResult.was_reply,
      reply_to: stepResult.in_reply_to_message_id,
      // Present only on a rejected send: HTTP status + raw provider body, so a
      // failure can be diagnosed from the row alone without re-running it.
      ...(stepResult.provider_error ? { provider_error: stepResult.provider_error } : {}),
      ...(stepError ? { error: stepError } : {}),
    };
  }

  if (currentStep.step_type === 'linkedin_invitation') {
    resultRecord.unipile_message_id = stepResult?.invitation_id || null;
    resultRecord.response_data = {
      invitation_id: stepResult?.invitation_id || null,
      chat_id: stepResult?.chat_id || null,
      provider_id: stepResult?.provider_id || null,
      public_identifier: stepResult?.public_identifier || null,
      resolved_profile_url: stepResult?.resolved_profile_url || null,
      sent_from_unipile_account: stepResult?.sent_from_unipile_account || null,
      personalized_message: stepResult?.personalized_message || null,
      ...(stepError ? { error: stepError } : {}),
    };
  }

  if (currentStep.step_type === 'linkedin_engage_post') {
    resultRecord.response_data = {
      provider_id: stepResult?.provider_id || null,
      post_id: stepResult?.post_id || null,
      action: stepResult?.action || null,
      post_preview: stepResult?.post_preview || null,
      ...(stepResult?.comment_text ? { comment_text: stepResult.comment_text } : {}),
      ...(stepResult?.skipped ? { skipped: true, reason: stepResult.reason } : {}),
      ...(stepError ? { error: stepError } : {}),
    };
  }

  if (currentStep.step_type === 'linkedin_message') {
    resultRecord.unipile_message_id = stepResult?.message_id || stepResult?.invitation_id || null;
    resultRecord.response_data = stepResult ? {
      chat_id: stepResult.chat_id || null,
      message_id: stepResult.message_id || null,
      invitation_id: stepResult.invitation_id || null,
      provider_id: stepResult.provider_id || null,
      public_identifier: stepResult.public_identifier || null,
      personalized_message: stepResult.personalized_message || null,
      ...(stepError ? { error: stepError } : {}),
    } : { error: stepError || null };
  }

  await stepResultWriter.add(resultRecord);
  // Flush immediately for sending steps so the secondary idempotency guard
  // (step 8) always finds a step_result in DB before the claim is released.
  // Without this, the BatchWriter's 5s async timer means a re-enqueued job
  // could pass both guards and send a duplicate within that window.
  if (SENDING_STEP_TYPES.includes(currentStep.step_type)) {
    await stepResultWriter.flush();
  }

  // 12b. Credit the daily counter ONLY after a confirmed real send (post-increment).
  // The pre-send check (step 11) is a dry-run gate, so stalls/hangs/phantoms/failures
  // never touch the counter — only a real success increments it. This is the fix for
  // counter inflation that was falsely capping accounts.
  if (stepSuccess && creditAccountId) {
    const creditDefault = creditMessageType === 'linkedin_invitations' ? 30 : 50;
    const { error: creditErr } = await supabase.rpc('check_and_increment_daily_limit', {
      p_account_id: creditAccountId,
      p_message_type: creditMessageType,
      p_max_default: currentStep.configuration?.daily_limit || creditDefault,
    });
    if (creditErr) {
      console.warn(`⚠️ [${execution_id}] daily-limit credit failed (${creditMessageType}):`, creditErr.message);
    }
  }

  // 13. Rollback daily limit on failure (legacy, now inert: nothing is pre-incremented)
  if (!stepSuccess && preIncrementedAccountId) {
    try {
      await supabase.rpc('rollback_daily_limit_increment', {
        p_account_id: preIncrementedAccountId,
        p_action_type: preIncrementedMessageType,
        p_date: new Date().toISOString().split('T')[0],
      });
    } catch (e: any) {
      console.warn(`⚠️ Failed to rollback daily limit for ${preIncrementedAccountId}:`, e.message);
    }
  }

  // 14. Insert message_sent event for email steps (powers inbox/unibox display)
  if (stepSuccess && currentStep.step_type === 'email' && stepResult) {
    await supabase.from('unipile_message_events').insert({
      event_type: 'message_sent',
      unipile_sequence_id: (execution as any).unipile_sequence_id,
      execution_id,
      lead_id: (execution as any).lead_id || null,
      contact_id: (execution as any).contact_id || null,
      original_client_id: sequence?.client_id || null,
      receiving_account_id: assignedEmailAccountId,
      unipile_message_id: stepResult.provider_id || stepResult.tracking_id || null,
      unipile_chat_id: null,
      message_text: stepResult.body || null,
      is_read: true,
      event_data: {
        step_type: 'email',
        step_id: currentStep.id,
        subject: stepResult.subject || null,
        provider_id: stepResult.provider_id || null,
        automated: true,
      },
    });
  }

  // 15. Update chat_id on execution if available
  if (stepResult?.chat_id && stepResult.chat_id !== (execution as any).chat_id) {
    await supabase.from('unipile_sequence_executions')
      .update({ chat_id: stepResult.chat_id })
      .eq('id', execution_id);
  }

  // 15. Handle step failure with retry logic
  if (!stepSuccess) {
    const errMsg = stepError || '';
    const attemptsMade = executionLog.filter(
      (l: any) => l.step_id === currentStep.id && l.action === 'attempt'
    ).length;
    const maxRetries = 3;
    const retryable = isRetryableError(errMsg);
    const nonRetryable = isNonRetryableError(errMsg);

    // Provider outage: hold the lead instead of consuming it. This is its own
    // path rather than an isRetryableError() pattern because the generic retry
    // budget (3 attempts at 1/2/4 minutes) is sized for a blip, and a stale
    // OAuth grant lasts days — all three retries would burn inside 7 minutes
    // and the lead would still be lost. Deferrals are counted separately from
    // 'attempt' so a real outage doesn't eat the ordinary retry budget either.
    if (isProviderUnavailableError(errMsg)) {
      const deferrals = executionLog.filter(
        (l: any) => l.step_id === currentStep.id && l.action === 'provider_unavailable_deferred'
      ).length;

      if (deferrals < MAX_PROVIDER_DEFERRALS) {
        const retryAt = await enforceTimeWindow(
          new Date(Date.now() + PROVIDER_DEFER_MS),
          sequence,
        );
        await supabase.from('unipile_sequence_executions')
          .update({
            next_execution_at: retryAt.toISOString(),
            execution_log: [...executionLog, {
              step_id: currentStep.id,
              step_type: currentStep.step_type,
              action: 'provider_unavailable_deferred',
              error: errMsg,
              deferral: deferrals + 1,
              executed_at: new Date().toISOString(),
            }],
            updated_at: new Date().toISOString(),
          })
          .eq('id', execution_id);
        console.warn(
          `🟠 [${execution_id}] provider unreachable (${errMsg}) — deferral ${deferrals + 1}/${MAX_PROVIDER_DEFERRALS}, retrying at ${retryAt.toISOString()}. The mailbox likely needs reconnecting.`,
        );
        return;
      }

      // Held as long as we sensibly can. Complete with a reason that names the
      // infrastructure fault, so these are trivially findable for replay once
      // the mailbox is reconnected — and never read as a lead-quality outcome.
      await supabase.from('unipile_sequence_executions')
        .update({
          status: 'completed',
          completed_at: new Date().toISOString(),
          completed_reason: `${currentStep.step_type}_provider_unavailable`,
          execution_log: [...executionLog, {
            step_id: currentStep.id, step_type: currentStep.step_type,
            action: 'failed_completed', error: errMsg,
            deferrals_exhausted: deferrals,
            executed_at: new Date().toISOString(),
          }],
          updated_at: new Date().toISOString(),
        })
        .eq('id', execution_id);
      console.error(
        `❌ [${execution_id}] provider still unreachable after ${deferrals} deferrals — completing as ${currentStep.step_type}_provider_unavailable`,
      );
      return;
    }

    if (nonRetryable || !retryable || attemptsMade >= maxRetries) {
      // Every step is gating: exhaust retries → complete with failure reason, never advance
      // Distinct reason for a verified non-delivery so it's surfaced as "needs attention"
      // rather than looking like an ordinary provider rejection.
      const completedReason = errMsg.startsWith('email delivery unconfirmed')
        ? 'email_delivery_unconfirmed'
        : `${currentStep.step_type}_failed`;
      await supabase.from('unipile_sequence_executions')
        .update({
          status: 'completed',
          completed_at: new Date().toISOString(),
          completed_reason: completedReason,
          execution_log: [...executionLog, {
            step_id: currentStep.id, step_type: currentStep.step_type,
            action: 'failed_completed', error: errMsg,
            executed_at: new Date().toISOString(),
          }],
          updated_at: new Date().toISOString(),
        })
        .eq('id', execution_id);
      console.log(`❌ [${execution_id}] Step ${currentStep.step_type} failed (${errMsg}), marking execution completed (${completedReason})`);
    } else {
      // Schedule retry with exponential backoff + jitter
      const retryDelayMs = Math.pow(2, attemptsMade) * 60_000 + Math.random() * 30_000;
      const retryAt = new Date(Date.now() + retryDelayMs).toISOString();
      await supabase.from('unipile_sequence_executions')
        .update({
          next_execution_at: retryAt,
          execution_log: [...executionLog, {
            step_id: currentStep.id, step_type: currentStep.step_type,
            action: 'attempt', error: errMsg, attempt: attemptsMade + 1,
            executed_at: new Date().toISOString(),
          }],
          updated_at: new Date().toISOString(),
        })
        .eq('id', execution_id);
      console.log(`🔄 Retrying ${execution_id} in ${Math.round(retryDelayMs / 1000)}s (attempt ${attemptsMade + 1}/${maxRetries})`);
    }
    return;
  }

  // 16. Advance to next step
  const logEntry = {
    step_id: currentStep.id,
    step_type: currentStep.step_type,
    action: 'completed',
    executed_at: new Date().toISOString(),
    result: stepResult ? {
      provider_id: stepResult.provider_id,
      chat_id: stepResult.chat_id,
      message_id: stepResult.message_id,
    } : undefined,
  };

  if (!nextStepId) {
    await supabase.from('unipile_sequence_executions')
      .update({
        status: 'completed',
        execution_log: [...executionLog, logEntry],
        updated_at: new Date().toISOString(),
      })
      .eq('id', execution_id);
    console.log(`✅ Execution ${execution_id} completed`);
    return;
  }

  // Pre-apply delay if next step is delay type
  const nextStep = steps.find((s: any) => s.id === nextStepId);
  let nextExecAt: Date = new Date();

  if (nextStep?.step_type === 'delay') {
    const dv = nextStep.configuration?.delay_value || nextStep.delay_value || 1;
    const du = nextStep.configuration?.delay_unit || nextStep.delay_unit || 'days';
    const rawDate = new Date(Date.now() + calculateDelay(dv, du));
    if (du === 'days' && sequence?.scheduled_start_time) {
      const tz = sequence.timezone || 'UTC';
      const [sH, sM] = sequence.scheduled_start_time.split(':').map(Number);
      const targetDayStr = rawDate.toLocaleDateString('en-CA', { timeZone: tz }); // YYYY-MM-DD
      nextExecAt = convertToUTC(targetDayStr, sH, sM, tz);
    } else {
      nextExecAt = rawDate;
    }
  }

  nextExecAt = await enforceTimeWindow(nextExecAt, sequence);

  const advanceUpdate: any = {
    current_step_id: nextStepId,
    next_execution_at: nextExecAt.toISOString(),
    updated_at: new Date().toISOString(),
  };

  if (stepResult?.chat_id) advanceUpdate.chat_id = stepResult.chat_id;
  // Leaving an acceptance wait: back to normal follow-up priority.
  if ((execution as any).priority_cohort === 'low_priority') advanceUpdate.priority_cohort = 'in_flight';

  // Fix 3: verify next step exists before advancing (guards against phantom step IDs from sequence rebuilds)
  const nextStepExists = steps.some((s: any) => s.id === nextStepId);
  if (!nextStepExists) {
    console.warn(`⚠️ [${execution_id}] Next step ${nextStepId} not found in sequence steps (deleted by rebuild?) — completing execution`);
    await supabase.from('unipile_sequence_executions')
      .update({
        status: 'completed',
        execution_log: [...executionLog, logEntry],
        updated_at: new Date().toISOString(),
      })
      .eq('id', execution_id);
    console.log(`✅ Execution ${execution_id} completed (next step not found)`);
    return;
  }

  // Write the execution_log completed entry BEFORE updating current_step_id.
  // If the advance below fails for any non-FK reason (network blip, Supabase
  // timeout), the idempotency guard (step 7) will find this entry on the next
  // run and advance cleanly instead of re-sending. Without this split, a failed
  // advance leaves execution_log without the completed entry and both guards fail.
  const { error: logError } = await supabase.from('unipile_sequence_executions')
    .update({
      execution_log: [...executionLog, logEntry],
      updated_at: new Date().toISOString(),
    })
    .eq('id', execution_id);

  if (logError) {
    console.error(`❌ [${execution_id}] Failed to write completed log entry: ${logError.message} — aborting advance to avoid unguarded re-send`);
    return;
  }

  // Atomic advance with optimistic-concurrency guard.
  // expectedStepId is the current_step_id we observed at the start of this job;
  // if another worker (or the scheduler self-heal path) already advanced past it,
  // .update().eq('current_step_id', expectedStepId) matches zero rows and we exit
  // cleanly without re-sending or throwing. .is(null) handles the first-step case
  // where current_step_id was still null in the DB.
  const expectedStepId = (execution as any).current_step_id as string | null;
  const advanceQueryBase = supabase.from('unipile_sequence_executions')
    .update(advanceUpdate)
    .eq('id', execution_id);
  const advanceQuery = expectedStepId === null
    ? advanceQueryBase.is('current_step_id', null)
    : advanceQueryBase.eq('current_step_id', expectedStepId);
  const { data: advanced, error: advanceError } = await advanceQuery
    .select('id')
    .maybeSingle();

  if (advanceError) {
    console.error(`❌ [${execution_id}] Advance failed: ${advanceError.message}`);
    const isFkViolation = (advanceError as any).code === '23503';
    if (isFkViolation) {
      console.warn(`⚠️ [${execution_id}] Next step ${nextStepId} FK violation — step was deleted, completing execution`);
      // execution_log already written above with the completed entry
      await supabase.from('unipile_sequence_executions')
        .update({
          status: 'completed',
          updated_at: new Date().toISOString(),
        })
        .eq('id', execution_id);
      console.log(`✅ Execution ${execution_id} completed (advance FK violation)`);
      return;
    }
    // Non-FK errors: throw so BullMQ retries / scheduler self-heal pass picks it up.
    // The step result row was already written via batchDb above, so a retry will
    // observe Layer 4 of the pre-send guard and skip re-sending.
    throw advanceError;
  }

  if (!advanced) {
    // Another worker (or scheduler-recovery) already advanced this execution past
    // expectedStepId. Exit cleanly — DO NOT re-send, DO NOT throw. The result row
    // was already queued above; whichever worker advanced first carries the state.
    console.log(`🪦 [stale-job] exec=${execution_id} step=${expectedStepId ?? 'null'} reason=already_advanced (atomic guard)`);
    return;
  }

  console.log(`➡️ Execution ${execution_id} advanced to step ${nextStepId}`);

  } finally {
    if (claimed) {
      const { error: releaseErr } = await supabase.rpc('release_execution_claim', {
        p_execution_id: execution_id,
        p_new_state: 'not_started',
      });
      if (releaseErr) {
        console.error(`❌ [${execution_id}] release_execution_claim failed: ${releaseErr.message} — forcing execution_state reset`);
        await supabase.from('unipile_sequence_executions')
          .update({ execution_state: 'not_started', updated_at: new Date().toISOString() })
          .eq('id', execution_id);
      }
    }
  }
}

/**
 * Creates a BullMQ Worker dedicated to one account/client queue.
 *
 * LinkedIn workers: concurrency=1 (strictly sequential) so pacing gaps are natural.
 *                   One worker per LinkedIn account. `entityId` = accountId.
 * Email workers:    concurrency=3 (small parallel batches) paced per client.
 *                   One worker per client. `entityId` = clientId.
 *
 * When the pacing Lua script says "wait X ms", the job is requeued into the SAME
 * queue so other accounts/clients are never blocked.
 *
 * @param onJobComplete Called after every successful job; used by WorkerManager to
 *                      track idle time and by the health module to update lastJobCompletedAt.
 */
export function createAccountWorker(
  queueName: string,
  channel: 'linkedin' | 'email',
  entityId: string,
  onJobComplete: () => void,
): Worker {
  const stepResultWriter = new BatchWriter(supabase, 'unipile_step_results', {
    onConflict: 'execution_id,step_id',
  });
  const concurrency = channel === 'linkedin' ? 1 : 3;
  const accountQueue = getAccountQueue(queueName);

  const worker = new Worker<ExecutionJobData>(
    queueName,
    async (job: Job<ExecutionJobData>) => {
      const { execution_id, group_key, step_id: stepId, step_type: stepType } = job.data;
      console.log(`🚀 [queue=${queueName} job=${job.id}] execution=${execution_id}`);

      // ── Freshness check ──────────────────────────────────────────────────────────
      // Must run before pacing acquisition. Stale/completed jobs must ack and die
      // without burning a pacing slot or triggering worker.rateLimit.
      //
      // One exception: a success result for the step the execution is STILL on
      // means the action happened but the advance never landed (stranded). Acking
      // that job leaves the execution stranded for good, and the orchestrator keeps
      // re-dispatching it at top priority — it held the whole in-flight budget of
      // Shopify Layer LinkedIn only A for a week. Let it through, unpaced (no
      // LinkedIn call happens on that path), to executeStep's duplicate guard (step
      // 8), which backfills the log entry and advances.
      let strandedAfterSuccess = false;
      if (stepId) {
        const { data: freshRow } = await supabase
          .from('unipile_sequence_executions')
          .select('status, current_step_id, next_execution_at')
          .eq('id', execution_id)
          .single();

        if (!freshRow || freshRow.status !== 'running') {
          console.log(`🪦 [stale-job] exec=${execution_id} step=${stepId} reason=status_not_running (${freshRow?.status ?? 'not_found'})`);
          return;
        }
        if (freshRow.current_step_id !== stepId) {
          console.log(`🪦 [stale-job] exec=${execution_id} step=${stepId} reason=step_advanced (current=${freshRow.current_step_id})`);
          return;
        }
        // Same step but no longer due: another job for this execution already ran
        // it and deferred it (acceptance recheck, retry backoff, window/cap
        // reschedule). The orchestrator re-dispatches with a fresh jobId on every
        // wake, so duplicates pile up — Shopify Layer LinkedIn only B had ~470
        // queued for 144 leads, each paying a 45-90s write-pacing wait and a live
        // LinkedIn lookup (495 rechecks/day). The orchestrator dispatches at most
        // NEAR_FUTURE_WINDOW_MS early with a matching BullMQ delay, so a job that
        // runs well before next_execution_at is a leftover, not a real dispatch.
        if (
          freshRow.next_execution_at &&
          new Date(freshRow.next_execution_at).getTime() > Date.now() + NOT_DUE_GRACE_MS
        ) {
          console.log(`🪦 [stale-job] exec=${execution_id} step=${stepId} reason=not_due (next=${freshRow.next_execution_at})`);
          return;
        }
        const { data: existingResult } = await (supabase
          .from('unipile_step_results')
          .select('id')
          .eq('execution_id', execution_id)
          .eq('step_id', stepId)
          .eq('status', 'success') as any).maybeSingle();
        if (existingResult) {
          // current_step_id === stepId was checked just above, so this is a stranded
          // execution, not a duplicate of a job that already advanced it.
          console.log(`🩹 [stranded] exec=${execution_id} step=${stepId} succeeded but never advanced — healing`);
          strandedAfterSuccess = true;
        }
      }
      // ────────────────────────────────────────────────────────────────────────────

      // Active-window guard — must run before pacing, daily limits, and any Unipile call.
      // If the execution's next_execution_at landed on an inactive day/outside the sending
      // window (common after delay math crosses a weekend), defer it to the next valid slot.
      {
        const { data: seqRow } = await supabase
          .from('unipile_sequence_executions')
          .select('next_execution_at, unipile_sequences(timezone, active_days, scheduled_start_time, scheduled_end_time)')
          .eq('id', execution_id)
          .single();
        const seqMeta = (seqRow as any)?.unipile_sequences;
        const guard = isWithinActiveWindow(seqMeta);
        if (!guard.ok) {
          const newTs = nextValidSendUtc(seqMeta);
          await supabase
            .from('unipile_sequence_executions')
            .update({ next_execution_at: newTs, updated_at: new Date().toISOString() })
            .eq('id', execution_id)
            .eq('next_execution_at', seqRow?.next_execution_at) // CAS: only one racing worker wins
            .select('id');
          console.log(`⏸️ Execution ${execution_id} deferred (${guard.reason}) → ${newTs}`);
          return; // ack the job — no pacing consumed, no daily limit, no step handler
        }
      }

      // Per-account, per-class LinkedIn pacing — only for steps that
      // actually call LinkedIn APIs. Internal steps (delay, conditional)
      // must pass through without consuming a slot. Three classes:
      // read (profile_visit), engage (engage_post, endorse),
      // write (invitation, message, voice_note). Each has its own
      // per-account counter so a fast profile_visit cadence doesn't slow
      // down the conservative invitation pacing on the same account.
      if (channel === 'linkedin' && PACEABLE_LINKEDIN_STEP_TYPES.has(stepType ?? '') && !strandedAfterSuccess) {
        const cls = linkedInPacingClass(stepType ?? '');
        const waitMs = await acquireLinkedInSlot(entityId, stepType ?? '');
        if (waitMs > 0) {
          // Stable jobId: deduplicates repeated requeues for the same execution-step
          // within a worker session, preventing delayed-job pile-up.
          const newJobId = stepId
            ? `exec-${execution_id}-${stepId}-${WORKER_SESSION_ID}-pacing`
            : `exec-${execution_id}-${Date.now()}`;
          const requeueDelay = Math.max(waitMs, 1000) + Math.floor(Math.random() * 500);
          await accountQueue.add('execute-step', job.data, {
            delay: requeueDelay,
            attempts: 3,
            backoff: { type: 'exponential', delay: 5000 },
            jobId: newJobId,
            priority: job.opts.priority,
            removeOnComplete: { age: 3600, count: 1000 },
            removeOnFail: { age: 86400, count: 5000 },
          });
          console.log(
            `⏳ [linkedin-pacing class=${cls}] exec=${execution_id} account=${entityId} requeued in ${Math.round(requeueDelay / 1000)}s`,
          );
          await worker.rateLimit(requeueDelay);
          throw Worker.RateLimitError();
        }
        console.log(`✅ [linkedin-pacing class=${cls}] exec=${execution_id} account=${entityId} slot acquired`);
      }

      // Per-account email pacing — only for actual outbound email sends.
      // `entityId` is the account_id (the WorkerManager extracts it from
      // the queue name, regardless of whether the queue is per-account
      // or per-(account, sequence)). Multiple workers for the same
      // account share the same Redis pacing key, so they take turns
      // automatically via the atomic Lua acquire script.
      if (channel === 'email' && stepType === 'email' && !strandedAfterSuccess) {
        const waitMs = await acquireEmailSlot(entityId);
        if (waitMs > 0) {
          const newJobId = stepId
            ? `exec-${execution_id}-${stepId}-${WORKER_SESSION_ID}-pacing`
            : `exec-${execution_id}-${Date.now()}`;
          const requeueDelay = Math.max(waitMs, 1000) + Math.floor(Math.random() * 500);
          await accountQueue.add('execute-step', job.data, {
            delay: requeueDelay,
            attempts: 3,
            backoff: { type: 'exponential', delay: 5000 },
            jobId: newJobId,
            priority: job.opts.priority,
            removeOnComplete: { age: 3600, count: 1000 },
            removeOnFail: { age: 86400, count: 5000 },
          });
          console.log(
            `⏳ [email-pacing] exec=${execution_id} client=${entityId} requeued in ${Math.round(requeueDelay / 1000)}s`,
          );
          await worker.rateLimit(requeueDelay);
          throw Worker.RateLimitError();
        }
        console.log(`✅ [email-pacing] exec=${execution_id} client=${entityId} slot acquired`);
      }

      try {
        await executeStep(execution_id, stepResultWriter, job);
      } catch (err: any) {
        console.error(`❌ [queue=${queueName} job=${job.id}] Fatal error for ${execution_id}:`, err.message);

        const { data: exec, error: fetchErr } = await supabase
          .from('unipile_sequence_executions')
          .select('status, retry_count')
          .eq('id', execution_id)
          .single();

        if (fetchErr) {
          console.error(`❌ Could not re-fetch execution ${execution_id}:`, fetchErr.message);
        }

        if (exec?.status === 'running') {
          const retryCount = ((exec as any).retry_count || 0) + 1;
          const retryDelayMs =
            Math.pow(2, Math.min(retryCount - 1, 3)) * 60_000 + Math.random() * 30_000;
          await supabase
            .from('unipile_sequence_executions')
            .update({
              next_execution_at: new Date(Date.now() + retryDelayMs).toISOString(),
              retry_count: retryCount,
              error_message: err.message,
              updated_at: new Date().toISOString(),
            })
            .eq('id', execution_id);
          console.log(
            `🔄 Outer catch: retry ${execution_id} in ${Math.round(retryDelayMs / 1000)}s (retry_count=${retryCount})`,
          );
        }

        throw err;
      }
    },
    { connection, concurrency },
  );

  worker.on('active', (job) => {
    console.log(`▶️  [queue=${queueName}] job=${job.id} active`);
  });

  worker.on('completed', (job) => {
    workerHealth.lastJobCompletedAt = new Date();
    onJobComplete();
    console.log(`✅ [queue=${queueName}] job=${job.id} completed`);
    // Release the per-(sequence, account) in-flight dispatch budget slot.
    // The orchestrator INCRs this counter before each dispatch decision;
    // we DECR here so its cap accurately reflects current queue depth.
    void releaseInflightSlot(job.data);
  });

  worker.on('failed', (job, err) => {
    console.error(
      `❌ [queue=${queueName}] job=${job?.id} failed (attempt ${job?.attemptsMade}/${job?.opts?.attempts}):`,
      err.message,
    );
    // Release on final failure only — BullMQ will keep the job in flight
    // (delayed state) between retries, so releasing on every attempt would
    // briefly under-count the orchestrator's view of queue depth. The
    // counter has a 24h TTL safety net regardless, so worst-case desync
    // is bounded.
    if (job && job.attemptsMade >= (job.opts.attempts ?? 1)) {
      void releaseInflightSlot(job.data);
    }
  });

  worker.on('error', (err) => {
    console.error(`❌ [worker=${queueName}] Worker error:`, err.stack ?? err.message);
  });

  worker.on('stalled', (jobId) => {
    console.warn(`⚠️ [worker=${queueName}] Job stalled: jobId=${jobId}`);
  });

  console.log(
    `✅ BullMQ processor listening on '${queueName}' (concurrency=${concurrency})`,
  );
  return worker;
}

export function startExecutionWorker() {
  const supabaseRef = config.supabase.url.match(/https?:\/\/([^.]+)/)?.[1] || 'unknown';
  console.log(`🔗 Supabase project ref: ${supabaseRef}`);

  const stepResultWriter = new BatchWriter(supabase, 'unipile_step_results', { onConflict: 'execution_id,step_id' });

  // outreach-executions now only handles non-LinkedIn/email steps (delay, conditional, etc.)
  // LinkedIn and email jobs go to per-account queues managed by WorkerManager.
  const worker = new Worker<ExecutionJobData>(
    'outreach-executions',
    async (job: Job<ExecutionJobData>) => {
      const { execution_id, group_key, channel } = job.data;
      console.log(`🚀 [queue=outreach-executions job=${job.id}] execution=${execution_id} group=${group_key} channel=${channel}`);

      // Active-window guard + LinkedIn pacing backstop. One fetch resolves the window
      // meta, the ACTUAL current step type, and the assigned LinkedIn account.
      const { data: seqRow } = await supabase
        .from('unipile_sequence_executions')
        .select('next_execution_at, current_step_id, assigned_linkedin_account_id, unipile_sequences(timezone, active_days, scheduled_start_time, scheduled_end_time), unipile_sequence_steps!unipile_sequence_executions_current_step_id_fkey(step_type)')
        .eq('id', execution_id)
        .single();
      const seqMeta = (seqRow as any)?.unipile_sequences;
      const guard = isWithinActiveWindow(seqMeta);
      if (!guard.ok) {
        const newTs = nextValidSendUtc(seqMeta);
        await supabase
          .from('unipile_sequence_executions')
          .update({ next_execution_at: newTs, updated_at: new Date().toISOString() })
          .eq('id', execution_id)
          .eq('next_execution_at', (seqRow as any)?.next_execution_at) // CAS: only one racing worker wins
          .select('id');
        console.log(`⏸️ Execution ${execution_id} deferred (${guard.reason}) → ${newTs}`);
        return; // ack the job — no daily limit, no step handler
      }

      // Per-account LinkedIn pacing BACKSTOP. LinkedIn sends normally run on per-account
      // queues (which pace them). The router falls back to this shared queue when the
      // step_type can't be resolved at dispatch time — and this queue runs concurrency=10
      // with NO pacing of its own, so without this a fresh duplicate-launch flood fires
      // LinkedIn actions unthrottled (Gozen 2026-06-04: 27 invites in 7 min on a 1-day-old
      // account). Resolve the ACTUAL current step fresh (not the possibly-stale job
      // step_type) and pace by its real class. Requeue-with-delay then ACK — we must NOT
      // call worker.rateLimit() here: this is a SHARED queue, and stalling it would back
      // up delay/conditional traffic for every client behind one paced send.
      {
        const rawStep = (seqRow as any)?.unipile_sequence_steps;
        const curStepType = (Array.isArray(rawStep) ? rawStep[0]?.step_type : rawStep?.step_type) ?? null;
        const liAccount = (seqRow as any)?.assigned_linkedin_account_id ?? null;
        if (curStepType && PACEABLE_LINKEDIN_STEP_TYPES.has(curStepType) && liAccount) {
          const cls = linkedInPacingClass(curStepType);
          const waitMs = await acquireLinkedInSlot(liAccount, curStepType);
          if (waitMs > 0) {
            const requeueDelay = Math.max(waitMs, 1000) + Math.floor(Math.random() * 500);
            await executionQueue.add('execute-step', job.data, {
              delay: requeueDelay,
              attempts: 3,
              backoff: { type: 'exponential', delay: 5000 },
              priority: job.opts.priority,
              removeOnComplete: { age: 3600, count: 1000 },
              removeOnFail: { age: 86400, count: 5000 },
            });
            console.log(`⏳ [linkedin-pacing class=${cls} queue=outreach-executions] exec=${execution_id} account=${liAccount} step=${curStepType} requeued in ${Math.round(requeueDelay / 1000)}s`);
            return; // ack — the delayed job retries; shared worker keeps flowing
          }
          console.log(`✅ [linkedin-pacing class=${cls} queue=outreach-executions] exec=${execution_id} account=${liAccount} step=${curStepType} slot acquired`);
        }
      }

      try {
        await executeStep(execution_id, stepResultWriter, job);
      } catch (err: any) {
        console.error(`❌ [job=${job.id}] Fatal error in executeStep for ${execution_id}:`, err.message);

        // Outer catch: ensure next_execution_at is set to the future so the scanner
        // does not loop. Uses retry_count (the actual column name in the schema).
        const { data: exec, error: fetchErr } = await supabase
          .from('unipile_sequence_executions')
          .select('status, retry_count')
          .eq('id', execution_id)
          .single();

        if (fetchErr) {
          console.error(`❌ [job=${job.id}] Could not re-fetch execution ${execution_id} for retry scheduling:`, fetchErr.message);
        }

        if (exec?.status === 'running') {
          const retryCount = ((exec as any).retry_count || 0) + 1;
          const retryDelayMs = Math.pow(2, Math.min(retryCount - 1, 3)) * 60_000 + Math.random() * 30_000;
          await supabase.from('unipile_sequence_executions')
            .update({
              next_execution_at: new Date(Date.now() + retryDelayMs).toISOString(),
              retry_count: retryCount,
              error_message: err.message,
              updated_at: new Date().toISOString(),
            })
            .eq('id', execution_id);
          console.log(`🔄 [job=${job.id}] Outer catch: retry ${execution_id} in ${Math.round(retryDelayMs / 1000)}s (retry_count=${retryCount})`);
        }

        throw err;
      }
    },
    {
      connection,
      // Reduced concurrency: this queue only processes fast non-send steps (delay, conditional)
      concurrency: 10,
    }
  );

  workerHealth.worker = worker;

  worker.on('active', (job) => {
    console.log(`▶️  [queue=outreach-executions] job=${job.id} active`);
  });

  worker.on('completed', (job) => {
    workerHealth.lastJobCompletedAt = new Date();
    console.log(`✅ [queue=outreach-executions] job=${job.id} completed`);
  });

  worker.on('failed', (job, err) => {
    console.error(`❌ [queue=outreach-executions] job=${job?.id} failed (attempt ${job?.attemptsMade}/${job?.opts?.attempts}):`, err.message);
  });

  worker.on('error', (err) => {
    console.error(`❌ [worker=outreach-executions] Worker error:`, err.stack ?? err.message);
  });

  worker.on('stalled', (jobId) => {
    console.warn(`⚠️ [worker=outreach-executions] Job stalled and returned to queue: jobId=${jobId}`);
  });

  worker.on('closing', () => {
    console.warn(`⚠️ [worker=outreach-executions] Worker closing — consumer will stop processing`);
  });

  worker.on('closed', () => {
    console.warn(`⚠️ [worker=outreach-executions] Worker closed`);
  });

  console.log(`✅ BullMQ processor listening on queue 'outreach-executions' (concurrency=10, other steps only)`);
  return worker;
}
