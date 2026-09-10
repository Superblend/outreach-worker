/**
 * Pure helpers for the execution worker's stale-snapshot and stranded-step
 * handling, plus the acceptance-recheck back-off. No I/O here so they can be
 * unit-tested directly (see __tests__/execution-heal.test.ts).
 */

/**
 * Step types whose outcome the worker records in `unipile_step_results`.
 * A success row for one of these while `current_step_id` still points at the
 * step means the action happened but the advance never landed.
 * `delay` / `conditional` write no result rows, so they can't strand this way.
 */
export const RESULT_BEARING_STEP_TYPES = [
  'linkedin_invitation',
  'linkedin_message',
  'linkedin_profile_visit',
  'linkedin_voice_note',
  'linkedin_engage_post',
  'linkedin_endorse',
  'email',
];

export interface ExecutionSnapshot {
  current_step_id: string | null;
  status: string;
  execution_log: unknown;
}

/**
 * True when the row changed between the worker's initial read and its claim.
 *
 * executeStep() reads the execution BEFORE claim_execution_for_processing.
 * With several jobs in flight for one execution (the orchestrator re-dispatches
 * with a fresh jobId every wake), a second job can read the row, lose the claim
 * race, and then win the claim after the first job has already advanced — and
 * go on to process its stale copy. That is how Shopify Layer LinkedIn only A
 * ended up with 5 executions rewound onto an invitation that had already been
 * sent (2026-09-01..03): the stale conditional write put current_step_id back
 * on the invitation and replaced the log without the invitation's entry.
 *
 * The step and the log length are enough: every path that moves an execution
 * forward or defers it appends to the log or changes the step.
 */
export function isSnapshotStale(snapshot: ExecutionSnapshot, fresh: ExecutionSnapshot): boolean {
  if (fresh.status !== snapshot.status) return true;
  if ((fresh.current_step_id ?? null) !== (snapshot.current_step_id ?? null)) return true;
  return logLength(fresh.execution_log) !== logLength(snapshot.execution_log);
}

function logLength(log: unknown): number {
  return Array.isArray(log) ? log.length : 0;
}

export interface StepResultRow {
  created_at?: string | null;
  executed_at?: string | null;
  unipile_message_id?: string | null;
  unipile_chat_id?: string | null;
  response_data?: Record<string, any> | null;
}

/**
 * The `completed` log entry a stranded step should have had. Stamped with the
 * result's own time rather than now(): the delay step that usually follows
 * anchors on the last log entry, and the acceptance gate reads the invitation
 * time from the log — both must see when the action really happened.
 */
export function buildHealedCompletedEntry(
  step: { id: string; step_type: string },
  result: StepResultRow,
): Record<string, unknown> {
  const rd = result.response_data ?? {};
  return {
    step_id: step.id,
    step_type: step.step_type,
    action: 'completed',
    executed_at: result.executed_at ?? result.created_at ?? new Date().toISOString(),
    result: {
      provider_id: rd.provider_id ?? null,
      chat_id: rd.chat_id ?? result.unipile_chat_id ?? null,
      message_id: rd.message_id ?? null,
      ...(rd.invitation_id ? { invitation_id: rd.invitation_id } : {}),
    },
    healed: 'result_without_log',
  };
}

/** Row returned by the find_prior_linkedin_invitation RPC. */
export interface PriorInvitation {
  step_result_id: string;
  sequence_id: string;
  invited_at: string;
  invitation_id: string | null;
}

/**
 * Log entry for an invitation step satisfied by an invite another sequence
 * already sent from the same LinkedIn account (see find_prior_linkedin_invitation).
 *
 * Recorded as `completed` at the ORIGINAL invite time so the rest of the
 * sequence treats it exactly like its own invite: isLinkedInMessageFollowUp and
 * the pre-send check key on a completed invitation entry, the following delay
 * anchors on the last entry's time, and the acceptance gate waits for that
 * invite to be accepted. `reused_invitation` marks it as not sent by this sequence.
 */
export function buildReusedInvitationEntry(
  step: { id: string },
  prior: PriorInvitation,
): Record<string, unknown> {
  return {
    step_id: step.id,
    step_type: 'linkedin_invitation',
    action: 'completed',
    executed_at: new Date(prior.invited_at).toISOString(),
    result: { invitation_id: prior.invitation_id ?? null, provider_id: null, chat_id: null },
    reused_invitation: {
      reason: 'already_invited_by_other_campaign',
      source_sequence_id: prior.sequence_id,
      source_step_result_id: prior.step_result_id,
    },
  };
}

const HOUR_MS = 60 * 60 * 1000;
const DAY_MS = 24 * HOUR_MS;

/**
 * How long to wait before re-checking whether an invitation was accepted.
 *
 * Every recheck is a live LinkedIn lookup that takes a write-pacing slot and an
 * in-flight dispatch slot on the account. At a flat 12h, a campaign with a few
 * hundred pending invites spends the account's whole day re-checking (Shopify
 * Layer LinkedIn only B, 2026-09-09: 495 rechecks vs 5 real actions). Most
 * acceptances happen in the first couple of days, and the invitation_accepted
 * webhook still short-circuits the wait whenever it fires, so back off as the
 * invite ages.
 */
export function acceptanceRecheckDelayMs(waitedMs: number | null | undefined): number {
  if (waitedMs == null || !Number.isFinite(waitedMs) || waitedMs < 2 * DAY_MS) return 12 * HOUR_MS;
  if (waitedMs < 7 * DAY_MS) return 24 * HOUR_MS;
  return 48 * HOUR_MS;
}
