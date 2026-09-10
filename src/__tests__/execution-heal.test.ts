/**
 * Stale-snapshot / stranded-step / acceptance back-off helpers.
 *
 * Shapes are taken from the Shopify Layer LinkedIn only A incident
 * (2026-09-01..10): five executions sat on an invitation step whose invite had
 * already been sent, with the invitation's `completed` entry missing from the log.
 */

import { describe, it, expect } from 'vitest';
import {
  RESULT_BEARING_STEP_TYPES,
  isSnapshotStale,
  buildHealedCompletedEntry,
  buildReusedInvitationEntry,
  acceptanceRecheckDelayMs,
} from '../lib/execution-heal';
import { isLinkedInMessageFollowUp } from '../lib/linkedin-helpers';

const VISIT = { step_id: 'visit', step_type: 'linkedin_profile_visit', action: 'completed', executed_at: '2026-09-03T10:29:30.641Z' };
const COND_NO = { step_id: 'cond', step_type: 'conditional', action: 'condition_no', executed_at: '2026-09-03T10:45:42.197Z' };
const INVITE = { step_id: 'invite', step_type: 'linkedin_invitation', action: 'completed', executed_at: '2026-09-03T10:41:46.626Z' };

describe('isSnapshotStale', () => {
  const snapshot = { status: 'running', current_step_id: 'cond', execution_log: [VISIT] };

  it('is fresh when nothing moved between read and claim', () => {
    expect(isSnapshotStale(snapshot, { ...snapshot, execution_log: [VISIT] })).toBe(false);
  });

  it('is stale when another job advanced the step (the incident shape)', () => {
    // The other job ran the conditional, sent the invite and moved to the delay step.
    expect(isSnapshotStale(snapshot, {
      status: 'running',
      current_step_id: 'delay',
      execution_log: [VISIT, COND_NO, INVITE],
    })).toBe(true);
  });

  it('is stale when the log grew on the same step (e.g. a waiting_for_acceptance deferral)', () => {
    const waiting = { step_id: 'msg', step_type: 'linkedin_message', action: 'waiting_for_acceptance', executed_at: '2026-09-08T14:29:37Z' };
    const onMsg = { status: 'running', current_step_id: 'msg', execution_log: [VISIT] };
    expect(isSnapshotStale(onMsg, { ...onMsg, execution_log: [VISIT, waiting] })).toBe(true);
  });

  it('is stale when the status changed (paused / completed meanwhile)', () => {
    expect(isSnapshotStale(snapshot, { ...snapshot, status: 'paused' })).toBe(true);
  });

  it('treats a null step and a missing log consistently', () => {
    const first = { status: 'running', current_step_id: null, execution_log: null };
    expect(isSnapshotStale(first, { status: 'running', current_step_id: null, execution_log: [] })).toBe(false);
    expect(isSnapshotStale(first, { status: 'running', current_step_id: 'visit', execution_log: [] })).toBe(true);
  });
});

describe('buildHealedCompletedEntry', () => {
  const step = { id: 'invite', step_type: 'linkedin_invitation' };

  it("stamps the entry with the result's time, not now()", () => {
    const entry = buildHealedCompletedEntry(step, {
      created_at: '2026-09-03T10:41:46.626Z',
      response_data: { provider_id: 'ACoAA', invitation_id: '7501227935295725569', chat_id: null },
    });
    expect(entry).toMatchObject({
      step_id: 'invite',
      step_type: 'linkedin_invitation',
      action: 'completed',
      executed_at: '2026-09-03T10:41:46.626Z',
      result: { provider_id: 'ACoAA', invitation_id: '7501227935295725569', chat_id: null },
      healed: 'result_without_log',
    });
  });

  it('prefers executed_at over created_at when the row has both', () => {
    const entry = buildHealedCompletedEntry(step, {
      executed_at: '2026-09-03T10:41:40.000Z',
      created_at: '2026-09-03T10:41:46.626Z',
    });
    expect(entry.executed_at).toBe('2026-09-03T10:41:40.000Z');
  });

  it('is recognised by the acceptance gate as an invitation entry', () => {
    // lastInvitationAtFromLog keys on step_type + executed_at.
    const entry = buildHealedCompletedEntry(step, { created_at: '2026-09-03T10:41:46.626Z' });
    expect(entry.step_type).toBe('linkedin_invitation');
    expect(Number.isNaN(new Date(entry.executed_at as string).getTime())).toBe(false);
  });

  it('falls back to the chat id column and omits invitation_id when absent', () => {
    const entry = buildHealedCompletedEntry(
      { id: 'msg', step_type: 'linkedin_message' },
      { created_at: '2026-09-08T10:25:37Z', unipile_chat_id: 'chat-1', response_data: { message_id: 'm-1' } },
    );
    expect(entry.result).toEqual({ provider_id: null, chat_id: 'chat-1', message_id: 'm-1' });
  });
});

describe('buildReusedInvitationEntry', () => {
  // Shape of a Shopify A lead whose person "Shopify Layer deel 1" had already
  // invited from the same account.
  const prior = {
    step_result_id: 'sr-deel1',
    sequence_id: 'seq-deel1',
    invited_at: '2026-08-25T09:12:00+00:00',
    invitation_id: '7496000000000000000',
  };
  const steps = [
    { id: 'visit', step_type: 'linkedin_profile_visit' },
    { id: 'cond', step_type: 'conditional' },
    { id: 'invite', step_type: 'linkedin_invitation' },
    { id: 'delay', step_type: 'delay' },
    { id: 'msg1', step_type: 'linkedin_message' },
  ];

  it('is dated at the original invite, not now', () => {
    const entry = buildReusedInvitationEntry({ id: 'invite' }, prior);
    expect(entry.executed_at).toBe('2026-08-25T09:12:00.000Z');
    expect(entry).toMatchObject({ step_id: 'invite', step_type: 'linkedin_invitation', action: 'completed' });
  });

  it('records where the invite came from', () => {
    const entry = buildReusedInvitationEntry({ id: 'invite' }, prior);
    expect(entry.reused_invitation).toEqual({
      reason: 'already_invited_by_other_campaign',
      source_sequence_id: 'seq-deel1',
      source_step_result_id: 'sr-deel1',
    });
    expect((entry.result as any).invitation_id).toBe('7496000000000000000');
  });

  it('makes the next LinkedIn message a follow-up (waits for acceptance, never re-invites)', () => {
    const log = [VISIT, COND_NO, buildReusedInvitationEntry({ id: 'invite' }, prior)];
    expect(isLinkedInMessageFollowUp(steps, log, 'msg1')).toBe(true);
    expect(isLinkedInMessageFollowUp(steps, [VISIT, COND_NO], 'msg1')).toBe(false);
  });
});

describe('RESULT_BEARING_STEP_TYPES', () => {
  it('covers profile visits (they strand and starve the budget like sends do)', () => {
    expect(RESULT_BEARING_STEP_TYPES).toContain('linkedin_profile_visit');
  });

  it('excludes internal steps that never write a result row', () => {
    expect(RESULT_BEARING_STEP_TYPES).not.toContain('delay');
    expect(RESULT_BEARING_STEP_TYPES).not.toContain('conditional');
  });
});

describe('acceptanceRecheckDelayMs', () => {
  const H = 60 * 60 * 1000;
  const D = 24 * H;

  it('rechecks every 12h in the first two days after the invite', () => {
    expect(acceptanceRecheckDelayMs(0)).toBe(12 * H);
    expect(acceptanceRecheckDelayMs(2 * D - 1)).toBe(12 * H);
  });

  it('backs off to 24h from day 2 and 48h from day 7', () => {
    expect(acceptanceRecheckDelayMs(2 * D)).toBe(24 * H);
    expect(acceptanceRecheckDelayMs(7 * D - 1)).toBe(24 * H);
    expect(acceptanceRecheckDelayMs(7 * D)).toBe(48 * H);
    expect(acceptanceRecheckDelayMs(20 * D)).toBe(48 * H);
  });

  it('uses the short interval when the invite time is unknown', () => {
    expect(acceptanceRecheckDelayMs(null)).toBe(12 * H);
    expect(acceptanceRecheckDelayMs(undefined)).toBe(12 * H);
    expect(acceptanceRecheckDelayMs(Number.NaN)).toBe(12 * H);
  });

  it('cuts a full 21-day wait from 42 checks to 16', () => {
    // 4 checks at 12h (days 0-2) + 5 at 24h (days 2-7) + 7 at 48h (days 7-21).
    let t = 0;
    let checks = 0;
    while (t < 21 * D) { t += acceptanceRecheckDelayMs(t); checks++; }
    expect(checks).toBe(16);
  });
});
