/**
 * Account-level failures must never complete a lead.
 *
 * Incidents: prod 2026-12-02/03 (1,514 + 1,241 leads completed on
 * "Profile visit failed: 401" = errors/disconnected_account) and staging
 * 2026-12-08 ("Account not found: <unipile id>" → linkedin_invitation_failed).
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';

const mockUnipileFetch = vi.fn();
const fromCalls: Array<{ table: string; ops: Array<[string, any[]]> }> = [];
const rpcCalls: Array<[string, any]> = [];
let accountRows: any[] = [];

function makeChain(table: string) {
  const rec = { table, ops: [] as Array<[string, any[]]> };
  fromCalls.push(rec);
  const filters: Record<string, any> = {};
  const resolveRow = () => {
    if (table !== 'unipile_accounts') return null;
    return accountRows.find((r) =>
      Object.entries(filters).every(([k, v]) => (Array.isArray(v) ? v.includes(r[k]) : r[k] === v)),
    ) ?? null;
  };
  const chain: any = {};
  for (const op of ['select', 'order', 'limit', 'neq', 'not', 'is', 'gt']) {
    chain[op] = (...args: any[]) => { rec.ops.push([op, args]); return chain; };
  }
  chain.eq = (col: string, val: any) => { rec.ops.push(['eq', [col, val]]); filters[col] = val; return chain; };
  chain.in = (col: string, val: any[]) => { rec.ops.push(['in', [col, val]]); filters[col] = val; return chain; };
  chain.update = (patch: any) => { rec.ops.push(['update', [patch]]); return chain; };
  chain.insert = (row: any) => { rec.ops.push(['insert', [row]]); return Promise.resolve({ data: null, error: null }); };
  chain.maybeSingle = () => Promise.resolve({ data: resolveRow(), error: null });
  chain.single = chain.maybeSingle;
  chain.then = (res: any, rej: any) => {
    const isUpdate = rec.ops.some(([o]) => o === 'update');
    const row = isUpdate ? resolveRow() : null;
    return Promise.resolve({ data: row ? [row] : [], error: null }).then(res, rej);
  };
  return chain;
}

vi.mock('../supabase', () => ({
  supabase: {
    from: (table: string) => makeChain(table),
    rpc: (name: string, args: any) => { rpcCalls.push([name, args]); return Promise.resolve({ data: 3, error: null }); },
  },
  invokeEdgeFunction: vi.fn().mockResolvedValue({ data: null, error: null }),
}));

vi.mock('../config', () => ({
  config: {
    dryRun: false,
    unipile: { apiUrl: 'https://api.unipile.test', apiKey: 'test-key' },
    supabase: { url: 'https://test.supabase.co', anonKey: 'test-anon', serviceRoleKey: 'x' },
    redis: { url: 'redis://localhost:6379' },
  },
}));

vi.mock('../lib/unipile-fetch', () => ({
  unipileFetch: (...args: any[]) => mockUnipileFetch(...args),
}));

vi.mock('../queues/definitions', () => ({
  connection: {},
  executionQueue: { add: vi.fn() },
  getAccountQueue: vi.fn(),
  dispatchPendingQueue: { add: vi.fn() },
}));
vi.mock('../health', () => ({ workerHealth: {} }));
vi.mock('../orchestrator/dispatch-budget', () => ({
  releaseDispatchSlot: vi.fn(),
  tryReserveDispatchSlot: vi.fn(),
}));

import {
  describeUnipileError,
  isAccountLevelError,
  isProviderAccountError,
  resolveAccountRow,
} from '../lib/account-errors';
import { visitProfile } from '../lib/unipile-visit-profile';
import { sendLinkedInInvitation } from '../lib/unipile-send-linkedin-invitation';
import { sendEmail } from '../lib/unipile-send-email';
import { pauseExecutionForAccountError } from '../workers/execution.worker';

const ACCT_UUID = '3a599cb2-03f9-40df-8564-fac48bdc7373';
const UNIPILE_ID = 'qHL2l34IQq2dzggNQgz52g';

function jsonResponse(body: unknown, status = 200) {
  return {
    ok: status >= 200 && status < 300,
    status,
    statusText: 'x',
    json: () => Promise.resolve(body),
    text: () => Promise.resolve(JSON.stringify(body)),
  };
}

const DISCONNECTED_BODY = {
  status: 401,
  type: 'errors/disconnected_account',
  title: 'Disconnected account',
  detail: 'The account appears to be disconnected from the provider service.',
};

beforeEach(() => {
  mockUnipileFetch.mockReset();
  fromCalls.length = 0;
  rpcCalls.length = 0;
  accountRows = [{ id: ACCT_UUID, account_id: UNIPILE_ID, status: 'active', removed_by_user: false, client_id: 'c1', provider: 'linkedin' }];
});

describe('describeUnipileError', () => {
  it('keeps the status and adds Unipile type + detail', () => {
    const msg = describeUnipileError(DISCONNECTED_BODY, 401, 'Profile visit failed');
    expect(msg).toContain('Profile visit failed: 401');
    expect(msg).toContain('errors/disconnected_account');
    expect(msg).toContain('appears to be disconnected');
  });

  it('falls back to error/message and to the bare status', () => {
    expect(describeUnipileError({ message: 'nope' }, 500, 'X')).toBe('X: 500 - nope');
    expect(describeUnipileError(null, 503, 'X')).toBe('X: 503');
  });
});

describe('isAccountLevelError', () => {
  it.each([
    `Account not found: ${UNIPILE_ID}`,
    'Profile visit failed: 401',
    'Profile fetch failed: 401 errors/disconnected_account - The account appears to be disconnected',
    `Account ${ACCT_UUID} is not active (disconnected)`,
    'Invite failed: 403 errors/checkpoint_error - Checkpoint required',
    'Email send failed: 422 errors/provider_unreachable - Provider unreachable, try again later',
    'Invite failed: 400 errors/invalid_credentials',
    'Missing required LinkedIn account',
  ])('account-level: %s', (msg) => {
    expect(isAccountLevelError(msg)).toBe(true);
  });

  it.each([
    'Profile fetch failed: 404 errors/resource_not_found - profile not found',
    'Invite failed: 422 errors/already_invited_recently',
    'already connected',
    'Missing required LinkedIn URL on lead',
    'Missing required subject for new email',
    'Email send failed: 429 rate limit',
    '',
  ])('lead-level or transient: %s', (msg) => {
    expect(isAccountLevelError(msg)).toBe(false);
  });

  it('only flags the account for errors Unipile reported', () => {
    expect(isProviderAccountError('Profile visit failed: 401 errors/disconnected_account')).toBe(true);
    expect(isProviderAccountError(`Account not found: ${UNIPILE_ID}`)).toBe(false);
    expect(isProviderAccountError(`Account ${ACCT_UUID} is not active (disconnected)`)).toBe(false);
  });
});

describe('resolveAccountRow', () => {
  it('looks up a uuid by id', async () => {
    const row = await resolveAccountRow(ACCT_UUID);
    expect(row?.account_id).toBe(UNIPILE_ID);
    expect(fromCalls[0].ops).toContainEqual(['eq', ['id', ACCT_UUID]]);
  });

  it('looks up a Unipile id by account_id (autopilot campaigns stored it)', async () => {
    const row = await resolveAccountRow(UNIPILE_ID);
    expect(row?.id).toBe(ACCT_UUID);
    expect(fromCalls[0].ops).toContainEqual(['eq', ['account_id', UNIPILE_ID]]);
    expect(fromCalls[0].ops.some(([op, args]) => op === 'eq' && args[0] === 'id')).toBe(false);
  });
});

describe('senders surface the Unipile reason', () => {
  const lead = { linkedin_url: 'https://www.linkedin.com/in/jane-doe', email: 'jane@x.test', first_name: 'Jane' };

  it('visitProfile: 401 disconnected_account is account-level, not "Profile visit failed: 401" alone', async () => {
    mockUnipileFetch.mockResolvedValueOnce(jsonResponse(DISCONNECTED_BODY, 401));
    const res = await visitProfile({ account_id: ACCT_UUID, lead });
    expect(res.success).toBe(false);
    expect(res.error).toContain('errors/disconnected_account');
    expect(isAccountLevelError(res.error)).toBe(true);
  });

  it('sendLinkedInInvitation works when given the Unipile id instead of the uuid', async () => {
    mockUnipileFetch
      .mockResolvedValueOnce(jsonResponse({ provider_id: 'ACoAA1' }))
      .mockResolvedValueOnce(jsonResponse({ invitation_id: 'inv1' }))
      .mockResolvedValueOnce(jsonResponse({ items: [] }));
    const res = await sendLinkedInInvitation({ account_id: UNIPILE_ID, lead, message: 'hi' });
    expect(res.success).toBe(true);
    expect(mockUnipileFetch.mock.calls[0][0]).toContain(`account_id=${UNIPILE_ID}`);
  });

  it('sendEmail: provider_unreachable carries the type', async () => {
    accountRows = [{ id: ACCT_UUID, account_id: UNIPILE_ID, status: 'active', email_signature: '' }];
    mockUnipileFetch.mockResolvedValueOnce(jsonResponse({ type: 'errors/provider_unreachable', title: 'Provider unreachable' }, 422));
    const res = await sendEmail({ account_id: ACCT_UUID, lead, subject: 'S', body: 'B' });
    expect(res.success).toBe(false);
    expect(isAccountLevelError(res.error)).toBe(true);
  });

  it('unknown account → account-level error without any Unipile call', async () => {
    accountRows = [];
    const res = await visitProfile({ account_id: UNIPILE_ID, lead });
    expect(res.error).toBe(`Account not found: ${UNIPILE_ID}`);
    expect(isAccountLevelError(res.error)).toBe(true);
    expect(mockUnipileFetch).not.toHaveBeenCalled();
  });
});

describe('pauseExecutionForAccountError', () => {
  const base = { executionId: 'exec-1', executionLog: [{ action: 'x' }], stepId: 'step-1', stepType: 'linkedin_invitation' };

  function executionUpdate() {
    const call = fromCalls.find((c) => c.table === 'unipile_sequence_executions');
    return call?.ops.find(([op]) => op === 'update')?.[1][0];
  }

  it('pauses (never completes) and flags the account on a Unipile disconnect', async () => {
    await pauseExecutionForAccountError({ ...base, accountRef: ACCT_UUID, error: 'Profile fetch failed: 401 errors/disconnected_account' });

    const patch = executionUpdate();
    expect(patch.status).toBe('paused');
    expect(patch.paused_reason).toBe('account_disconnected');
    expect(patch).not.toHaveProperty('completed_reason');
    expect(patch).not.toHaveProperty('completed_at');
    expect(patch).not.toHaveProperty('first_touch_done');
    expect(patch.execution_log.at(-1).action).toBe('account_error_paused');

    const acctUpdate = fromCalls.find((c) => c.table === 'unipile_accounts' && c.ops.some(([op]) => op === 'update'));
    expect(acctUpdate).toBeTruthy();
    const acctPatch = acctUpdate!.ops.find(([op]) => op === 'update')![1][0];
    expect(acctPatch.status).toBe('disconnected');
    expect(acctPatch.last_health_error.reason).toBe('disconnected_account');
    // Never touch a user-removed account, never re-flag.
    expect(acctUpdate!.ops).toContainEqual(['eq', ['removed_by_user', false]]);
    expect(acctUpdate!.ops).toContainEqual(['in', ['status', ['active', 'rate_limited']]]);
    expect(rpcCalls).toContainEqual(['pause_executions_for_disconnected_account', { _account_id: ACCT_UUID }]);
  });

  it('pauses without flagging when our own DB says the account is missing', async () => {
    accountRows = [];
    await pauseExecutionForAccountError({ ...base, accountRef: UNIPILE_ID, error: `Account not found: ${UNIPILE_ID}` });
    expect(executionUpdate().status).toBe('paused');
    expect(fromCalls.some((c) => c.table === 'unipile_accounts' && c.ops.some(([op]) => op === 'update'))).toBe(false);
    expect(rpcCalls).toHaveLength(0);
  });
});
