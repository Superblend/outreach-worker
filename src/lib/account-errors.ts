import { supabase } from '../supabase';

/**
 * Account-level failures: the SENDER is broken, not the person.
 *
 * A disconnected LinkedIn session answers every call with
 * `401 errors/disconnected_account` while `GET /accounts/<id>` still says OK,
 * so the account looks connected and the worker used to complete every lead
 * on the first try (1,514 + 1,241 leads burned on prod, 2026-12-02/03).
 * Failures in this set must never complete an execution: the execution is
 * paused until the account is healthy again, and the account is flagged so
 * nothing else is dispatched to it.
 */

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export function isUuid(value: unknown): value is string {
  return typeof value === 'string' && UUID_RE.test(value);
}

/**
 * Builds a readable error from a Unipile error body. Unipile puts the reason in
 * `type` / `title` / `detail` (RFC 7807 style); older code read only
 * `error || message`, which dropped it and left a bare "failed: 401".
 * The status always stays in the text so status-based checks keep working.
 */
export function describeUnipileError(data: any, status: number | string, prefix: string): string {
  const parts: string[] = [`${prefix}: ${status}`];
  if (data && typeof data === 'object') {
    const type = typeof data.type === 'string' ? data.type : '';
    const text = [data.detail, data.title, data.message, data.error]
      .find((v) => typeof v === 'string' && v.trim()) as string | undefined;
    if (type) parts.push(type);
    if (text && text !== type) parts.push(`- ${text}`);
  } else if (typeof data === 'string' && data.trim()) {
    parts.push(`- ${data.trim().slice(0, 300)}`);
  }
  return parts.join(' ');
}

const ACCOUNT_ERROR_PATTERNS = [
  'account not found',
  'disconnected_account',
  'disconnected account',
  'account appears to be disconnected',
  'is not active',
  'account not active',
  'invalid_credentials',
  'expired_credentials',
  'invalid credentials',
  'credentials',
  'checkpoint',
  'reconnect',
  'session expired',
  'account_restricted',
  'provider_unreachable',
  'missing required linkedin account',
];

/** True when the failure belongs to the sending account, not to the lead. */
export function isAccountLevelError(message: string | null | undefined): boolean {
  if (!message) return false;
  const lower = message.toLowerCase();
  if (ACCOUNT_ERROR_PATTERNS.some((p) => lower.includes(p))) return true;
  // Any 401 from Unipile means our call was not authorised for this account.
  return /\b401\b/.test(lower);
}

/**
 * True when Unipile itself said the account is unusable (as opposed to our
 * own DB saying so). Only these flip `unipile_accounts.status`.
 */
export function isProviderAccountError(message: string | null | undefined): boolean {
  if (!isAccountLevelError(message)) return false;
  const lower = (message || '').toLowerCase();
  return !(
    lower.startsWith('account not found') ||
    lower.includes('is not active') ||
    lower.includes('account not active') ||
    lower.includes('missing required linkedin account')
  );
}

export interface AccountRow {
  id: string;
  account_id: string;
  status: string;
  [key: string]: any;
}

/**
 * Loads a `unipile_accounts` row by its internal uuid OR by its Unipile
 * account id. Executions are supposed to carry the uuid, but campaigns created
 * by autopilot-campaign stored the Unipile id in
 * `configuration.selectedLinkedInAccountId`, and `.eq('id', <non-uuid>)` errors
 * out, which surfaced as "Account not found: <unipile id>".
 */
export async function resolveAccountRow(
  ref: string | null | undefined,
  columns = 'id, account_id, status',
): Promise<AccountRow | null> {
  if (!ref) return null;
  const cols = /^\s*id\s*(,|$)/.test(columns) ? columns : `id, ${columns}`;
  const query = (supabase.from('unipile_accounts').select(cols) as any);
  const { data, error } = isUuid(ref)
    ? await query.eq('id', ref).limit(1).maybeSingle()
    : await query.eq('account_id', ref).order('updated_at', { ascending: false }).limit(1).maybeSingle();
  if (error || !data) return null;
  return data as AccountRow;
}

/**
 * Flags the account as needing a reconnect and pauses everything assigned to
 * it. Never touches an account the user removed (removed_by_user) or one that
 * is already flagged; the health sweep flips it back to active once Unipile
 * answers `/users/me` again.
 */
export async function markAccountNeedsReconnect(accountRowId: string, error: string, source = 'outreach-worker'): Promise<void> {
  if (!isUuid(accountRowId)) return;
  const now = new Date().toISOString();
  try {
    const { data: updated } = await (supabase
      .from('unipile_accounts')
      .update({
        status: 'disconnected',
        last_health_error: { reason: 'disconnected_account', source, error: error.slice(0, 500), detected_at: now },
        last_health_check_at: now,
        last_auth_failure_at: now,
        updated_at: now,
      })
      .eq('id', accountRowId)
      .in('status', ['active', 'rate_limited'])
      .eq('removed_by_user', false)
      .select('id, client_id, provider, email, display_name') as any);

    if (Array.isArray(updated) && updated.length > 0) {
      console.warn(`🔌 Account ${accountRowId} flagged disconnected: ${error}`);
      const acct = updated[0];
      await supabase.from('monitoring_alerts').insert({
        kind: 'account_disconnected',
        payload: { account_id: accountRowId, client_id: acct.client_id, provider: acct.provider, source, error: error.slice(0, 500) },
      });
    }
    await supabase.rpc('pause_executions_for_disconnected_account', { _account_id: accountRowId });
  } catch (err: any) {
    console.warn(`⚠️ Failed to flag account ${accountRowId}:`, err?.message || err);
  }
}
