/**
 * Invite-note test (2026-12-21): does a LinkedIn invite WITHOUT a note get accepted more often than
 * one with a note? Acceptance on the test workspaces was 3-17% (healthy is 25-40%), and the notes
 * that went out described the person's own company back to them, which reads like a bot.
 *
 * Turned on per campaign, never by default:
 *   unipile_sequences.configuration.invite_note_test = {
 *     enabled: true,
 *     starts_at?: ISO time   invites before this go out exactly as they were written (approved copy
 *                            stays untouched for the next day)
 *     no_note_share?: 0..1   share of people whose invite goes out without a note (default 0.5)
 *   }
 *
 * Assignment is deterministic (FNV-1a of the execution id + a salt), so retries never switch arm and
 * the split is independent of the copy A/B (configuration.variants), which hashes the plain id.
 * A note the founder wrote or edited by hand (step_overrides[step].by === 'founder') always goes out:
 * the test only ever drops notes Layer wrote. The arm is stored on the step result as
 * response_data.invite_arm ('no_note' | 'note'), so acceptance can be read per arm.
 *
 * Volume: nothing here sends more or fewer invites; it only decides whether the invite carries a note.
 */

export type InviteArm = 'no_note' | 'note';

function hash(s: string): number {
  let h = 2166136261;
  for (const ch of s) h = Math.imul(h ^ ch.charCodeAt(0), 16777619) >>> 0;
  return h;
}

export function inviteNoteArm(
  seqConfig: Record<string, any> | null | undefined,
  executionId: string,
  overrideBy?: string | null,
  now: number = Date.now(),
): InviteArm | null {
  const t = seqConfig?.invite_note_test;
  if (!t || t.enabled !== true) return null;
  if (typeof t.starts_at === 'string' && Number.isFinite(Date.parse(t.starts_at)) && now < Date.parse(t.starts_at)) return null;
  if (overrideBy === 'founder') return null;
  const share = typeof t.no_note_share === 'number' && t.no_note_share >= 0 && t.no_note_share <= 1 ? t.no_note_share : 0.5;
  const bucket = (hash(`${executionId}:invite_note`) % 1000) / 1000;
  return bucket < share ? 'no_note' : 'note';
}

/** The step configuration for the no-note arm: every field a note could be read from is emptied. */
export function withoutNote(cfg: Record<string, any> | null | undefined): Record<string, any> {
  return { ...(cfg || {}), invitation_message: '', message_body: '', message: '' };
}

/**
 * What the profile we already fetched says about how likely this person is to accept (2026-12-21):
 * shared connections, a full profile, premium / open profile, follower count. Stored on the invite's
 * step result so acceptance can be read against it later. No extra LinkedIn call.
 */
export function pickProfileSignals(p: any): Record<string, unknown> | null {
  if (!p || typeof p !== "object") return null;
  const num = (v: unknown) => (typeof v === "number" && Number.isFinite(v) ? v : null);
  const out: Record<string, unknown> = {
    shared_connections: num(p.shared_connections_count ?? p.mutual_connections_count),
    connections: num(p.connections_count),
    followers: num(p.follower_count ?? p.followers_count),
    premium: typeof p.is_premium === "boolean" ? p.is_premium : null,
    open_profile: typeof p.is_open_profile === "boolean" ? p.is_open_profile : null,
    has_photo: p.profile_picture_url ? true : p.profile_picture_url === null ? false : null,
    network_distance: typeof p.network_distance === "string" ? p.network_distance : null,
  };
  return Object.values(out).some((v) => v !== null) ? out : null;
}
