import { describe, it, expect } from 'vitest';
import { inviteNoteArm, withoutNote } from '../lib/invite-note-test';
import { invitationNote, resolveStepContent } from '../lib/ab-variants';
import { pickProfileSignals } from '../lib/invite-note-test';

const on = { invite_note_test: { enabled: true } };
const ids = Array.from({ length: 400 }, (_, i) => `exec-${i}-${(i * 7919).toString(16)}`);

describe('invite-note test', () => {
  it('is off unless the campaign turns it on', () => {
    expect(inviteNoteArm(null, 'x')).toBeNull();
    expect(inviteNoteArm({}, 'x')).toBeNull();
    expect(inviteNoteArm({ invite_note_test: { enabled: false } }, 'x')).toBeNull();
  });

  it('waits for starts_at, so copy already approved for today goes out as written', () => {
    const cfg = { invite_note_test: { enabled: true, starts_at: '2026-12-22T09:00:00Z' } };
    expect(inviteNoteArm(cfg, 'x', null, Date.parse('2026-12-21T12:00:00Z'))).toBeNull();
    expect(inviteNoteArm(cfg, 'x', null, Date.parse('2026-12-22T10:00:00Z'))).not.toBeNull();
  });

  it('never drops a note the founder wrote', () => {
    for (const id of ids.slice(0, 50)) expect(inviteNoteArm(on, id, 'founder')).toBeNull();
  });

  it('is stable per person and splits roughly in half', () => {
    const arms = ids.map((id) => inviteNoteArm(on, id, 'layer'));
    expect(ids.map((id) => inviteNoteArm(on, id, 'layer'))).toEqual(arms);
    const noNote = arms.filter((a) => a === 'no_note').length;
    expect(noNote).toBeGreaterThan(150);
    expect(noNote).toBeLessThan(250);
  });

  it('honours no_note_share', () => {
    const none = ids.filter((id) => inviteNoteArm({ invite_note_test: { enabled: true, no_note_share: 0 } }, id) === 'no_note');
    const all = ids.filter((id) => inviteNoteArm({ invite_note_test: { enabled: true, no_note_share: 1 } }, id) === 'no_note');
    expect(none.length).toBe(0);
    expect(all.length).toBe(ids.length);
  });

  it('the no-note arm sends an empty note even when Layer wrote one for this person', () => {
    const content = resolveStepContent({
      stepType: 'linkedin_invitation',
      configuration: { invitation_message: 'Hoi {{firstName}}, template' },
      executionId: 'e1',
      override: { text: 'Hoi Jan, per-person note', by: 'layer' },
    });
    expect(invitationNote(content.configuration)).toBe('Hoi Jan, per-person note');
    expect(invitationNote(withoutNote(content.configuration))).toBe('');
  });

  it('keeps only the profile facts that matter for acceptance', () => {
    expect(pickProfileSignals(null)).toBeNull();
    expect(pickProfileSignals({ provider_id: 'x' })).toBeNull();
    expect(pickProfileSignals({ shared_connections_count: 4, is_premium: false, profile_picture_url: 'https://x' })).toMatchObject({ shared_connections: 4, premium: false, has_photo: true });
  });
});
