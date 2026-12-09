/**
 * A/B versions must actually send from the worker, and be recorded the way the
 * edge function does (response_data.ab_variant), or Layer's copy tests never
 * send version B and the winner flow has nothing to compare.
 */
import { describe, it, expect } from 'vitest';
import { pickVariant, resolveStepContent, invitationNote } from '../lib/ab-variants';

// Same FNV-1a as the edge function's pickVariant.
function edgeIndex(executionId: string, n: number) {
  let h = 2166136261;
  for (const ch of String(executionId)) h = Math.imul(h ^ ch.charCodeAt(0), 16777619) >>> 0;
  return h % n;
}

const ids = Array.from({ length: 400 }, (_, i) => `00000000-0000-4000-8000-${String(i).padStart(12, '0')}`);
const emailCfg = {
  subject: 'Base subject',
  body: 'Base body',
  variants: [
    { id: 'A', subject: 'Base subject', body: 'Base body' },
    { id: 'B', subject: 'B subject', body: 'B body', by: 'layer' },
  ],
};

describe('pickVariant', () => {
  it('returns null without variants', () => {
    expect(pickVariant({ body: 'x' }, 'e1')).toBeNull();
    expect(pickVariant({ variants: [] }, 'e1')).toBeNull();
    expect(pickVariant(null, 'e1')).toBeNull();
  });

  it('matches the edge assignment and is stable per execution', () => {
    for (const id of ids) {
      const v = pickVariant(emailCfg, id)!;
      expect(v.id).toBe(['A', 'B'][edgeIndex(id, 2)]);
      expect(pickVariant(emailCfg, id)!.id).toBe(v.id);
    }
  });

  it('splits roughly evenly', () => {
    const b = ids.filter((id) => pickVariant(emailCfg, id)!.id === 'B').length;
    expect(b).toBeGreaterThan(140);
    expect(b).toBeLessThan(260);
  });

  it('never picks inactive variants; a lone winner goes to everyone', () => {
    const cfg = { ...emailCfg, variants: [{ ...emailCfg.variants[0], active: false }, { ...emailCfg.variants[1], active: true }] };
    for (const id of ids) expect(pickVariant(cfg, id)!.id).toBe('B');
    const allOff = { variants: emailCfg.variants.map((v) => ({ ...v, active: false })) };
    expect(pickVariant(allOff, ids[0])).toBeNull();
  });

  it('ignores variants without an id and empty fields', () => {
    const v = pickVariant({ variants: [{ body: 'no id' }, { id: 'B', body: '  ', subject: 'S' }] }, 'e')!;
    expect(v).toEqual({ id: 'B', fields: { subject: 'S' } });
  });
});

describe('resolveStepContent', () => {
  const idFor = (want: string, cfg: any) => ids.find((id) => pickVariant(cfg, id)!.id === want)!;

  it('email: variant body + subject, records ab_variant', () => {
    const r = resolveStepContent({ stepType: 'email', configuration: emailCfg, executionId: idFor('B', emailCfg) });
    expect(r.configuration.body).toBe('B body');
    expect(r.configuration.subject).toBe('B subject');
    expect(r.abVariant).toBe('B');
    const a = resolveStepContent({ stepType: 'email', configuration: emailCfg, executionId: idFor('A', emailCfg) });
    expect(a.configuration.body).toBe('Base body');
    expect(a.abVariant).toBe('A');
  });

  it('a per-person override beats the variant and records nothing', () => {
    const r = resolveStepContent({
      stepType: 'email', configuration: emailCfg, executionId: idFor('B', emailCfg),
      override: { text: 'Hand written', by: 'layer' },
    });
    expect(r.configuration.body).toBe('Hand written');
    expect(r.configuration.subject).toBe('Base subject');
    expect(r.abVariant).toBeNull();
    expect(r.usedOverride).toBe(true);
    const s = resolveStepContent({ stepType: 'email', configuration: emailCfg, executionId: 'x', override: { text: 'T', subject: 'Own' } });
    expect(s.configuration.subject).toBe('Own');
  });

  it('blank override falls through to the variant', () => {
    const r = resolveStepContent({ stepType: 'email', configuration: emailCfg, executionId: idFor('B', emailCfg), override: { text: '  ' } });
    expect(r.configuration.body).toBe('B body');
    expect(r.abVariant).toBe('B');
  });

  it('no variants: base template, no ab_variant', () => {
    const r = resolveStepContent({ stepType: 'email', configuration: { body: 'b', subject: 's' }, executionId: 'e' });
    expect(r.configuration).toEqual({ body: 'b', subject: 's' });
    expect(r.abVariant).toBeNull();
  });

  it('LinkedIn message: variant message_body wins over a legacy message', () => {
    const cfg = { message_body: 'Base', message: 'Legacy', variants: [{ id: 'A', message_body: 'Base' }, { id: 'B', message_body: 'Version B' }] };
    const r = resolveStepContent({ stepType: 'linkedin_message', configuration: cfg, executionId: idFor('B', cfg) });
    expect(r.configuration.message_body || r.configuration.message).toBe('Version B');
    expect(r.abVariant).toBe('B');
  });

  it('LinkedIn invitation: variant note is sent', () => {
    const cfg = { invitation_message: 'Base note', variants: [{ id: 'A', invitation_message: 'Base note' }, { id: 'B', invitation_message: 'B note' }] };
    const r = resolveStepContent({ stepType: 'linkedin_invitation', configuration: cfg, executionId: idFor('B', cfg) });
    expect(invitationNote(r.configuration)).toBe('B note');
    expect(r.abVariant).toBe('B');
  });

  it('LinkedIn invitation: no_note variant sends without a note, even with legacy fields', () => {
    const cfg = {
      invitation_message: 'Base note', message: 'Legacy note',
      variants: [{ id: 'A', invitation_message: 'Base note' }, { id: 'B', invitation_message: '', no_note: true, by: 'layer' }],
    };
    const b = resolveStepContent({ stepType: 'linkedin_invitation', configuration: cfg, executionId: idFor('B', cfg) });
    expect(invitationNote(b.configuration)).toBe('');
    expect(b.abVariant).toBe('B');
    const a = resolveStepContent({ stepType: 'linkedin_invitation', configuration: cfg, executionId: idFor('A', cfg) });
    expect(invitationNote(a.configuration)).toBe('Base note');
    expect(a.abVariant).toBe('A');
  });

  it('LinkedIn invitation: override beats a no_note variant', () => {
    const cfg = { invitation_message: '', variants: [{ id: 'B', invitation_message: '', no_note: true }] };
    const r = resolveStepContent({ stepType: 'linkedin_invitation', configuration: cfg, executionId: 'e', override: { text: 'Personal note' } });
    expect(invitationNote(r.configuration)).toBe('Personal note');
    expect(r.abVariant).toBeNull();
  });

  it('does not mutate the stored step configuration', () => {
    const cfg = JSON.parse(JSON.stringify(emailCfg));
    resolveStepContent({ stepType: 'email', configuration: cfg, executionId: idFor('B', cfg) });
    expect(cfg).toEqual(emailCfg);
  });
});

describe('invitationNote', () => {
  it('reads invitation_message first, then legacy fields', () => {
    expect(invitationNote({ invitation_message: 'Hi', message_body: 'Old' })).toBe('Hi');
    expect(invitationNote({ message_body: 'Old' })).toBe('Old');
    expect(invitationNote({ invitation_message: '', message: 'Older' })).toBe('Older');
    expect(invitationNote({})).toBe('');
    expect(invitationNote(null)).toBe('');
  });
});
