import { describe, it, expect, vi, beforeEach } from 'vitest';

const rpc = vi.fn();
vi.mock('../supabase', () => ({ supabase: { rpc: (...a: any[]) => rpc(...a) } }));
vi.mock('../config', () => ({ config: { appUrl: 'https://layer-staging-three.vercel.app/' } }));

import { applyOptOut, optOutUrl, resolveOptOutToken, DEFAULT_OPTOUT_TEXT } from '../lib/email-optout';

describe('email opt-out link', () => {
  beforeEach(() => rpc.mockReset());

  it('builds /opt-out?token= on the app origin (what CampaignOptOut + campaign-email-optout read)', () => {
    expect(optOutUrl('ab+c/d')).toBe('https://layer-staging-three.vercel.app/opt-out?token=ab%2Bc%2Fd');
  });

  it('appends a footer with the default sentence', () => {
    const out = applyOptOut('Hi there', 'https://x/opt-out?token=t');
    expect(out.startsWith('Hi there<br><br>')).toBe(true);
    expect(out).toContain(`${DEFAULT_OPTOUT_TEXT} <a href="https://x/opt-out?token=t"`);
  });

  it('escapes the client-authored sentence', () => {
    const out = applyOptOut('Body', 'u', '<b>Stop</b> & go');
    expect(out).toContain('&lt;b&gt;Stop&lt;/b&gt; &amp; go <a href="u"');
  });

  it('replaces an inline {{unsubscribe_link}} instead of adding a footer', () => {
    const out = applyOptOut('Click {{ unsubscribe_link }} to stop', 'u');
    expect(out).toBe('Click <a href="u" style="color:inherit;text-decoration:underline;">unsubscribe</a> to stop');
  });

  it('mints the token via get_or_create_optout_token and never throws', async () => {
    rpc.mockResolvedValueOnce({ data: 'tok', error: null });
    const ctx = { enabled: true, sequenceId: 's', clientId: 'c', contactId: 'k', leadId: null };
    expect(await resolveOptOutToken(ctx, 'a@b.nl')).toBe('tok');
    expect(rpc).toHaveBeenCalledWith('get_or_create_optout_token', {
      p_sequence_id: 's', p_client_id: 'c', p_contact_id: 'k', p_lead_id: null, p_email: 'a@b.nl',
    });
    rpc.mockResolvedValueOnce({ data: null, error: { message: 'boom' } });
    expect(await resolveOptOutToken(ctx, 'a@b.nl')).toBeNull();
    rpc.mockRejectedValueOnce(new Error('net'));
    expect(await resolveOptOutToken(ctx, 'a@b.nl')).toBeNull();
  });
});
