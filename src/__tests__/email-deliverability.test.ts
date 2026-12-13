import { describe, it, expect } from 'vitest';
import {
  chooseBodyFormat,
  cleanHtmlFragment,
  decideAddress,
  normalizeAddressStatus,
  renderEmailBody,
  resolveAddressPolicy,
  resolveTracking,
  sanitizeSubject,
  sanitizeText,
  SIGNATURE_TOKEN,
  UNKNOWN_WAIT_MS,
} from '../lib/email-deliverability';

const OFF = { opens: false, links: false };

describe('tracking', () => {
  it('is off unless the campaign explicitly switches it on', () => {
    expect(resolveTracking(undefined)).toEqual(OFF);
    expect(resolveTracking({})).toEqual(OFF);
    expect(resolveTracking({ email_tracking: { opens: 'true' } })).toEqual(OFF);
    expect(resolveTracking({ email_tracking: { opens: true } })).toEqual({ opens: true, links: false });
  });
});

describe('text hygiene', () => {
  it('keeps Dutch characters and quotes, drops invisible characters', () => {
    const t = sanitizeText('Hoi René,\r\n\r\n\r\nZag dat jullie “groeien”​.­ Één vraag');
    expect(t).toBe('Hoi René,\n\nZag dat jullie “groeien”. Één vraag');
  });
  it('makes subjects one line', () => {
    expect(sanitizeSubject('  vraag\n over  je team ')).toBe('vraag over je team');
  });
});

describe('body format', () => {
  it('plain text when nothing needs HTML', () => {
    expect(chooseBodyFormat({ body: 'Hoi', signature: 'Taha', useHtml: false, optOut: false, tracking: OFF, mode: 'auto' })).toBe('text');
  });
  it('HTML for tracking, opt-out, html bodies or a forced mode', () => {
    expect(chooseBodyFormat({ body: 'Hoi', signature: '', useHtml: false, optOut: false, tracking: { opens: true, links: false }, mode: 'auto' })).toBe('html');
    expect(chooseBodyFormat({ body: 'Hoi', signature: '', useHtml: false, optOut: true, tracking: OFF, mode: 'auto' })).toBe('html');
    expect(chooseBodyFormat({ body: '<p>Hoi</p>', signature: '', useHtml: false, optOut: false, tracking: OFF, mode: 'auto' })).toBe('html');
    expect(chooseBodyFormat({ body: 'Hoi', signature: '', useHtml: false, optOut: false, tracking: OFF, mode: 'html' })).toBe('html');
  });
  it('renders an HTML signature as text on the text path', () => {
    const out = renderEmailBody(`Hoi Sanne,\n\nZin om te bellen?\n\n${SIGNATURE_TOKEN}`, '<p style="color:red">Taha<br><img src="x.png">Layer</p>', 'text', false);
    expect(out).toBe('Hoi Sanne,\n\nZin om te bellen?\n\nTaha\nLayer');
  });
  it('minimal HTML: paragraphs, escaped text, signature without images or styles', () => {
    const out = renderEmailBody(`Hoi <Sanne>,\nregel 2\n\n${SIGNATURE_TOKEN}`, '<div class="sig" style="font-size:9px">Taha <img src="logo.png"></div>', 'html', false);
    expect(out).toBe('<p>Hoi &lt;Sanne&gt;,<br>regel 2</p><p><div>Taha </div></p>');
  });
  it('cleans tracking pixels out of html fragments', () => {
    expect(cleanHtmlFragment('<p style="x">a<img src="https://t/p.gif" width="1"></p>')).toBe('<p>a</p>');
  });
});

describe('address gate', () => {
  const now = Date.now();
  it('normalises statuses', () => {
    expect(normalizeAddressStatus('VERIFIED')).toBe('valid');
    expect(normalizeAddressStatus('catch_all')).toBe('risky');
    expect(normalizeAddressStatus('UNVERIFIED')).toBe('risky');
    expect(normalizeAddressStatus('INVALID')).toBe('invalid');
    expect(normalizeAddressStatus(null)).toBe('unknown');
  });
  it('defaults to verified-only', () => {
    expect(resolveAddressPolicy({})).toBe('verified');
    expect(resolveAddressPolicy({ deliverability: { address_policy: 'allow_risky' } })).toBe('allow_risky');
  });
  it('sends valid, skips invalid even when any is allowed', () => {
    expect(decideAddress({ status: 'valid', policy: 'verified', waitingSinceMs: now })).toEqual({ action: 'send', risky: false });
    expect(decideAddress({ status: 'invalid', policy: 'any', waitingSinceMs: now }).action).toBe('skip');
  });
  it('waits for the background check, then treats unknown as risky', () => {
    expect(decideAddress({ status: 'unknown', policy: 'verified', waitingSinceMs: now, nowMs: now }).action).toBe('defer');
    const late = now + UNKNOWN_WAIT_MS + 1;
    expect(decideAddress({ status: 'unknown', policy: 'verified', waitingSinceMs: now, nowMs: late })).toEqual({ action: 'skip', reason: 'unverified_address' });
    expect(decideAddress({ status: 'unknown', policy: 'allow_risky', waitingSinceMs: now, nowMs: late })).toEqual({ action: 'send', risky: true });
  });
  it('risky addresses only with allow_risky', () => {
    expect(decideAddress({ status: 'risky', policy: 'verified', waitingSinceMs: now })).toEqual({ action: 'skip', reason: 'risky_address' });
    expect(decideAddress({ status: 'risky', policy: 'allow_risky', waitingSinceMs: now })).toEqual({ action: 'send', risky: true });
  });
});
