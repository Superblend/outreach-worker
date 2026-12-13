// Deliverability rules for campaign email (2026-12-13).
//
// Goal: a cold email should look like the founder typed it in their own mail
// client to one person, because that is what lands in the Primary tab.
//
//   - No tracking by default. An open pixel is a remote image and link
//     tracking rewrites every URL to a shared redirect domain: both are classic
//     bulk-mail markers (Promotions tab, spam filters). A campaign can switch
//     them on explicitly (configuration.email_tracking.{opens,links}).
//   - Plain text when nothing needs HTML. Unipile documents plain-text sending
//     for Google, Microsoft and IMAP via a `Content-Type: text/plain;
//     charset=utf-8` custom header (developer.unipile.com/docs/send-email). A
//     text/plain message has no "HTML-only" penalty and is exactly what a person
//     typing a short note produces. HTML is still needed when the client's
//     signature is HTML, when the unsubscribe link is on, or when tracking is on
//     (a pixel needs HTML). EMAIL_BODY_FORMAT=html forces the old path.
//   - When HTML is needed it is minimal: <p> per paragraph, <br> per line, no
//     inline styles, no classes, no images (signature logos are stripped).
//   - Text is normalised (NFC, CRLF → LF) and invisible characters that spam
//     filters treat as obfuscation (zero-width spaces, soft hyphens, BOM) are
//     removed. Dutch characters and curly quotes are valid UTF-8 and are left
//     alone; the request declares charset=utf-8.

export interface EmailTracking {
  opens: boolean;
  links: boolean;
}

/** Per-campaign tracking switch. Default OFF: only an explicit `true` turns a channel on. */
export function resolveTracking(sequenceConfiguration: any): EmailTracking {
  const t = sequenceConfiguration?.email_tracking;
  return { opens: t?.opens === true, links: t?.links === true };
}

const INVISIBLE = /[​-‍⁠﻿­]/g;

/** Unicode-normalise and remove characters a reader can't see but a filter can. */
export function sanitizeText(text: string): string {
  return String(text ?? '')
    .normalize('NFC')
    .replace(INVISIBLE, '')
    .replace(/ /g, ' ')
    .replace(/\r\n?/g, '\n')
    .replace(/[ \t]+\n/g, '\n')
    .replace(/\n{3,}/g, '\n\n')
    .trim();
}

/** One line, single spaces, no invisible characters. */
export function sanitizeSubject(subject: string): string {
  return sanitizeText(subject).replace(/\s+/g, ' ').trim();
}

const HTML_TAG = /<\/?(p|br|div|a|span|b|strong|i|em|u|ul|ol|li|table|tr|td|img|font|h[1-6]|hr)\b[^>]*>/i;

export function looksLikeHtml(text: string): boolean {
  return HTML_TAG.test(text || '');
}

function escapeHtml(text: string): string {
  return text.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
}

/** Plain text → the HTML a mail client produces for a typed note: <p> per paragraph, <br> per line. */
export function textToMinimalHtml(text: string): string {
  return sanitizeText(text)
    .split(/\n{2,}/)
    .map((para) => `<p>${para.split('\n').map(escapeHtml).join('<br>')}</p>`)
    .join('');
}

/**
 * Strip what makes an HTML fragment look like a newsletter: images (tracking
 * pixels, logos), inline styles, classes, <font>, <style>/<script> blocks.
 * Text and links survive.
 */
export function cleanHtmlFragment(html: string): string {
  return String(html || '')
    .replace(/<(script|style)\b[^>]*>[\s\S]*?<\/\1>/gi, '')
    .replace(/<img\b[^>]*>/gi, '')
    .replace(/\s(style|class|bgcolor|color|face|size|width|height)\s*=\s*("[^"]*"|'[^']*'|[^\s>]+)/gi, '')
    .replace(/<\/?font\b[^>]*>/gi, '')
    .replace(/<\/?span\s*>/gi, '');
}

/** An HTML signature reduced to text, for the plain-text path. */
export function htmlToText(html: string): string {
  return sanitizeText(
    String(html || '')
      .replace(/<br\s*\/?>/gi, '\n')
      .replace(/<\/(p|div|li|tr|h[1-6])>/gi, '\n')
      .replace(/<a\b[^>]*href=["']([^"']+)["'][^>]*>([\s\S]*?)<\/a>/gi, (_m, href, label) => {
        const l = String(label).replace(/<[^>]+>/g, '').trim();
        return l && l !== href && !href.startsWith('mailto:') ? `${l} (${href})` : l || href;
      })
      .replace(/<[^>]+>/g, '')
      .replace(/&nbsp;/g, ' ')
      .replace(/&amp;/g, '&')
      .replace(/&lt;/g, '<')
      .replace(/&gt;/g, '>')
      .replace(/&quot;/g, '"')
      .replace(/&#39;/g, "'"),
  );
}

export type BodyFormat = 'text' | 'html';

/** Which format this email goes out in. See the header for the rules. */
export function chooseBodyFormat(p: {
  body: string;
  signature: string;
  useHtml: boolean;
  optOut: boolean;
  tracking: EmailTracking;
  mode?: string;
}): BodyFormat {
  const mode = (p.mode || process.env.EMAIL_BODY_FORMAT || 'auto').toLowerCase();
  if (mode === 'html') return 'html';
  if (p.useHtml || p.optOut || p.tracking.opens || p.tracking.links) return 'html';
  if (looksLikeHtml(p.body)) return 'html';
  // An HTML signature is converted to text rather than forcing HTML, unless
  // the operator said to keep HTML signatures intact.
  if (looksLikeHtml(p.signature) && mode === 'auto-keep-signature') return 'html';
  return 'text';
}

/** Placeholder the signature is spliced into, so it can be rendered per format. */
export const SIGNATURE_TOKEN = '\u0000LAYER_SIGNATURE\u0000';

/**
 * Render body + signature in the chosen format. `bodyWithToken` is the body
 * after variable replacement, with {{signature}} replaced by SIGNATURE_TOKEN.
 */
export function renderEmailBody(bodyWithToken: string, signature: string, format: BodyFormat, bodyIsHtml: boolean): string {
  const sig = signature || '';
  if (format === 'text') {
    const sigText = looksLikeHtml(sig) ? htmlToText(sig) : sanitizeText(sig);
    return sanitizeText(bodyWithToken.split(SIGNATURE_TOKEN).join(sigText));
  }
  const sigHtml = looksLikeHtml(sig) ? cleanHtmlFragment(sig) : textToMinimalHtml(sig).replace(/^<p>|<\/p>$/g, '');
  if (bodyIsHtml) {
    return cleanHtmlFragment(bodyWithToken.normalize('NFC').replace(INVISIBLE, '')).split(SIGNATURE_TOKEN).join(sigHtml);
  }
  // Escape the text first (the token has no &, < or >, so it survives), then splice the HTML signature in.
  return textToMinimalHtml(bodyWithToken).split(SIGNATURE_TOKEN).join(sigHtml);
}

/* ─────────────────────────── address quality ─────────────────────────── */

export type AddressPolicy = 'verified' | 'allow_risky' | 'any';

/** configuration.deliverability.address_policy, default 'verified' (only verified-valid addresses get a first email). */
export function resolveAddressPolicy(sequenceConfiguration: any): AddressPolicy {
  const v = String(sequenceConfiguration?.deliverability?.address_policy || '').toLowerCase();
  return v === 'allow_risky' || v === 'any' ? (v as AddressPolicy) : 'verified';
}

export type AddressStatus = 'valid' | 'invalid' | 'risky' | 'unknown';

/** Normalise the many spellings (Icypeas, Prospeo, our own email_confidence values). */
export function normalizeAddressStatus(raw: string | null | undefined): AddressStatus {
  const v = String(raw || '').trim().toLowerCase();
  if (!v) return 'unknown';
  if (['verified', 'valid', 'deliverable', 'high', 'ok'].includes(v)) return 'valid';
  if (['invalid', 'undeliverable', 'bounce', 'bounced', 'hard_bounce', 'not_valid', 'low'].includes(v)) return 'invalid';
  if (['risky', 'catch_all', 'catch-all', 'catchall', 'accept_all', 'unverified', 'medium', 'unknown_risky'].includes(v)) return 'risky';
  return 'unknown';
}

export type AddressDecision =
  | { action: 'send'; risky: boolean }
  | { action: 'skip'; reason: string }
  | { action: 'defer'; reason: string; untilMs: number };

/** How long a never-checked address may wait for the background check before it is treated as risky. */
export const UNKNOWN_WAIT_MS = Number(process.env.EMAIL_UNKNOWN_ADDRESS_WAIT_MS ?? 24 * 3600_000);
const UNKNOWN_RECHECK_MS = 2 * 3600_000;

/**
 * Decide whether the FIRST email of a thread may go to this address.
 * Follow-ups are not gated: the first email already reached them.
 */
export function decideAddress(p: {
  status: AddressStatus;
  policy: AddressPolicy;
  waitingSinceMs: number;
  nowMs?: number;
}): AddressDecision {
  const now = p.nowMs ?? Date.now();
  if (p.status === 'invalid') return { action: 'skip', reason: 'invalid_address' };
  if (p.policy === 'any') return { action: 'send', risky: p.status !== 'valid' };
  if (p.status === 'valid') return { action: 'send', risky: false };
  if (p.status === 'unknown' && now - p.waitingSinceMs < UNKNOWN_WAIT_MS) {
    return { action: 'defer', reason: 'address_check_pending', untilMs: now + UNKNOWN_RECHECK_MS };
  }
  // risky, or unknown after the wait
  if (p.policy === 'allow_risky') return { action: 'send', risky: true };
  return { action: 'skip', reason: p.status === 'risky' ? 'risky_address' : 'unverified_address' };
}

/** Share of a mailbox's daily emails that may go to risky (catch-all / unverified) addresses. */
export const RISKY_DAILY_SHARE = Number(process.env.EMAIL_RISKY_DAILY_SHARE ?? 0.2);
