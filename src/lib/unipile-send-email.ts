import { config } from '../config';
import { unipileFetch } from './unipile-fetch';
import { resolveAccountRow, describeUnipileError } from './account-errors';
import { normalizeAndReplace } from './variable-replace';
import { applyOptOut, optOutUrl, resolveOptOutToken, type OptOutContext } from './email-optout';
import {
  chooseBodyFormat,
  renderEmailBody,
  sanitizeSubject,
  SIGNATURE_TOKEN,
  type EmailTracking,
} from './email-deliverability';

interface SendEmailParams {
  account_id: string;
  lead: any;
  subject: string;
  body: string;
  use_html?: boolean;
  in_reply_to_message_id?: string;
  original_subject?: string;
  /** Set when the campaign has the unsubscribe link switched on. */
  opt_out?: OptOutContext;
  /** Per-campaign tracking (configuration.email_tracking). Omitted = both OFF. */
  tracking?: EmailTracking;
}

export async function sendEmail(params: SendEmailParams): Promise<any> {
  const { account_id, lead, use_html, in_reply_to_message_id, original_subject } = params;
  const apiUrl = config.unipile.apiUrl;

  // Fetch real Unipile account_id and signature
  const accountRow = await resolveAccountRow(account_id, 'account_id, status, email_signature');

  if (!accountRow) {
    return { success: false, error: `Account not found: ${account_id}` };
  }

  if (accountRow.status !== 'active') {
    return { success: false, error: `Account ${account_id} is not active (${accountRow.status})` };
  }

  const unipileAccountId = accountRow.account_id;
  const signature = accountRow.email_signature || '';

  // Replace template variables. The signature goes in as a token so it can be
  // rendered for the chosen format (an HTML signature in a plain-text email
  // would show its tags).
  let subject = sanitizeSubject(normalizeAndReplace(params.subject, lead));
  const bodyWithToken = normalizeAndReplace(params.body, lead, SIGNATURE_TOKEN);

  // Determine if this is a reply
  const isReply = !!in_reply_to_message_id;
  let replySubject: string | undefined;

  if (isReply) {
    // Compute reply subject. Unipile accepts the exact same subject or a Re: prefix.
    const baseSubject = sanitizeSubject(original_subject || subject);
    replySubject = /^re\s?:/i.test(baseSubject) ? baseSubject : `Re: ${baseSubject}`;
    subject = replySubject;
  } else {
    if (!subject.trim()) {
      return { success: false, error: 'Missing required subject for new email' };
    }
  }

  const tracking: EmailTracking = params.tracking ?? { opens: false, links: false };
  const optOutOn = !!(params.opt_out?.enabled && lead?.email);
  const format = chooseBodyFormat({ body: bodyWithToken, signature, useHtml: !!use_html, optOut: optOutOn, tracking });
  let htmlBody = renderEmailBody(bodyWithToken, signature, format, !!use_html);

  // Unsubscribe link, if the campaign asked for one (forces HTML above). After
  // rendering, otherwise the anchor would be escaped into visible markup.
  // Every failure path here leaves the email unchanged rather than blocking it:
  // a missing footer is recoverable, a campaign that stops sending is not.
  if (optOutOn && params.opt_out) {
    const token = await resolveOptOutToken(params.opt_out, lead.email);
    if (token) {
      htmlBody = applyOptOut(htmlBody, optOutUrl(token), params.opt_out.text);
    } else {
      console.warn(`[optout] no token for ${lead.email}; sending without a footer`);
    }
  }

  // Build email payload. tracking_options is always sent explicitly so the
  // account/provider default can never switch tracking on behind our back.
  const payload: any = {
    account_id: unipileAccountId,
    subject,
    body: htmlBody,
    to: [{ display_name: `${lead.first_name || ''} ${lead.last_name || ''}`.trim(), identifier: String(lead.email).trim() }],
    tracking_options: { opens: tracking.opens, links: tracking.links },
  };
  if (format === 'html') {
    payload.body_type = 'HTML';
  } else {
    // Documented by Unipile for Google, Microsoft and IMAP: sends a text/plain part.
    payload.custom_headers = [{ name: 'Content-Type', value: 'text/plain; charset=utf-8' }];
  }

  if (isReply && in_reply_to_message_id) {
    payload.reply_to = in_reply_to_message_id;
  }

  const res = await unipileFetch(`${apiUrl}/api/v1/emails`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json; charset=utf-8',
      'X-API-KEY': config.unipile.apiKey,
    },
    body: JSON.stringify(payload),
  });

  const data = await res.json().catch(() => null);

  if (!res.ok) {
    return { success: false, error: describeUnipileError(data, res.status, 'Email send failed') };
  }

  return {
    success: true,
    provider_id: data?.provider_id || data?.object?.provider_id || data?.id,
    tracking_id: data?.tracking_id || data?.object?.id || data?.id,
    subject,
    body: htmlBody,
    body_format: format,
    tracking,
    was_reply: isReply,
  };
}
