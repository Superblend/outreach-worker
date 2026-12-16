import { config } from '../config';
import { unipileFetch } from './unipile-fetch';
import { resolveAccountRow, describeUnipileError } from './account-errors';
import { normalizeAndReplace } from './variable-replace';

interface SendLinkedInMessageParams {
  account_id: string;
  lead: any;
  message: string;
  use_inmail?: boolean;
  chat_id?: string;
  /** When false, the LinkedIn invite endpoint is never called even if no chat_id is known.
   *  Use for follow-up linkedin_message steps to prevent accidental invitation sends. */
  allowInviteFallback?: boolean;
}

function extractLinkedInIdentifier(lead: any): string | null {
  const url = lead.linkedin || lead.linkedin_url || '';
  if (!url) return null;
  const match = url.match(/linkedin\.com\/in\/([^/?]+)/);
  if (match && match[1]) return match[1].replace(/\/$/, '');
  return null;
}

export async function sendLinkedInMessage(params: SendLinkedInMessageParams): Promise<any> {
  const { account_id, lead, use_inmail, allowInviteFallback = true } = params;
  const apiUrl = config.unipile.apiUrl;

  // Resolve the Unipile account
  const accountRow = await resolveAccountRow(account_id, 'account_id, status');

  if (!accountRow) {
    return { success: false, error: `Account not found: ${account_id}` };
  }

  if (accountRow.status !== 'active') {
    return { success: false, error: `Account ${account_id} is not active (${accountRow.status})` };
  }

  const unipileAccountId = accountRow.account_id;
  const personalizedMessage = normalizeAndReplace(params.message || '', lead);

  // Step 3: If a chat_id is already known, try it first. On a stale/invalid chat
  // (e.g. a 404 because the connection was removed or the stored id is wrong) fall
  // through to fresh resolution below instead of failing the whole step.
  const existingChatId = params.chat_id;
  if (existingChatId) {
    const direct = await sendToChat({
      apiUrl, unipileAccountId, chatId: existingChatId,
      personalizedMessage, use_inmail,
      providerId: null, publicIdentifier: null,
    });
    if (direct.success) return direct;
    console.warn(`[linkedin_message] stored chat ${existingChatId} failed (${direct.error}); re-resolving`);
  }

  // Step 1: Resolve provider_id from LinkedIn profile
  const publicIdentifier = extractLinkedInIdentifier(lead);
  if (!publicIdentifier) {
    return { success: false, error: 'Missing LinkedIn URL on lead' };
  }

  const profileRes = await unipileFetch(
    `${apiUrl}/api/v1/users/${publicIdentifier}?account_id=${unipileAccountId}`,
    { headers: { 'X-API-KEY': config.unipile.apiKey } }
  );

  if (!profileRes.ok) {
    const errText = await profileRes.text().catch(() => '');
    let errBody: any = errText;
    try { errBody = JSON.parse(errText); } catch {}
    return { success: false, error: describeUnipileError(errBody, profileRes.status, 'Profile fetch failed') };
  }

  const profileData = await profileRes.json().catch(() => null);
  const providerId: string | null = profileData?.provider_id || null;

  if (!providerId) {
    return { success: false, error: 'Could not get provider_id from LinkedIn profile' };
  }

  // Already a 1st-degree connection? Then MESSAGE them — never invite. Mirrors the
  // connection check in unipile-check-connection.ts. Without this, a message step
  // reached via a "connected → yes" conditional (no prior invite step, so
  // allowInviteFallback stays true) would hit the invite endpoint, get back an
  // invitation_id, and trip the phantom_message_guard — so an already-connected lead
  // is invited instead of messaged and the step is skipped. (Incident 2026-06-04, FundReport.)
  const isFirstDegree =
    profileData?.is_relationship === true ||
    profileData?.network_distance === 'FIRST_DEGREE';

  // Follow-up messages (allowInviteFallback=false) can only be delivered to a
  // 1st-degree connection. If the recipient is not connected, do NOT fall through to
  // chat-create (which 404s) — signal "not connected" so the worker waits for
  // acceptance instead of recording a failed send. (InMail / message-as-invite steps
  // keep allowInviteFallback=true and are unaffected.)
  if (!allowInviteFallback && !isFirstDegree) {
    return {
      success: false,
      notConnected: true,
      error: 'recipient_not_connected',
      provider_id: providerId,
      public_identifier: publicIdentifier,
    };
  }

  // Step 4: Try invite endpoint — only for NON-connections, and only when the step
  // allows it (follow-up steps set allowInviteFallback=false). A 1st-degree connection
  // falls through to the chat lookup / create path below and is messaged directly.
  if (allowInviteFallback && !isFirstDegree) {
    const inviteRes = await unipileFetch(`${apiUrl}/api/v1/users/invite`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-API-KEY': config.unipile.apiKey },
      body: JSON.stringify({ account_id: unipileAccountId, provider_id: providerId, message: personalizedMessage }),
    });

    if (inviteRes.ok) {
      const inviteData = await inviteRes.json().catch(() => null);
      const inviteId = inviteData?.id || inviteData?.invitation_id || inviteData?.data?.id;

      if (inviteId) {
        return {
          success: true,
          invitation_id: inviteId,
          provider_id: providerId,
          public_identifier: publicIdentifier,
          personalized_message: personalizedMessage,
        };
      }

      // 2xx but no usable ID — fall through to chat
      console.warn(`[linkedin_message] Invite 2xx but no ID for ${publicIdentifier}, falling back to chat`);
    } else {
      const inviteStatus = inviteRes.status;
      const inviteText = await inviteRes.text().catch(() => ''); // consume body

      if (inviteStatus !== 422 && inviteStatus !== 400) {
        // Non-recoverable error
        let inviteBody: any = inviteText;
        try { inviteBody = JSON.parse(inviteText); } catch {}
        return { success: false, error: describeUnipileError(inviteBody, inviteStatus, 'Invite failed') };
      }
      // 422 = already connected, 400 = message too long — fall through to chat
    }
  }

  // Step 5: Chat lookup fallback (max 3 pages × 20 = 60 chats)
  let resolvedChatId: string | undefined;
  for (let page = 1; page <= 3; page++) {
    const chatsRes = await unipileFetch(
      `${apiUrl}/api/v1/chats?account_id=${unipileAccountId}&limit=20&page=${page}`,
      { headers: { 'X-API-KEY': config.unipile.apiKey } }
    );

    if (!chatsRes.ok) break;

    const chatsData = await chatsRes.json().catch(() => null);
    const chats: any[] = chatsData?.items || [];

    const match = chats.find((c: any) => c.attendee_provider_id === providerId);
    if (match) {
      resolvedChatId = match.id;
      break;
    }

    if (chats.length < 20) break; // last page
  }

  if (resolvedChatId) {
    // Step 6: Send to found chat
    return sendToChat({
      apiUrl, unipileAccountId, chatId: resolvedChatId,
      personalizedMessage, use_inmail, providerId, publicIdentifier,
    });
  }

  // No chat found — create new chat
  const newChatRes = await unipileFetch(`${apiUrl}/api/v1/chats`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'X-API-KEY': config.unipile.apiKey },
    body: JSON.stringify({ account_id: unipileAccountId, text: personalizedMessage, attendees_ids: [providerId] }),
  });

  const newChatData = await newChatRes.json().catch(() => null);

  if (!newChatRes.ok) {
    return { success: false, error: describeUnipileError(newChatData, newChatRes.status, 'Chat create failed') };
  }

  return {
    success: true,
    message_id: newChatData?.id || null,
    chat_id: newChatData?.chat_id || null,
    provider_id: providerId,
    public_identifier: publicIdentifier,
    personalized_message: personalizedMessage,
  };
}

async function sendToChat(opts: {
  apiUrl: string;
  unipileAccountId: string;
  chatId: string;
  personalizedMessage: string;
  use_inmail?: boolean;
  providerId: string | null;
  publicIdentifier: string | null;
}): Promise<any> {
  const { apiUrl, chatId, personalizedMessage, use_inmail, providerId, publicIdentifier } = opts;

  const res = await unipileFetch(`${apiUrl}/api/v1/chats/${chatId}/messages`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'X-API-KEY': config.unipile.apiKey },
    body: JSON.stringify({ text: personalizedMessage, type: use_inmail ? 'INMAIL' : 'MESSAGE' }),
  });

  const data = await res.json().catch(() => null);

  if (!res.ok) {
    return { success: false, error: describeUnipileError(data, res.status, 'Chat send failed') };
  }

  return {
    success: true,
    message_id: data?.id || null,
    chat_id: chatId,
    provider_id: providerId,
    public_identifier: publicIdentifier,
    personalized_message: personalizedMessage,
  };
}
