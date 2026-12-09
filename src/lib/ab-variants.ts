/**
 * A/B copy tests + per-person messages: decides the words a step sends.
 *
 * A step may carry configuration.variants: [{ id: "A", subject, body, ... },
 * { id: "B", ... }], written by the builder's A/B section, the strategist's
 * add_variant and the campaign optimizer. Mirrors pickVariant in the edge
 * function unipile-execute-sequence-step exactly, so a person gets the same
 * version whichever path sends their step:
 *   - only variants with an id and active !== false count (a picked winner
 *     retires the others, so a single remaining variant applies to everyone);
 *   - assignment is deterministic: FNV-1a hash of the execution id, mod the
 *     number of live variants. Retries never switch copy, and every step of one
 *     execution lands on the same index, so a follow-up thread stays on the
 *     version that opened it. There are no weights: live variants split evenly;
 *   - non-empty string fields among subject/body/message_body/
 *     invitation_message replace the step text;
 *   - no_note === true is the optimizer's "connection request without a note"
 *     version: the invitation goes out with an empty note.
 *
 * Precedence: a per-person step_overrides text (founder, or Layer approved by
 * the founder) beats the variant, which beats the base template. When an
 * override applies the variant is skipped entirely and ab_variant is not
 * recorded, so hand-written messages never pollute a test's rates.
 */

const AB_FIELDS = ['subject', 'body', 'message_body', 'invitation_message'] as const;

export interface PickedVariant {
  id: string;
  fields: Record<string, unknown>;
}

export function pickVariant(config: any, executionId: string): PickedVariant | null {
  const variants = Array.isArray(config?.variants)
    ? config.variants.filter((v: any) => v && v.active !== false && v.id)
    : [];
  if (!variants.length) return null;
  let h = 2166136261;
  for (const ch of String(executionId)) h = Math.imul(h ^ ch.charCodeAt(0), 16777619) >>> 0;
  const v = variants[h % variants.length];
  const fields: Record<string, unknown> = {};
  for (const k of AB_FIELDS) if (typeof v[k] === 'string' && v[k].trim()) fields[k] = v[k];
  if (v.no_note === true) fields.invitation_message = '';
  return { id: String(v.id), fields };
}

export interface StepContent {
  /** Step configuration with the chosen words applied. */
  configuration: Record<string, any>;
  /** Variant id to store as response_data.ab_variant, or null. */
  abVariant: string | null;
  /** True when a per-person step_overrides text was used. */
  usedOverride: boolean;
  /** The override's author, for logging. */
  overrideBy?: string;
}

export function resolveStepContent(params: {
  stepType: string;
  configuration: Record<string, any> | null | undefined;
  executionId: string;
  override?: { text?: unknown; subject?: unknown; by?: string } | null;
}): StepContent {
  const base = { ...(params.configuration || {}) };
  const o = params.override;
  if (o && typeof o.text === 'string' && o.text.trim()) {
    const text = o.text;
    const subject = typeof o.subject === 'string' && o.subject.trim() ? o.subject : null;
    return {
      configuration: {
        ...base,
        ...(params.stepType === 'email'
          ? { body: text, ...(subject ? { subject } : {}) }
          : params.stepType === 'linkedin_invitation'
            ? { invitation_message: text, message: text }
            : { message_body: text, message: text }),
      },
      abVariant: null,
      usedOverride: true,
      overrideBy: o.by,
    };
  }

  const variant = pickVariant(base, params.executionId);
  if (!variant) return { configuration: base, abVariant: null, usedOverride: false };
  const cfg: Record<string, any> = { ...base, ...variant.fields };
  // The worker's LinkedIn sends read message_body before message; keep the
  // legacy alias in step with the variant so a stale `message` can't win.
  if (typeof variant.fields.message_body === 'string') cfg.message = variant.fields.message_body;
  // no_note: clear the legacy note fields too, so nothing falls back to a note.
  if (variant.fields.invitation_message === '' && params.stepType === 'linkedin_invitation') {
    cfg.message_body = '';
    cfg.message = '';
  }
  return { configuration: cfg, abVariant: variant.id, usedOverride: false };
}

/**
 * The note for a LinkedIn invitation. The builder stores it in
 * invitation_message (what the edge path sends); older steps used
 * message_body / message. An explicit empty invitation_message from a no_note
 * variant means "send without a note".
 */
export function invitationNote(cfg: Record<string, any> | null | undefined): string {
  const c = cfg || {};
  if (typeof c.invitation_message === 'string' && c.invitation_message.trim()) return c.invitation_message;
  return c.message_body || c.message || '';
}
