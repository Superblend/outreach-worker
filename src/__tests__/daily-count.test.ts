import { describe, it, expect } from 'vitest';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { isNotDueYet } from '../lib/linkedin-helpers';

const now = Date.parse('2026-12-17T08:16:48Z');

describe('isNotDueYet', () => {
  it('drops a duplicate once the person was moved to later', () => {
    expect(isNotDueYet('2026-12-17T20:15:23.282Z', now)).toBe(true);
    expect(isNotDueYet('2026-12-17T08:22:00Z', now)).toBe(true);
  });
  it('lets due, just-due and unknown times through', () => {
    expect(isNotDueYet('2026-12-17T08:00:02Z', now)).toBe(false);
    expect(isNotDueYet('2026-12-17T08:17:10Z', now)).toBe(false);
    expect(isNotDueYet(null, now)).toBe(false);
    expect(isNotDueYet('nonsense', now)).toBe(false);
  });
});

describe('giving a counted send back', () => {
  const src = readFileSync(join(__dirname, '../workers/execution.worker.ts'), 'utf8');
  it('calls the DB function once, in one helper, with the parameters it really has', () => {
    expect(src.match(/rpc\('rollback_daily_limit_increment'/g)).toHaveLength(1);
    expect(src).toContain('p_message_type: preIncrementedMessageType');
    expect(src).not.toContain('p_action_type');
  });
});
