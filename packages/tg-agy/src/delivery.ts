import { createHash } from 'node:crypto';
import type { Receipt } from './protocol.js';
import { reason } from './errors.js';

/** The core's intent ledger is global; native JSON-RPC IDs are only process-local. */
export function scopedId(
  prefix: string,
  sessionKey: string,
  generation: string,
  ...identity: (string | number)[]
): string {
  return prefix + ':' + createHash('sha256')
    .update(JSON.stringify([sessionKey, generation, ...identity]))
    .digest('hex').slice(0, 40);
}

export function questionAdmitted(receipt: Receipt): boolean {
  return receipt.state === 'delivered' ||
    ((receipt.state === 'queued' || receipt.state === 'deferred') && receipt.retry_retained);
}

type DeliveryOperation = 'Question' | 'Final report';
function printable(value: string): string {
  return value.replace(/[\u0000-\u001f\u007f]/g, ' ').slice(0, 2000);
}
export function receiptDiagnostic(operation: DeliveryOperation, receipt: Receipt): string | undefined {
  if (receipt.state === 'delivered') return undefined;
  let detail: string;
  if ((receipt.state === 'queued' || receipt.state === 'deferred') && receipt.retry_retained) {
    detail = 'Delivery is pending; the core retained the retry.';
  } else if (receipt.state === 'coalesced') {
    detail = 'Superseded by ' + (receipt.coalesced_by ?? 'a core replacement') + '; do not resend this intent.';
  } else if (receipt.state === 'uncertain') {
    detail = 'Delivery is unconfirmed; inspect the core receipt before any explicit recovery.';
  } else {
    detail = 'The core retained no retry; consolidate the update and inspect the reporting policy.';
  }
  if (operation === 'Question' && !questionAdmitted(receipt))
    detail += ' The native question is cancelled instead of waiting for an unretained card.';
  return printable(
    operation + ' ' + receipt.intent_id + ': ' + receipt.state + '. ' + detail +
    (receipt.reason ? ' Reason: ' + receipt.reason + '.' : '') +
    ' Reporting skill: ' + receipt.skill_url
  );
}
export function transportDiagnostic(
  operation: DeliveryOperation | 'Question cancellation' | 'Answer acknowledgement',
  intentId: string,
  error: unknown,
  skillUrl: string
): string {
  return printable(
    operation + ' ' + intentId + ': the core outcome is unconfirmed (' + reason(error) +
    '). No provider retry was started. Inspect the core receipt before explicit recovery.' +
    ' Reporting skill: ' + skillUrl
  );
}
