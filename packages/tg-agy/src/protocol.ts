import { Ajv2020, type ValidateFunction } from 'ajv/dist/2020.js';
import { schema } from './generated/schema.js';
import type {
  Initialize,
  InitializeResult,
  Manifest,
  SessionRegister,
  SessionRegistration,
  SessionConnect,
  ReportSubmit,
  Receipt,
  ReceiptGet,
  QuestionOpen,
  QuestionCancel,
  EventAck,
  ExtensionMessage,
  SessionPrompt,
  SessionCancel,
  QuestionAnswer,
  PolicyFeedback,
  PresenceReceipt,
} from './generated/protocol.js';
import { ProviderError } from './errors.js';

export * from './generated/protocol.js';
export const PROTOCOL = 'tg-extension/v1';
export const PROVIDER_ID = 'agy';
export const CAPABILITIES: Manifest['capabilities'] = [
  'reports',
  'questions',
  'prompts',
  'cancel',
  'feedback',
  'answer_receipts',
  'presence',
];
const ajv = new Ajv2020({ strict: true, allowUnionTypes: true, allErrors: false });
ajv.addSchema(schema);
function decoder<T>(name: string): (value: unknown) => T {
  const check: ValidateFunction<T> = ajv.compile<T>({ $ref: schema.$id + '#/$defs/' + name });
  return (value) => {
    if (!check(value)) throw new ProviderError('protocol_invalid', 'Invalid tg-cli ' + name + ' payload');
    return value;
  };
}
const messageCheck = ajv.compile<ExtensionMessage>(schema);
export function decodeMessage(value: unknown): ExtensionMessage {
  if (!messageCheck(value)) throw new ProviderError('protocol_invalid', 'Invalid tg-cli extension message');
  return value;
}
export const decodeManifest = decoder<Manifest>('Manifest');
export const decodeInitialize = decoder<InitializeResult>('InitializeResult');
export const decodeRegistration = decoder<SessionRegistration>('SessionRegistration');
export const decodeReceipt = decoder<Receipt>('Receipt');
export const decodePrompt = decoder<SessionPrompt>('SessionPrompt');
export const decodeCancel = decoder<SessionCancel>('SessionCancel');
export const decodeAnswer = decoder<QuestionAnswer>('QuestionAnswer');
export const decodeFeedback = decoder<PolicyFeedback>('PolicyFeedback');
export const decodePresence = decoder<PresenceReceipt>('PresenceReceipt');

export interface Core {
  initialize(input: Initialize): Promise<InitializeResult>;
  register(input: SessionRegister): Promise<SessionRegistration>;
  connect(input: SessionConnect): Promise<unknown>;
  report(input: ReportSubmit): Promise<Receipt>;
  receipt(input: ReceiptGet): Promise<Receipt>;
  question(input: QuestionOpen): Promise<Receipt>;
  cancelQuestion(input: QuestionCancel): Promise<unknown>;
  ack(input: EventAck): Promise<unknown>;
}
