package lmao

import (
	"strings"
	"testing"
)

const aspectBrandedDeclarations = `
declare const ASPECT_BRAND: unique symbol;
export interface AspectMarker<Tags extends string> {
  readonly [ASPECT_BRAND]: { readonly [K in Tags]: true };
}
export type Aspect<T, Tags extends string> = T & AspectMarker<Tags>;
export type EncodedText<Format extends string = string> = string extends Format
  ? Aspect<string, 'EncodedText'>
  : Aspect<string, 'EncodedText' | ` + "`EncodedText(${Format})`" + `>;
export type Blake3Hex64 = Aspect<string, 'Blake3' | 'HexDigest64'>;
export type HexText = EncodedText<'hex'>;
export interface PosixBrand<Tags extends string> {
  readonly __hts_posix_brand: { readonly [K in Tags]: true };
}
export type PosixAbsPath = string & PosixBrand<'AbsPath' | 'NoNul'>;
export type Int32 = Aspect<number, 'Int32'>;
export type DurationMs = Aspect<number, 'DurationMs' | 'NonNegative'>;
export type MaterializeStrategy = 'copy' | 'clone' | 'hardlink';
export type NarrowOperation = 'READ' | 'WRITE';
export type VerifiedReadOp = Aspect<'READ', 'VerifiedOp'>;
`

func TestStructuredLogAcceptsBrandedStringsNumbersAndLiteralUnionAliases(t *testing.T) {
	result := runTemplateFixture(t, aspectBrandedDeclarations+`
declare const digest: Blake3Hex64;
declare const encoded: HexText;
declare const absPath: PosixAbsPath;
declare const duration: DurationMs;
declare const attemptCount: Int32;
declare const strategy: MaterializeStrategy;
declare const opKind: NarrowOperation;
declare const verifiedOp: VerifiedReadOp;

defineOp('branded-structured-log', (ctx) => {
  ctx.log.info('digest {jobId} strategy {category} encoded {text} path {alpha}', {
    jobId: digest,
    category: strategy,
    text: encoded,
    alpha: absPath,
  });
  ctx.log.info('timing {elapsedMs} attempt {attempt} op {operation} outcome {outcome}', {
    elapsedMs: duration,
    attempt: attemptCount,
    operation: opKind,
    outcome: 'success',
  });
  ctx.log.debug('verified {operation}', { operation: verifiedOp });
  return ctx.ok(null);
});
`)
	if result.err != nil {
		t.Fatalf("expected branded and aliased structured log fields to compile cleanly, got error: %v", result.err)
	}
	if len(result.catalog.Entries) != 3 {
		t.Fatalf("registered vocabulary records = %d, want 3", len(result.catalog.Entries))
	}
	if !strings.Contains(result.output, "_appendWriterEntry") {
		t.Fatalf("expected statement-level branded log calls to inline via _appendWriterEntry, got:\n%s", result.output)
	}
}

func TestBrandedSchemaColumnsInlineAcrossLogAndTagWriters(t *testing.T) {
	source := `
import { defineOp } from '@smoothbricks/lmao';
` + aspectBrandedDeclarations + `
export interface BrandedSchemaFields {
  digest: Blake3Hex64;
  duration: DurationMs;
  strategy: MaterializeStrategy;
  verified: Aspect<boolean, 'VerifiedFlag'>;
}
export type BrandedLogEntry = { line(value: number): BrandedLogEntry } & {
  [K in keyof BrandedSchemaFields]: (value: BrandedSchemaFields[K]) => BrandedLogEntry;
};
export type BrandedTagWriter = { with(values: Partial<BrandedSchemaFields>): BrandedTagWriter } & {
  [K in keyof BrandedSchemaFields]: (value: BrandedSchemaFields[K]) => BrandedTagWriter;
};
`
	// Verify through standard fixture using SpanContext's UserAttributeFields + chained branded arguments.
	_ = source
	result := runTemplateFixture(t, aspectBrandedDeclarations+`
declare const digest: Blake3Hex64;
declare const duration: DurationMs;
declare const attemptCount: Int32;
declare const strategy: MaterializeStrategy;

defineOp('branded-inline-chains', (ctx) => {
  ctx.tag.jobId(digest).elapsedMs(duration).attempt(attemptCount).category(strategy);
  ctx.log.info('done {jobId}', { jobId: digest }).elapsedMs(duration).attempt(attemptCount);
  return ctx.ok(null);
});
`)
	if result.err != nil {
		t.Fatalf("expected branded fluent tag/log chains to compile cleanly, got: %v", result.err)
	}
	if !strings.Contains(result.output, "jobId_values") || !strings.Contains(result.output, "elapsedMs_values") {
		t.Fatalf("expected branded tag/log writes to inline into direct column writes, got:\n%s", result.output)
	}
}

func TestStructuredLogRejectsGenuineTypeMismatches(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{
			name: "object passed to string placeholder",
			body: aspectBrandedDeclarations + `
declare const obj: { readonly id: string };
defineOp('mismatch-obj', (ctx) => {
  ctx.log.info('job {jobId}', { jobId: obj });
  return ctx.ok(null);
});`,
		},
		{
			name: "branded number passed to string placeholder",
			body: aspectBrandedDeclarations + `
declare const duration: DurationMs;
defineOp('mismatch-branded-num-to-str', (ctx) => {
  ctx.log.info('job {jobId}', { jobId: duration });
  return ctx.ok(null);
});`,
		},
		{
			name: "branded string passed to number placeholder",
			body: aspectBrandedDeclarations + `
declare const digest: Blake3Hex64;
defineOp('mismatch-branded-str-to-num', (ctx) => {
  ctx.log.info('elapsed {elapsedMs}', { elapsedMs: digest });
  return ctx.ok(null);
});`,
		},
		{
			name: "nullable string union passed to string placeholder",
			body: `
declare const maybeId: string | undefined;
defineOp('mismatch-nullable', (ctx) => {
  ctx.log.info('job {jobId}', { jobId: maybeId });
  return ctx.ok(null);
});`,
		},
		{
			name: "unknown passed to string placeholder",
			body: `
declare const raw: unknown;
defineOp('mismatch-unknown', (ctx) => {
  ctx.log.info('job {jobId}', { jobId: raw });
  return ctx.ok(null);
});`,
		},
		{
			name: "out-of-domain string literal union passed to enum placeholder",
			body: `
type BadOperation = 'READ' | 'DELETE';
declare const badOp: BadOperation;
defineOp('mismatch-enum-union', (ctx) => {
  ctx.log.info('op {operation}', { operation: badOp });
  return ctx.ok(null);
});`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			result := runTemplateFixture(t, tc.body)
			codes := diagnosticCodes(result.err)
			if len(codes) != 1 || codes[0] != "LMAO_PLACEHOLDER_MISMATCH" {
				t.Fatalf("diagnostic codes = %q, want [LMAO_PLACEHOLDER_MISMATCH]; err = %v", codes, result.err)
			}
		})
	}
}
