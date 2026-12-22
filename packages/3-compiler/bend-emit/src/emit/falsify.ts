import { readFileSync } from 'node:fs';
import * as Bend from '../../vendor/bend2/bend.js';
import { blake3Hex } from '../blake3.js';
import type { NegativeCheckEntry, NegativeCounterexampleResult } from '../emit.js';
import { type H, type Law, refuse } from '../phases/ir.js';
import { isProofDef } from '../skeleton.js';

export type BendErrorFormatter = {
  readonly showIfBendErr: (err: unknown) => string | null;
  readonly toError: (err: unknown) => Error;
};

function falsifyLawType(book: Bend.Book, tel: H): H {
  const t = Bend.term_force(tel);
  if (t.$ === 'All') {
    return Bend.All(t.q, t.k, t.i, t.A, (x) => falsifyLawType(book, t.B(x)), t.s);
  }
  if (t.$ === 'Eql') {
    const eqTy = Bend.term_wnf(book, t.T);
    if (eqTy.$ === 'ADT' && eqTy.k === 'Bool' && book.tlds['Bool.not'] !== undefined) {
      return Bend.Eql(t.a, Bend.App(Bend.Ref('Bool.not'), t.b), t.T, t.s);
    }
    if (eqTy.$ === 'ADT' && eqTy.k === 'Nat') {
      return Bend.Eql(t.a, Bend.Ctr('Succ', [t.b]), t.T, t.s);
    }
    if (eqTy.$ === 'ADT' && eqTy.k === 'U32' && book.tlds['U32.inc'] !== undefined) {
      return Bend.Eql(t.a, Bend.App(Bend.Ref('U32.inc'), t.b), t.T, t.s);
    }
    return Bend.ADT('Empty', [], t.s);
  }
  if (t.$ === 'App' && book.tlds['Bool.not'] !== undefined) {
    const [head, args] = Bend.term_unapply(t);
    const h = Bend.term_force(head);
    if (h.$ === 'Ref' && args.length === 1 && args[0] !== undefined) {
      return Bend.App(head, Bend.App(Bend.Ref('Bool.not'), args[0]), t.s);
    }
  }
  return Bend.ADT('Empty', [], t.s);
}

export function verifyFalsifiedLaw(book: Bend.Book, law: Law, errFmt: BendErrorFormatter): NegativeCheckEntry {
  const orig = book.tlds[law.name];
  if (orig === undefined || orig.$ !== 'Def' || orig.v === null) {
    refuse(`--proven-kernel cannot run negative counterexample check on unproven law ${law.name}`);
  }
  const falsifiedT = falsifyLawType(book, orig.T);
  const scratchTlds: Record<string, Bend.TLD> = Object.create(null);
  for (const [key, entry] of Object.entries(book.tlds)) {
    scratchTlds[key] = entry;
  }
  const falsifiedDef: Bend.Def = { ...orig, T: falsifiedT };
  scratchTlds[law.name] = { ...falsifiedDef, v: null };
  const scratchTmps: Record<string, Map<string, string>> = Object.create(null);
  const scratch: Bend.Book = {
    tlds: scratchTlds,
    ctrs: book.ctrs,
    order: book.order,
    tmps: scratchTmps,
    hols: 0,
  };
  try {
    Bend.term_check(
      scratch,
      { t: Bend.Ref(law.name), n: 0, def: law.name, qs: [], u: orig.u },
      falsifiedT,
      Bend.None(),
      Bend.Typ(Bend.Qua(Bend.Lone())),
      Bend.ctx_nil(),
      0,
    );
  } catch (err) {
    refuse(`negative counterexample type construction failed for law ${law.name}:\n${errFmt.toError(err).message}`);
  }
  let rejected = false;
  try {
    Bend.def_check(scratch, law.name, falsifiedDef);
  } catch (err) {
    if (errFmt.showIfBendErr(err) === null) throw errFmt.toError(err);
    rejected = true;
  }
  if (!rejected) {
    refuse(
      `--proven-kernel negative counterexample check failed for law ${law.name}: falsified claim unexpectedly passed Bend2 verification (law may be vacuous)`,
    );
  }
  return {
    kind: 'falsified-law',
    name: law.name,
    rejectedDef: law.name,
    digest: law.canonKey,
    passed: true,
  };
}

export async function runVerifyNegativeCounterexample(
  file: string,
  errFmt: BendErrorFormatter,
): Promise<NegativeCounterexampleResult> {
  let rawSource: string;
  try {
    rawSource = readFileSync(file, 'utf8');
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    refuse(`negative counterexample file could not be read (${file}): ${msg}`);
  }
  const digest = blake3Hex(rawSource);
  const book = Bend.book_nil();
  let rootStart: number;
  try {
    rootStart = await Bend.book_load(book, file, '', new Map());
  } catch (err) {
    refuse(`negative counterexample ${file} failed to parse/load:\n${errFmt.toError(err).message}`);
  }
  const rootOrder = book.order.slice(rootStart);
  if (rootOrder[0] === undefined) {
    refuse(`negative counterexample ${file} declares no definitions to falsify`);
  }

  const allTlds: Record<string, Bend.TLD> = Object.create(null);
  for (const [key, entry] of Object.entries(book.tlds)) {
    allTlds[key] = entry;
  }
  const rootKeys = new Set(rootOrder);
  const importTlds: Record<string, Bend.TLD> = Object.create(null);
  for (const [key, entry] of Object.entries(allTlds)) {
    if (!rootKeys.has(key)) importTlds[key] = entry;
  }
  const importTmps: Record<string, Map<string, string>> = Object.create(null);
  const importBook: Bend.Book = {
    tlds: importTlds,
    ctrs: book.ctrs,
    order: book.order.slice(0, rootStart),
    tmps: importTmps,
    hols: 0,
  };
  try {
    Bend.book_valid(importBook, 0);
  } catch (err) {
    refuse(
      `negative counterexample ${file} failed while checking imported dependencies:\n${errFmt.toError(err).message}`,
    );
  }

  const last = new Map<string, number>();
  for (let i = 0; i < book.order.length; i++) {
    const key = book.order[i];
    if (key !== undefined) last.set(key, i);
  }
  const checkTlds: Record<string, Bend.TLD> = Object.create(null);
  for (const [key, entry] of Object.entries(importBook.tlds)) {
    checkTlds[key] = entry;
  }
  for (const [key, entry] of Object.entries(allTlds)) {
    if (checkTlds[key] !== undefined) continue;
    checkTlds[key] = last.has(key) && entry.$ === 'Def' ? { ...entry, v: null } : entry;
  }
  const checkBook: Bend.Book = {
    tlds: checkTlds,
    ctrs: book.ctrs,
    order: book.order.slice(0, rootStart),
    tmps: importBook.tmps,
    hols: 0,
  };

  let checkedProofAttempts = 0;
  for (let i = rootStart; i < book.order.length; i++) {
    const k = book.order[i];
    if (k === undefined) continue;
    const tld = allTlds[k];
    if (tld === undefined) continue;
    const fin = last.get(k) === i;
    if (tld.$ === 'ADT') {
      const adtTlds: Record<string, Bend.TLD> = Object.create(null);
      for (const [key, entry] of Object.entries(checkBook.tlds)) {
        adtTlds[key] = entry;
      }
      const adtBook: Bend.Book = {
        tlds: adtTlds,
        ctrs: book.ctrs,
        order: [...checkBook.order, k],
        tmps: checkBook.tmps,
        hols: 0,
      };
      try {
        Bend.book_valid(adtBook, checkBook.order.length);
      } catch (err) {
        refuse(`negative counterexample ${file} has an invalid ADT declaration ${k}:\n${errFmt.toError(err).message}`);
      }
      checkBook.order.push(k);
      continue;
    }

    try {
      Bend.term_check(
        checkBook,
        { t: Bend.Ref(k), n: 0, def: k, qs: [], u: tld.u },
        tld.T,
        Bend.None(),
        Bend.Typ(Bend.Qua(Bend.Lone())),
        Bend.ctx_nil(),
        0,
      );
    } catch (err) {
      refuse(
        `negative counterexample ${file} has an ill-typed declaration ${k} (a negative theorem statement must typecheck before its proof fails):\n${errFmt.toError(err).message}`,
      );
    }

    if (fin && tld.v !== null) {
      const proofDef = isProofDef(checkBook, tld);
      if (proofDef) checkedProofAttempts += 1;
      try {
        tld.e = Bend.def_check(checkBook, k, tld);
      } catch (err) {
        const diagnostic = errFmt.showIfBendErr(err);
        if (proofDef && diagnostic !== null) {
          return {
            file,
            digest,
            rejectedDef: Bend.name_key(k),
            diagnostic,
          };
        }
        refuse(`negative counterexample ${file} failed in non-proof helper ${k}:\n${errFmt.toError(err).message}`);
      }
      checkBook.tlds[k] = tld;
    }
    checkBook.order.push(k);
  }

  if (checkedProofAttempts === 0) {
    refuse(`negative counterexample ${file} declares no proof attempt (add a proof body such as \`{==}\` to falsify)`);
  }
  refuse(`negative counterexample ${file} unexpectedly passed Bend2 verification (no falsified proof was rejected)`);
}
