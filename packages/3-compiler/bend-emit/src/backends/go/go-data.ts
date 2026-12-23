// Go List runtime, ADT interface/struct definitions, and top-level function loop shells.
import { adtCtors } from '../../phases/frontend.js';
import { type Program, type TcoCtx, tyName } from '../../phases/ir.js';
import { goExpr, goReads, goStmt, resetGoUnpackSeq } from './emit-expr-stmt.js';
import { goCtorName, goName, goNatHelpers, goTy, goU32Helpers } from './names-and-helpers.js';

export function goData(p: Program): string {
  resetGoUnpackSeq();
  let out = `type List[T any] struct { Head T; Tail *List[T] }

func listAppend[T any](a, b *List[T]) *List[T] {
  var head *List[T]
  end := &head
  for ; a != nil; a = a.Tail { *end = &List[T]{Head: a.Head}; end = &(*end).Tail }
  *end = b
  return head
}

${goNatHelpers(p.natOps)}${goU32Helpers(p.u32Ops)}`;
  for (const adt of p.adts) {
    const an = tyName(adt);
    const marker = goName('is', an);
    out += `\ntype ${goName('Type', an)} interface { ${marker}() }\n`;
    for (const c of adtCtors(adt)) {
      const name = goCtorName(adt, c.name);
      out += `type ${name} struct { ${c.fields.map((f, i) => `F${i} ${goTy(f.ty)}`).join('; ')} }\nfunc (${name}) ${marker}() {}\n`;
    }
  }
  for (const f of p.fns) {
    const used = new Set<string>();
    goReads(f.body, used, f);
    if (f.tailRecursive && f.additiveAcc?.initExpr !== undefined) {
      goReads({ k: 'ret', e: f.additiveAcc.initExpr }, used, f);
    }
    const sig = `func ${goName('Fn', f.name)}(${f.params.map((x) => `${x.name} ${goTy(x.ty)}`).join(', ')}) ${goTy(f.ret)}`;
    if (f.tailRecursive) {
      const tcoParams = f.additiveAcc !== undefined ? [...f.params, f.additiveAcc] : f.params;
      const accDecl =
        f.additiveAcc !== undefined
          ? `\tvar ${f.additiveAcc.name} ${goTy(f.additiveAcc.ty)} = ${
              f.additiveAcc.initExpr !== undefined
                ? goExpr(f.additiveAcc.initExpr)
                : f.additiveAcc.ty.k === 'u32'
                  ? (f.additiveAcc.init ?? 0) >>> 0
                  : (f.additiveAcc.init ?? 0)
            }\n`
          : '';
      const tco: TcoCtx = { name: f.name, params: tcoParams };
      out += `\n${sig} {\n${accDecl}tail:\n\tfor {\n${goStmt(f.body, used, '\t\t', tco)}\t}\n}\n`;
    } else if (f.trmc === true && f.ret.k === 'list') {
      const elTy = goTy(f.ret.el);
      const tco: TcoCtx = { name: f.name, params: f.params, trmcElTy: elTy };
      const decls = `\tvar __trmcHead *List[${elTy}]\n\t__trmcEnd := &__trmcHead\n`;
      out += `\n${sig} {\n${decls}tail:\n\tfor {\n${goStmt(f.body, used, '\t\t', tco)}\t}\n}\n`;
    } else if (f.recordTrmc !== undefined) {
      const retGo = goTy(f.ret);
      const tco: TcoCtx = { name: f.name, params: f.params, recordTrmc: f.recordTrmc, recordRetTy: retGo };
      const decls = [
        ...f.recordTrmc.listFields.map((lf) => {
          const elTy = goTy(lf.elTy);
          return `\tvar __trmcHead_${lf.idx} *List[${elTy}]\n\t__trmcEnd_${lf.idx} := &__trmcHead_${lf.idx}\n`;
        }),
        ...f.recordTrmc.addFields.map((af) => `\tvar __trmcA_${af.idx} ${goTy(af.ty)}\n`),
      ].join('');
      out += `\n${sig} {\n${decls}tail:\n\tfor {\n${goStmt(f.body, used, '\t\t', tco)}\t}\n}\n`;
    } else if (f.optionTrmc !== undefined) {
      const elTy = goTy(f.optionTrmc.elTy);
      const retGo = goTy(f.ret);
      const tco: TcoCtx = { name: f.name, params: f.params, optionTrmc: f.optionTrmc, recordRetTy: retGo };
      const decls = `\tvar __trmcHead *List[${elTy}]\n\t__trmcEnd := &__trmcHead\n`;
      out += `\n${sig} {\n${decls}tail:\n\tfor {\n${goStmt(f.body, used, '\t\t', tco)}\t}\n}\n`;
    } else if (f.rightFold !== undefined) {
      const retGo = goTy(f.ret);
      const tco: TcoCtx = { name: f.name, params: f.params, rightFold: f.rightFold, recordRetTy: retGo };
      const decls =
        f.rightFold.captured.length === 0
          ? '\t__rfDepth := 0\n'
          : `\ttype __rfFrame struct { ${f.rightFold.captured.map((c, i) => `a${i} ${goTy(c.ty)}`).join('; ')} }\n\tvar __rfStack []__rfFrame\n`;
      out += `\n${sig} {\n${decls}tail:\n\tfor {\n${goStmt(f.body, used, '\t\t', tco)}\t}\n}\n`;
    } else {
      out += `\n${sig} {\n${goStmt(f.body, used, '\t', null)}}\n`;
    }
  }
  return out;
}
