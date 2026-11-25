/**
 * Floating-Effect check (run by `pnpm test` / `pnpm check:effects`).
 *
 * An Effect is a description: building one does nothing until it is run or
 * yielded. A statement like `docker("rm", name);` inside `Effect.gen` silently
 * does nothing. This check type-checks the workspace with the TypeScript 5
 * compiler API (TypeScript 7, used for `pnpm typecheck`, has no JS API) and
 * reports every expression statement whose value is an Effect.
 */
import { dirname, relative, resolve } from "node:path";
import { Console, Effect } from "effect";
import ts from "typescript-api";

const root = resolve(import.meta.dirname, "..");

export interface Floating {
  file: string;
  line: number;
  text: string;
}

/** Expression statements whose type is an Effect (or a union containing one). */
export const findFloatingEffects = (tsconfig = resolve(root, "tsconfig.json")) =>
  Effect.sync(() => {
    const cfg = ts.getParsedCommandLineOfConfigFile(tsconfig, {}, { ...ts.sys, onUnRecoverableConfigFileDiagnostic: () => undefined });
    if (!cfg) throw new Error(`cannot read ${tsconfig}`);
    const program = ts.createProgram({ rootNames: cfg.fileNames, options: { ...cfg.options, noEmit: true } });
    const checker = program.getTypeChecker();
    const isEffect = (t: ts.Type): boolean => {
      if (t.isUnion()) return t.types.some(isEffect);
      // Effect values carry the "~effect/Effect" type id (Effect 4).
      return t.getProperties().some((p) => p.getName() === "~effect/Effect");
    };
    const out: Floating[] = [];
    for (const sf of program.getSourceFiles()) {
      if (sf.isDeclarationFile || sf.fileName.includes("node_modules")) continue;
      const visit = (n: ts.Node) => {
        if (ts.isExpressionStatement(n)) {
          const e = n.expression;
          const consumed = ts.isYieldExpression(e) || ts.isAwaitExpression(e) || ts.isVoidExpression(e) || (ts.isBinaryExpression(e) && e.operatorToken.kind >= ts.SyntaxKind.FirstAssignment && e.operatorToken.kind <= ts.SyntaxKind.LastAssignment);
          if (!consumed && isEffect(checker.getTypeAtLocation(e))) {
            const { line } = sf.getLineAndCharacterOfPosition(n.getStart());
            out.push({ file: relative(root, sf.fileName), line: line + 1, text: n.getText().slice(0, 120) });
          }
        }
        ts.forEachChild(n, visit);
      };
      visit(sf);
    }
    return out;
  });

if (process.argv[1] && resolve(process.argv[1]) === resolve(dirname(import.meta.filename), "check-floating-effects.ts")) {
  Effect.runPromise(
    // The workspace, and the storefront (a browser project with its own tsconfig).
    Effect.all([findFloatingEffects(), findFloatingEffects(resolve(root, "apps/shop-web/tsconfig.json")), findFloatingEffects(resolve(root, "apps/insights-web/tsconfig.json"))]).pipe(
      Effect.map((xs) => xs.flat()),
      Effect.tap((f) => Effect.forEach(f, (x) => Console.error(`${x.file}:${x.line}  floating Effect: ${x.text}`), { discard: true })),
      Effect.tap((f) => Console.log(f.length ? `${f.length} floating Effect(s)` : "no floating Effects")),
      Effect.map((f) => (process.exitCode = f.length ? 1 : 0)),
    ),
  );
}
