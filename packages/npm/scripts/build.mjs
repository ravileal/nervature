// Dual ESM + CJS + .d.ts build with plain `tsc` (no bundler, no extra deps).
//
// Two compilations of the same sources:
//   - tsconfig.esm.json -> dist/esm  (module: NodeNext, emits ESM)
//   - tsconfig.cjs.json -> dist/cjs  (module: CommonJS, emits CJS)
// Then a per-directory package.json marker pins the format the Node loader must
// assume for each tree, so package.json "exports" can serve both conditions.
import { execFileSync } from 'node:child_process';
import { writeFileSync, mkdirSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const tsc = join(root, 'node_modules', '.bin', 'tsc');

function run(args) {
  execFileSync(tsc, args, { cwd: root, stdio: 'inherit' });
}

run(['-p', 'tsconfig.esm.json']);
run(['-p', 'tsconfig.cjs.json']);

mkdirSync(join(root, 'dist', 'esm'), { recursive: true });
mkdirSync(join(root, 'dist', 'cjs'), { recursive: true });
writeFileSync(join(root, 'dist', 'esm', 'package.json'), JSON.stringify({ type: 'module' }, null, 2) + '\n');
writeFileSync(join(root, 'dist', 'cjs', 'package.json'), JSON.stringify({ type: 'commonjs' }, null, 2) + '\n');

console.log('build: dist/esm (ESM) + dist/cjs (CJS) + .d.ts emitted');
