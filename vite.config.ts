import { execFileSync } from 'node:child_process';
import { createRequire } from 'node:module';
import path from 'node:path';
import type { Plugin } from 'vite';
import { defineConfig } from 'vitest/config';
import pkg from './package.json' with { type: 'json' };

const require = createRequire(import.meta.url);

const OUT_DIR = 'dist';

// The bundle paths come from package.json, which consumers resolve them through.
const BUNDLES: Record<string, string> = {
  es: pkg.module,
  cjs: pkg.main,
};

/**
 * The tsc script that builds the declarations; src/typescript.test.ts checks its version.
 * TypeScript 7 is installed as @typescript/native, because `typescript` is the TypeScript 6 API
 * that typescript-eslint imports. Its "exports" map hides bin/tsc, so it is found through package.json's "bin".
 */
export function tscPath(): string {
  const manifest = require.resolve('@typescript/native/package.json');
  return path.join(path.dirname(manifest), require(manifest).bin.tsc);
}

// Writes the per-module .d.ts files with tsc, which also type-checks the source: Vite has no
// declaration output and does not type-check. It hooks the ES output's writeBundle, which runs
// once per build and per rebuild under --watch, after Vite has emptied dist/, and not at all
// when bundling fails. A type error fails `vite build`; under --watch it is reported and watching goes on.
function declarations(): Plugin {
  return {
    name: 'declarations',
    apply: 'build',
    writeBundle(options) {
      if (options.format !== 'es')
        return;
      execFileSync(process.execPath, [tscPath(), '-p', 'tsconfig.build.json', '--emitDeclarationOnly'], { stdio: 'inherit' });
    },
  };
}

export default defineConfig({
  publicDir: false,
  plugins: [declarations()],
  build: {
    outDir: OUT_DIR,
    // Clears stale output; the declarations plugin writes the .d.ts files after each build
    emptyOutDir: true,
    target: 'node20',
    // A Node library: readable stack traces matter more than size
    minify: false,
    lib: {
      entry: 'src/persistentQueue.ts',
      fileName: format => path.posix.relative(OUT_DIR, BUNDLES[format]),
    },
    rolldownOptions: {
      // Node's built-ins, and the runtime dependency, which consumers install alongside
      external: [/^node:/, ...Object.keys(pkg.dependencies)],
      // Library mode ignores build.lib.formats when this is an array.
      output: [
        // Named exports: require() returns the same names import does, with the default export as .default
        { format: 'cjs', exports: 'named', strict: true },
        { format: 'es' },
      ],
    },
  },
  test: {
    environment: 'node',
    globals: true,
    // Only the TypeScript suites: smoke/ holds node:test files run by `npm run test:smoke`
    include: ['src/**/*.test.ts'],
    // `npm test` passes --coverage; below a threshold the run fails
    coverage: {
      provider: 'v8',
      include: ['src/**/*.ts'],
      exclude: ['src/**/*.test.ts', 'src/testHelpers.ts'],
      reporter: ['text-summary', 'html'],
      thresholds: { lines: 95, functions: 95, statements: 95, branches: 90 },
    },
  },
});
