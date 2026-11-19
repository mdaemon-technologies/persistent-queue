// ESLint flat config; src/lint.test.ts checks which files it covers. typescript-eslint parses
// with the TypeScript 6 API (the `typescript` alias), while tsc type-checks with TypeScript 7.
import js from '@eslint/js';
import stylistic from '@stylistic/eslint-plugin';
import { defineConfig, globalIgnores } from 'eslint/config';
import globals from 'globals';
import tseslint from 'typescript-eslint';

export default defineConfig([
  // Built output, the coverage report, and the release notes the maintainer writes locally
  globalIgnores(['dist/', 'coverage/', 'release/']),
  // A stale eslint-disable comment fails the lint instead of warning
  { linterOptions: { reportUnusedDisableDirectives: 'error' } },
  js.configs.recommended,
  {
    files: ['**/*.ts', '**/*.mts', '**/*.cts'],
    extends: [tseslint.configs.recommended],
  },
  {
    // MDaemon style: statements, and interface and type members, end with a semicolon, and a
    // non-block body goes on the line below its if, else, for or while (or in braces)
    plugins: { '@stylistic': stylistic },
    rules: {
      '@stylistic/semi': ['error', 'always'],
      '@stylistic/no-extra-semi': 'error',
      '@stylistic/member-delimiter-style': 'error',
      '@stylistic/nonblock-statement-body-position': ['error', 'below'],
    },
  },
  {
    // Tests pass values the types forbid, to check the runtime validation, and load the built bundles untyped
    files: ['src/**/*.test.ts'],
    rules: { '@typescript-eslint/no-explicit-any': 'off' },
  },
  {
    // The smoke tests and the config files run on plain Node. ESLint already reads .cjs files as CommonJS.
    files: ['**/*.js', '**/*.mjs', '**/*.cjs'],
    languageOptions: { globals: globals.node },
  },
]);
