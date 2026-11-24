// Checks the ESLint setup in eslint.config.js: which files it lints, with which rules, and that
// the repository passes `npm run lint`.
import { spawnSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { ESLint } from 'eslint';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');

const eslint = new ESLint({ cwd: root });

// The rule IDs ESLint reports for some code, as if it were the file at path (which need not exist)
async function ruleIds(path: string, code: string): Promise<(string | null)[]> {
  const [result] = await eslint.lintText(code, { filePath: resolve(root, path) });
  return result.messages.map(message => message.ruleId);
}

describe('eslint.config.js', () => {
  // typescript-eslint's rules show that TypeScript is parsed and its recommended rules apply
  test.each([
    'src/example.ts',
    'src/internal/example.test.ts',
    'vite.config.ts',
    'test-types/example.mts',
    'test-types/example.cts',
    'test-types/example.bundler.ts',
  ])('lints %s with the TypeScript rules', async path => {
    expect(await ruleIds(path, "const value: string = '';\n")).toEqual(['@typescript-eslint/no-unused-vars']);
  }, 30000);

  // Tests pass values the types forbid, to check the runtime validation
  test.each([
    ['src/example.ts', ['@typescript-eslint/no-explicit-any']],
    ['test-types/example.mts', ['@typescript-eslint/no-explicit-any']],
    ['src/example.test.ts', []],
    ['src/internal/example.test.ts', []],
  ])('in %s, any is reported: %j', async (path, expected) => {
    expect(await ruleIds(path, 'export const value: any = 1;\n')).toEqual(expected);
  }, 30000);

  // So a stale disable comment fails CI rather than warning
  test('reports an unused eslint-disable comment as an error', async () => {
    const [result] = await eslint.lintText('// eslint-disable-next-line no-undef\nexport const value = 1;\n', { filePath: resolve(root, 'src/example.ts') });
    expect(result.messages.map(({ ruleId, severity }) => ({ ruleId, severity }))).toEqual([{ ruleId: null, severity: 2 }]);
  }, 30000);

  test('lints the CommonJS smoke tests as Node scripts', async () => {
    const code = "'use strict';\nconst fs = require('node:fs');\nprocess.exitCode = 0;\nmodule.exports = fs;\nmissing();\n";
    expect(await ruleIds('smoke/example.cjs', code)).toEqual(['no-undef']);
  }, 30000);

  test('lints the ES module smoke tests as Node modules', async () => {
    const code = "import fs from 'node:fs';\nprocess.exitCode = 0;\nexport default fs;\nmissing();\n";
    expect(await ruleIds('smoke/example.mjs', code)).toEqual(['no-undef']);
  }, 30000);

  // MDaemon style: every statement ends with a semicolon, and a non-block body goes on the line
  // below its if, else, for or while, never on the same line. Braced bodies are allowed too.
  const styled = [
    'src/example.ts',
    'src/internal/example.test.ts',
    'vite.config.ts',
    'test-types/example.mts',
    'test-types/example.cts',
    'eslint.config.js',
    'smoke/example.cjs',
    'smoke/example.mjs',
  ];

  test.each(styled)('in %s, a statement without its semicolon is reported', async path => {
    expect(await ruleIds(path, 'console.log(1)\n')).toEqual(['@stylistic/semi']);
  }, 30000);

  test.each(styled)('in %s, an extra semicolon is reported', async path => {
    expect(await ruleIds(path, 'console.log(1);;\n')).toEqual(['@stylistic/no-extra-semi']);
  }, 30000);

  test.each(styled)('in %s, a non-block body on the line of its if, else, for or while is reported', async path => {
    const code = [
      'function f(that) {',
      '  if (!that) return;',
      '  if (that.length) that.pop();',
      '  else that.push(1);',
      '  for (const item of that) console.log(item);',
      '  while (that.length) that.pop();',
      '}',
      'f([]);',
      '',
    ].join('\n');
    expect(await ruleIds(path, code)).toEqual(Array(5).fill('@stylistic/nonblock-statement-body-position'));
  }, 30000);

  test.each(styled)('in %s, a non-block body on the line below, or a braced body, passes', async path => {
    const code = [
      'function f(that) {',
      '  if (!that)',
      '    return;',
      '  if (that.length)',
      '    that.pop();',
      '  else if (that.size) {',
      '    that.clear();',
      '  }',
      '  else',
      '    that.push(1);',
      '  for (const item of that)',
      '    console.log(item);',
      '}',
      'f([]);',
      '',
    ].join('\n');
    expect(await ruleIds(path, code)).toEqual([]);
  }, 30000);

  test('in TypeScript, interface and type literal members end with a semicolon', async () => {
    const code = 'export interface A {\n  a: number,\n  b: string\n}\nexport type B = {\n  c: number\n};\n';
    expect(await ruleIds('src/example.ts', code)).toEqual(Array(3).fill('@stylistic/member-delimiter-style'));
  }, 30000);

  test.each(['eslint.config.js', 'src/persistentQueue.ts', 'smoke/exercise.cjs'])('lints %s', async path => {
    expect(await eslint.isPathIgnored(resolve(root, path))).toBe(false);
  });

  test.each(['dist/persistentQueue.mjs', 'dist/persistentQueue.cjs', 'dist/persistentQueue.d.ts', 'coverage/prettify.js'])('ignores the generated %s', async path => {
    expect(await eslint.isPathIgnored(resolve(root, path))).toBe(true);
  });
});

describe('npm run lint', () => {
  // ESLint prints nothing when the code is clean, so a failure shows its report. A spawn timeout,
  // because Vitest's own cannot interrupt a synchronous spawn.
  test('passes', () => {
    const result = spawnSync('npm run --silent lint', { cwd: root, encoding: 'utf8', shell: true, timeout: 50000 });
    expect(result.stdout + result.stderr).toBe('');
    expect(result.status).toBe(0);
  }, 60000);

  // From 1.0.0, .github/workflows/publish.yml lints, builds and tests every release, and stages it
  // on npm by trusted publishing; a script that publishes from a checkout would skip all that
  test('no npm script publishes: releases go through the publish workflow, which lints first', () => {
    const { scripts } = JSON.parse(readFileSync(resolve(root, 'package.json'), 'utf8')) as { scripts: Record<string, string> };
    expect(Object.entries(scripts).filter(([, command]) => /\bnpm (stage )?publish\b/.test(command))).toEqual([]);
    const workflow = readFileSync(resolve(root, '.github/workflows/publish.yml'), 'utf8').replace(/\r\n/g, '\n');
    expect(workflow.indexOf('- run: npm run lint')).toBeGreaterThan(-1);
    expect(workflow.indexOf('- run: npm run lint')).toBeLessThan(workflow.indexOf('- run: npm stage publish'));
  });
});
