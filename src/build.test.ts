// Checks the build and test configuration itself, as Vite and Vitest read it from vite.config.ts.
import { readFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { resolveConfig } from 'vite';
import config from '../vite.config';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const pkg = JSON.parse(readFileSync(resolve(root, 'package.json'), 'utf8'));

// rolldown's `external` as an array of strings and patterns
const isExternal = (external: unknown, id: string) =>
  (external as (string | RegExp)[]).some(entry => typeof entry === 'string' ? entry === id : entry.test(id));

describe('build', () => {
  let build: Awaited<ReturnType<typeof resolveConfig>>['build'];

  beforeAll(async () => {
    ({ build } = await resolveConfig({ root, configFile: resolve(root, 'vite.config.ts') }, 'build'));
  }, 30000);

  // Bundled, the dependency would be a second copy for consumers who also use it directly
  test('leaves the runtime dependencies and Node built-ins to be imported at runtime', () => {
    const { external } = build.rolldownOptions;
    expect(Object.keys(pkg.dependencies)).toContain('@mdaemon/process-queue');
    Object.keys(pkg.dependencies).forEach(dependency => expect(isExternal(external, dependency)).toBe(true));
    expect(isExternal(external, 'node:fs')).toBe(true);
    expect(isExternal(external, './internal/journal')).toBe(false);
  });

  test('targets the oldest supported Node', () => {
    expect(pkg.engines.node).toBe('>=20');
    expect(build.target).toBe('node20');
  });

  test('does not minify, so stack traces stay readable', () => {
    expect(build.minify).toBe(false);
  });
});

describe('coverage', () => {
  test('npm test measures it', () => {
    expect(pkg.scripts.test).toMatch(/vitest run --coverage$/);
  });

  test('covers the source, not the tests', () => {
    const coverage = config.test?.coverage;
    expect(coverage?.provider).toBe('v8');
    expect(coverage?.include).toEqual(['src/**/*.ts']);
    expect(coverage?.exclude).toEqual(expect.arrayContaining(['src/**/*.test.ts']));
  });

  test('fails below the thresholds', () => {
    expect(config.test?.coverage?.thresholds).toEqual({ lines: 95, functions: 95, statements: 95, branches: 90 });
  });
});
