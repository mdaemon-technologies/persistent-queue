// Checks the built bundles and declarations in dist/, as consumers load them through package.json's
// "exports". Reads dist/, so run `npm run build` first.
import { readdirSync, readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const req = createRequire(import.meta.url);
const distDir = resolve(dirname(fileURLToPath(import.meta.url)), '..', 'dist');
const pkg = JSON.parse(readFileSync(resolve(distDir, '..', 'package.json'), 'utf8'));

const declarationFiles = () =>
  (readdirSync(distDir, { recursive: true }) as string[]).filter(file => file.endsWith('.d.ts'));

describe('Module Loading', () => {
  test('require() resolves the package to the CommonJS bundle', () => {
    expect(req.resolve(pkg.name)).toBe(resolve(distDir, 'persistentQueue.cjs'));
  });

  test('import resolves the package to the ES module bundle', () => {
    expect(fileURLToPath(import.meta.resolve(pkg.name))).toBe(resolve(distDir, 'persistentQueue.mjs'));
  });

  // Named exports in both bundles, so `const { X } = require(...)` and `import { X }` agree
  test('require() and import give the same exports', async () => {
    const required = req(resolve(distDir, 'persistentQueue.cjs'));
    const imported = await import(pathToFileURL(resolve(distDir, 'persistentQueue.mjs')).href);

    expect(Object.keys(required).sort()).toEqual(Object.keys(imported).sort());
    expect(Object.keys(required).sort()).toEqual(['FORMAT_VERSION', 'PersistentQueue', 'default']);
    expect(required.FORMAT_VERSION).toBe(1);
    expect(imported.FORMAT_VERSION).toBe(1);
  });

  // The class is the default export and a named one; under require() the default is .default
  test('each bundle exports the class as default and as PersistentQueue', async () => {
    const required = req(resolve(distDir, 'persistentQueue.cjs'));
    const imported = await import(pathToFileURL(resolve(distDir, 'persistentQueue.mjs')).href);
    for (const api of [required, imported]) {
      expect(typeof api.PersistentQueue).toBe('function');
      expect(api.default).toBe(api.PersistentQueue);
      expect(typeof api.PersistentQueue.open).toBe('function');
    }
  });

  // A runtime dependency: bundled, it would be a second copy for consumers who also use it directly
  test('the bundles import @mdaemon/process-queue rather than include it', () => {
    expect(readFileSync(resolve(distDir, 'persistentQueue.mjs'), 'utf8')).toMatch(/^import \w+ from "@mdaemon\/process-queue";$/m);
    expect(readFileSync(resolve(distDir, 'persistentQueue.cjs'), 'utf8')).toContain('require("@mdaemon/process-queue")');
  });

  // The TypeScript source is ES modules, which are always strict; scripts are only strict when they say so
  test('the CommonJS bundle runs in strict mode', () => {
    expect(readFileSync(resolve(distDir, 'persistentQueue.cjs'), 'utf8')).toMatch(/^["']use strict["']/);
  });

  test('the ES module bundle does not use require() or module.exports', () => {
    const content = readFileSync(resolve(distDir, 'persistentQueue.mjs'), 'utf8');
    expect(content).toContain('export');
    expect(content).not.toContain('module.exports');
    expect(content).not.toContain('require(');
  });

  // The package is "type": "module", so under node16/nodenext resolution TypeScript reads
  // the declarations as ESM, where relative imports need a file extension
  test('the declarations use file extensions on every relative import', () => {
    expect(declarationFiles()).toContain('persistentQueue.d.ts');
    const extensionless = declarationFiles().flatMap(file => {
      const source = readFileSync(resolve(distDir, file), 'utf8');
      return [...source.matchAll(/from\s+['"](\.{1,2}\/[^'"]+)['"]/g)]
        .map(match => match[1])
        .filter(path => !/\.(js|cjs|mjs)$/.test(path))
        .map(path => `${file}: ${path}`);
    });
    expect(extensionless).toEqual([]);
  });
});
