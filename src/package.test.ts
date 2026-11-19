// Checks package.json and what `npm pack` would publish.
import { spawnSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const pkg = JSON.parse(readFileSync(resolve(root, 'package.json'), 'utf8'));

describe('package.json', () => {
  // Nothing is released before 1.0.0. npm refuses to publish a private package, which
  // stops both `npm run pub` and the publish workflow.
  test('is private while the version is below 1.0.0', () => {
    const major = Number(pkg.version.split('.')[0]);
    expect(major === 0 ? pkg.private : true).toBe(true);
  });

  test('depends on @mdaemon/process-queue 3.1 or later, and nothing else, at runtime', () => {
    expect(pkg.dependencies).toEqual({ '@mdaemon/process-queue': expect.stringMatching(/^\^3\.(1\d*|[2-9]\d*)\./) });
    expect(pkg.peerDependencies).toBeUndefined();
  });
});

describe('.gitignore', () => {
  // Release notes are pasted into GitHub Releases, never committed; the rest is generated
  // `git check-ignore --quiet` takes one path: it exits 0 when the path is ignored, 1 when it is not
  const ignored = (path: string) =>
    spawnSync('git', ['check-ignore', '--quiet', '--no-index', path], { cwd: root, timeout: 20000 }).status;

  test.each(['release/notes.0.0.1.md', 'coverage/index.html', 'node_modules/vite/package.json'])('ignores %s', path => {
    expect(ignored(path)).toBe(0);
  });

  // dist/ is committed, so it stays in sync with src/
  test.each(['src/persistentQueue.ts', 'dist/persistentQueue.cjs', 'package-lock.json'])('does not ignore %s', path => {
    expect(ignored(path)).toBe(1);
  });
});

describe('npm pack', () => {
  test('includes the bundles, declarations and docs, and nothing else', () => {
    // A spawn timeout, because Vitest's own cannot interrupt a synchronous spawn
    const result = spawnSync('npm pack --dry-run --json --ignore-scripts', { cwd: root, encoding: 'utf8', shell: true, timeout: 50000 });
    expect(result.status).toBe(0);
    const files: string[] = JSON.parse(result.stdout)[0].files.map((file: { path: string }) => file.path);

    expect(files.filter(file => !file.startsWith('dist/')).sort()).toEqual(['CHANGELOG.md', 'LICENSE', 'README.md', 'package.json']);
    expect(files).toEqual(expect.arrayContaining(['dist/persistentQueue.cjs', 'dist/persistentQueue.mjs', 'dist/persistentQueue.d.ts']));
    expect(files.filter(file => /\.test\.|\.map$/.test(file))).toEqual([]);
    // The in-memory file system is test infrastructure
    expect(files.filter(file => file.startsWith('dist/testing/'))).toEqual([]);
  }, 60000);
});
