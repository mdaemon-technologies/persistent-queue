// Checks the GitHub Actions workflows in .github/workflows. Plain text matching, since the
// checks are about which steps run in which order, and the repository has no YAML parser.
import { readFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const WORKFLOWS = ['node.js.yml', 'publish.yml'];

// Windows checkouts may have CRLF line endings
const read = (file: string) => readFileSync(resolve(root, '.github/workflows', file), 'utf8').replace(/\r\n/g, '\n');

/** Each job's text, by name: the lines from `  name:` under `jobs:` up to the next job */
function jobs(file: string): Record<string, string> {
  const [, body = ''] = read(file).split(/^jobs:\n/m);
  const result: Record<string, string> = {};
  body.split(/^(?= {2}[\w-]+:\s*$)/m).forEach(block => {
    const name = /^ {2}([\w-]+):/.exec(block)?.[1];
    if (name)
      result[name] = block;
  });
  return result;
}

/** The `run:` commands of a job, in order, without trailing comments */
const runs = (job: string) =>
  [...job.matchAll(/^\s*- run: ([^#\n]*?)\s*(#.*)?$/gm)].map(match => match[1]);

describe.each(WORKFLOWS)('%s', file => {
  // package-lock.json is written by npm 11, which leaves typescript-eslint's unmet optional peer
  // `@typescript/native` (it wants a 7.1 nightly) alone. npm 10, which ships with Node 20 and 22,
  // tries to nest the newest nightly instead, so its `npm ci` rejects the lockfile as out of sync.
  test('installs npm 11 before every npm ci', () => {
    const jobsWithInstall = Object.values(jobs(file)).filter(job => runs(job).some(run => run.startsWith('npm ci')));
    expect(jobsWithInstall.length).toBeGreaterThan(0);
    jobsWithInstall.forEach(job => {
      const steps = runs(job);
      const upgrade = steps.indexOf('npm install -g npm@11');
      expect(upgrade).toBeGreaterThanOrEqual(0);
      expect(upgrade).toBeLessThan(steps.findIndex(run => run.startsWith('npm ci')));
    });
  });

  // So a lint error fails before the build, in every job that installs the toolchain
  test('lints right after every full npm ci', () => {
    const fullInstalls = Object.values(jobs(file)).filter(job => runs(job).includes('npm ci'));
    expect(fullInstalls.length).toBeGreaterThan(0);
    fullInstalls.forEach(job => {
      const steps = runs(job);
      expect(steps[steps.indexOf('npm ci') + 1]).toBe('npm run lint');
    });
  });

  // The toolchain cannot run on Node 20, but the bundles import @mdaemon/process-queue at runtime,
  // so the smoke job installs the runtime dependencies alone, as a consumer's install would
  test('smoke-tests the built bundles on the oldest supported Node with only the runtime dependencies', () => {
    const pkg = JSON.parse(readFileSync(resolve(root, 'package.json'), 'utf8'));
    const oldest = /^>=(\d+)$/.exec(pkg.engines.node)?.[1];
    const { smoke } = jobs(file);

    expect(smoke).toMatch(new RegExp(`node-version: \\[${oldest}\\.x\\]`));
    expect(smoke).toContain('actions/download-artifact@');
    expect(runs(smoke)).toEqual(['npm install -g npm@11', 'npm ci --omit=dev --ignore-scripts', 'npm run test:smoke']);
  });
});

describe('node.js.yml', () => {
  // The queue's file handling (rename over an open file, no directory fsync, process locks)
  // differs on Windows, where the package is also developed
  test('runs the full suite on Windows', () => {
    const windows = Object.values(jobs('node.js.yml')).filter(job => /runs-on: windows-latest/.test(job));
    expect(windows).toHaveLength(1);
    expect(runs(windows[0])).toEqual([
      'npm install -g npm@11', 'npm ci', 'npm run lint', 'npm run build', 'npm test', 'npm run test:smoke',
    ]);
  });
});
