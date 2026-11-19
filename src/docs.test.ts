// Checks the repository's Markdown documentation.
import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');

describe('docs', () => {
  test('README links only to files that exist, with their exact names', () => {
    const readme = readFileSync(resolve(root, 'README.md'), 'utf8');
    const targets = [...readme.matchAll(/\]\((?!https?:|#)([^)#\s]+)/g)].map(match => match[1]);

    expect(targets).toEqual(expect.arrayContaining(['CHANGELOG.md', 'LICENSE']));
    targets.forEach(target => {
      expect(existsSync(resolve(root, target))).toBe(true);
      // Exact name: GitHub links are case-sensitive even where the file system is not
      expect(readdirSync(dirname(resolve(root, target)))).toContain(target.split('/').pop());
    });
  });

  // test-types/readme.mts is type-checked against the built declarations (src/typescript.test.ts),
  // so an example that drifts from the API fails there. Each README block must appear in it.
  test("README's TypeScript examples are in the type-checked fixture", () => {
    const readme = readFileSync(resolve(root, 'README.md'), 'utf8').replace(/\r\n/g, '\n');
    const fixture = readFileSync(resolve(root, 'test-types/readme.mts'), 'utf8').replace(/\r\n/g, '\n');
    // Lines without leading spaces, and without the imports the fixture has once at its top
    const lines = (code: string) => code.split('\n').map(line => line.trim()).filter(line => line !== '' && !line.startsWith('import '));
    const fixtureText = `\n${lines(fixture).join('\n')}\n`;
    const blocks = [...readme.matchAll(/```ts\n([\s\S]*?)```/g)].map(match => match[1]);

    expect(blocks.length).toBeGreaterThanOrEqual(5);
    blocks.forEach(block => {
      expect(fixtureText).toContain(`\n${lines(block).join('\n')}\n`);
    });
  });

  test('CHANGELOG has an entry for the version in package.json', () => {
    const { version } = JSON.parse(readFileSync(resolve(root, 'package.json'), 'utf8'));
    const changelog = readFileSync(resolve(root, 'CHANGELOG.md'), 'utf8');

    expect(changelog).toMatch(new RegExp(`^## \\[${version.replace(/\./g, '\\.')}\\] - \\d{4}-\\d{2}-\\d{2}$`, 'm'));
    expect(changelog).toMatch(new RegExp(`^\\[${version.replace(/\./g, '\\.')}\\]: https://`, 'm'));
  });
});
