'use strict';
// The CommonJS entry, resolved through package.json's "exports" -> "require".
const test = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const { exercise } = require('./exercise.cjs');

test('require() loads dist/persistentQueue.cjs', async () => {
  assert.equal(
    require.resolve('@mdaemon/persistent-queue'),
    path.resolve(__dirname, '..', 'dist', 'persistentQueue.cjs')
  );
  await exercise(require('@mdaemon/persistent-queue'), 'require');
});
