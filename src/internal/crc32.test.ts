import zlib from 'node:zlib';
import fc from 'fast-check';
import { crc32 } from './crc32';

const bytes = (text: string) => new TextEncoder().encode(text);

describe('crc32', () => {
  // The published check values of CRC-32 (IEEE 802.3), as zlib and gzip compute it
  test.each([
    ['', 0],
    ['a', 0xe8b7be43],
    ['123456789', 0xcbf43926],
    ['The quick brown fox jumps over the lazy dog', 0x414fa339],
  ])('of %j is %d', (text, expected) => {
    expect(crc32(bytes(text))).toBe(expected);
  });

  test('is unsigned', () => {
    expect(crc32(bytes('123456789'))).toBeGreaterThan(0x7fffffff);
  });

  // zlib.crc32 needs Node 20.15, so the source can't use it, but the test toolchain's Node has it
  test('agrees with zlib.crc32', () => {
    fc.assert(fc.property(fc.uint8Array({ maxLength: 512 }), data => {
      expect(crc32(data)).toBe(zlib.crc32(data));
    }));
  });
});
