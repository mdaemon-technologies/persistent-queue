import zlib from 'node:zlib';
import fc from 'fast-check';
import { crc32, pickCrc32, portableCrc32 } from './crc32';

const bytes = (text: string) => new TextEncoder().encode(text);

describe.each([
  ['crc32', crc32],
  ['portableCrc32', portableCrc32],
])('%s', (_, crc) => {
  // The published check values of CRC-32 (IEEE 802.3), as zlib and gzip compute it
  test.each([
    ['', 0],
    ['a', 0xe8b7be43],
    ['123456789', 0xcbf43926],
    ['The quick brown fox jumps over the lazy dog', 0x414fa339],
  ])('of %j is %d', (text, expected) => {
    expect(crc(bytes(text))).toBe(expected);
  });

  test('is unsigned', () => {
    expect(crc(bytes('123456789'))).toBeGreaterThan(0x7fffffff);
  });

  // Lines are CRC'd as views into larger buffers
  test('covers only the view it is given', () => {
    const buffer = bytes('xx123456789yy');
    expect(crc(buffer.subarray(2, 11))).toBe(0xcbf43926);
  });
});

describe('portableCrc32', () => {
  // The test toolchain's Node has zlib.crc32: the fallback for Node 20.0 to 20.14 must agree with it
  test('agrees with zlib.crc32', () => {
    fc.assert(fc.property(fc.uint8Array({ maxLength: 512 }), data => {
      expect(portableCrc32(data)).toBe(zlib.crc32(data));
    }));
  });
});

describe('pickCrc32', () => {
  test('takes zlib.crc32 where Node has it (20.15 and later)', () => {
    expect(pickCrc32(zlib.crc32)).toBe(zlib.crc32);
    expect(crc32).toBe(zlib.crc32);
  });

  test('falls back to the portable one where Node has none', () => {
    expect(pickCrc32(undefined)).toBe(portableCrc32);
  });
});
