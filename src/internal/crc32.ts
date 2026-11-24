// CRC-32 (IEEE 802.3, the one zlib and gzip use): zlib's native one where Node has it (20.15 and
// later), and a table-driven one in JavaScript on the earlier 20.x releases the package supports.
import zlib from 'node:zlib';

type Crc32 = (data: Uint8Array) => number;

const TABLE = new Uint32Array(256);
for (let n = 0; n < 256; n++) {
  let c = n;
  for (let k = 0; k < 8; k++)
    c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
  TABLE[n] = c;
}

/** The CRC-32 of some bytes, as an unsigned 32-bit integer, in JavaScript: for Node 20.0 to 20.14 */
export function portableCrc32(data: Uint8Array): number {
  let crc = 0xffffffff;
  for (let i = 0; i < data.length; i++)
    crc = TABLE[(crc ^ data[i]) & 0xff] ^ (crc >>> 8);
  return (crc ^ 0xffffffff) >>> 0;
}

/** Node's native CRC-32 if it has one, which is about 8 times faster, or else the portable one */
export function pickCrc32(native: Crc32 | undefined): Crc32 {
  return native ?? portableCrc32;
}

/** The CRC-32 of some bytes, as an unsigned 32-bit integer */
export const crc32: Crc32 = pickCrc32((zlib as Partial<typeof zlib>).crc32);
