type Crc32 = (data: Uint8Array) => number;
/** The CRC-32 of some bytes, as an unsigned 32-bit integer, in JavaScript: for Node 20.0 to 20.14 */
export declare function portableCrc32(data: Uint8Array): number;
/** Node's native CRC-32 if it has one, which is about 8 times faster, or else the portable one */
export declare function pickCrc32(native: Crc32 | undefined): Crc32;
/** The CRC-32 of some bytes, as an unsigned 32-bit integer */
export declare const crc32: Crc32;
export {};
