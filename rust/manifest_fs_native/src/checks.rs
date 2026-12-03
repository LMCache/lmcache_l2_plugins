// SPDX-License-Identifier: Apache-2.0
//! Checksums of format 2: zlib CRC-32 (IEEE, not CRC-32C), XXH3-128 with
//! seed 0 stored big-endian (python-xxhash `digest()`), BLAKE2b with
//! `digest_size` 16 (a parameter of the hash, not a truncated BLAKE2b-512).
//!
//! The payload checks are computed in one pass: the payload is walked in
//! chunks that fit the L1 cache, and each chunk is fed to the CRC and then to
//! XXH3 while it is still cached. `format.payload_checks_parts` reads the
//! payload twice (CRC, then XXH3), from DRAM both times for objects larger
//! than the caches.

use twox_hash::XxHash3_128;

/// Chunk of the fused pass. 4 KiB measured best on Xeon 6747P (13.4 GiB/s
/// per core from DRAM, the speed of the CRC alone; 9.9 at 16 KiB, 6.6 for two
/// passes): `results/phase3/slice1/fused_chunk.txt`.
pub const FUSED_CHUNK: usize = 4 << 10;

/// zlib `crc32(data, seed)`: CRC-32 continued from the finished value `seed`.
#[inline]
pub fn crc32(data: &[u8], seed: u32) -> u32 {
    let mut h = crc32fast::Hasher::new_with_initial(seed);
    h.update(data);
    h.finalize()
}

/// `hashlib.blake2b(data, digest_size=16).digest()`.
pub fn key_hash(data: &[u8]) -> [u8; 16] {
    let h = blake2b_simd::Params::new().hash_length(16).hash(data);
    let mut out = [0u8; 16];
    out.copy_from_slice(h.as_bytes());
    out
}

/// Running payload checks: CRC-32 seeded with M, XXH3-128 over M || payload.
pub struct PayloadChecks {
    crc: crc32fast::Hasher,
    xxh: XxHash3_128,
}

impl PayloadChecks {
    /// Start the checks of an object whose 64-byte identity seed is `m`.
    pub fn new(m: &[u8]) -> Self {
        let mut crc = crc32fast::Hasher::new();
        crc.update(m);
        let mut xxh = XxHash3_128::new();
        xxh.write(m);
        PayloadChecks { crc, xxh }
    }

    /// Feed the next consecutive part of the payload, chunk by chunk.
    pub fn update(&mut self, part: &[u8]) {
        for chunk in part.chunks(FUSED_CHUNK) {
            self.crc.update(chunk);
            self.xxh.write(chunk);
        }
    }

    /// `(crc, digest)` as `format.payload_checks_parts` returns them.
    pub fn finish(self) -> (u32, [u8; 16]) {
        (self.crc.finalize(), self.xxh.finish_128().to_be_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc_matches_zlib() {
        assert_eq!(crc32(b"123456789", 0), 0xcbf4_3926);
        let a = crc32(b"12345", 0);
        assert_eq!(crc32(b"6789", a), 0xcbf4_3926);
        assert_eq!(crc32(b"", 0), 0);
    }

    #[test]
    fn blake2b_16_is_a_parameter() {
        // hashlib.blake2b(b"", digest_size=16).hexdigest()
        let h = key_hash(b"");
        let hex: String = h.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(hex, "cae66941d9efbd404e4d88758ea67670");
    }

    #[test]
    fn fused_equals_parts() {
        let data: Vec<u8> = (0..100_000u32).map(|i| (i * 7 % 251) as u8).collect();
        let mut a = PayloadChecks::new(&[1u8; 64]);
        a.update(&data);
        let mut b = PayloadChecks::new(&[1u8; 64]);
        b.update(&data[..12345]);
        b.update(&data[12345..]);
        assert_eq!(a.finish(), b.finish());
    }
}
