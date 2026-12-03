// SPDX-License-Identifier: Apache-2.0
//! On-disk format 2 of a manifest_fs namespace, byte for byte as the Python
//! reference's `format.py` wrote it (its answers are frozen in
//! `tests/manifest_fs/golden`). Pure encoding and decoding.
//!
//! All structs are little-endian and unpadded: super 96 bytes, block header
//! 26, PUT 79 plus the key, DROP 17, DEL 41, identity seed 64. A record never
//! spans blocks; a batch starts a new block. Every block ends with the zlib
//! CRC-32 of its padded body.

use crate::checks::{crc32, key_hash, PayloadChecks};

pub const BLOCK: usize = 4096;
pub const FORMAT_VERSION: u32 = 2;
pub const SUPER_MAGIC: &[u8; 8] = b"DFSPSUP3";
pub const LOG_MAGIC: &[u8; 4] = b"DFSL";
pub const REC_PUT: u8 = 1;
pub const REC_DROP: u8 = 2;
pub const REC_DEL: u8 = 3;

const CRC_SIZE: usize = 4;
pub const BODY_END: usize = BLOCK - CRC_SIZE;
pub const SUPER_SIZE: usize = 96; // <8sIQIQ64s
pub const SEED_SIZE: usize = 64; // <8sIQIQ16sQQ
pub const SEED_TAG: &[u8; 8] = b"MFSOBJ2\0";
pub const DIGEST_BYTES: usize = 16;
pub const BLK_SIZE: usize = 26; // <4sIQQH
pub const PUT_SIZE: usize = 79; // <B16sIQIQQQI16sH
pub const DROP_SIZE: usize = 17; // <BIQI
pub const DEL_SIZE: usize = 41; // <B16sIQIQ
/// Longest storage key a PUT can carry: a record never spans blocks.
pub const MAX_KEY_BYTES: usize = BODY_END - BLK_SIZE - PUT_SIZE;
/// Largest end of an object in its segment: file offsets are signed 64-bit.
pub const MAX_OFF: u64 = (1 << 63) - 1;
/// Bytes of records one block holds.
pub const BLOCK_ROOM: usize = BODY_END - BLK_SIZE;

/// `(epoch, nonce, n)`: unique in its pool.
pub type SegId = (u32, u64, u32);
pub type KeyHash = [u8; 16];

/// Where one object lives and its two payload checks.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Hash)]
pub struct Entry {
    pub seg: SegId,
    pub off: u64,
    pub length: u64,
    pub fmt_fp: u64,
    pub crc: u32,
    pub digest: [u8; 16],
}

impl Entry {
    /// Bytes the object takes in its segment: its padded payload.
    #[inline]
    pub fn alloc(&self) -> u64 {
        round_up(self.length, BLOCK as u64)
    }
}

/// One decoded log record.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Record {
    /// `key` is empty unless decoded with keys.
    Put {
        khash: KeyHash,
        e: Entry,
        key: String,
    },
    Drop {
        seg: SegId,
    },
    Del {
        khash: KeyHash,
        seg: SegId,
        off: u64,
    },
}

/// One copy of a pool's superblock: its current manifest log.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Super {
    pub seq: u64,
    pub epoch: u32,
    pub nonce: u64,
    pub log_name: String,
    pub version: u32,
}

/// Why a valid (sealed) structure does not decode.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum FormatError {
    /// `PoolCorruptError` in Python: a pool of another format version.
    Corrupt(String),
    /// `ValueError` in Python (including `UnicodeDecodeError`).
    Value(String),
}

impl std::fmt::Display for FormatError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FormatError::Corrupt(s) | FormatError::Value(s) => f.write_str(s),
        }
    }
}

#[inline]
pub fn round_up(n: u64, unit: u64) -> u64 {
    n.div_ceil(unit) * unit
}

// ----------------------------------------------------------------------
// Little-endian cursor helpers
// ----------------------------------------------------------------------

struct W<'a>(&'a mut Vec<u8>);

impl W<'_> {
    fn u8(&mut self, v: u8) -> &mut Self {
        self.0.push(v);
        self
    }
    fn u16(&mut self, v: u16) -> &mut Self {
        self.0.extend_from_slice(&v.to_le_bytes());
        self
    }
    fn u32(&mut self, v: u32) -> &mut Self {
        self.0.extend_from_slice(&v.to_le_bytes());
        self
    }
    fn u64(&mut self, v: u64) -> &mut Self {
        self.0.extend_from_slice(&v.to_le_bytes());
        self
    }
    fn bytes(&mut self, v: &[u8]) -> &mut Self {
        self.0.extend_from_slice(v);
        self
    }
    fn seg(&mut self, s: SegId) -> &mut Self {
        self.u32(s.0).u64(s.1).u32(s.2)
    }
}

#[inline]
fn rd_u16(b: &[u8], p: usize) -> u16 {
    u16::from_le_bytes(b[p..p + 2].try_into().unwrap())
}
#[inline]
fn rd_u32(b: &[u8], p: usize) -> u32 {
    u32::from_le_bytes(b[p..p + 4].try_into().unwrap())
}
#[inline]
fn rd_u64(b: &[u8], p: usize) -> u64 {
    u64::from_le_bytes(b[p..p + 8].try_into().unwrap())
}
#[inline]
fn rd_16(b: &[u8], p: usize) -> [u8; 16] {
    b[p..p + 16].try_into().unwrap()
}
#[inline]
fn rd_seg(b: &[u8], p: usize) -> SegId {
    (rd_u32(b, p), rd_u64(b, p + 4), rd_u32(b, p + 12))
}

// ----------------------------------------------------------------------
// Blocks
// ----------------------------------------------------------------------

/// Pad `body` to one block and put its CRC in the block's last 4 bytes.
pub fn seal_into(body: &[u8], out: &mut Vec<u8>) {
    assert!(
        body.len() <= BODY_END,
        "block body too large: {}",
        body.len()
    );
    let start = out.len();
    out.extend_from_slice(body);
    out.resize(start + BODY_END, 0);
    let c = crc32(&out[start..start + BODY_END], 0);
    out.extend_from_slice(&c.to_le_bytes());
}

pub fn seal(body: &[u8]) -> Result<Vec<u8>, FormatError> {
    if body.len() > BODY_END {
        return Err(FormatError::Value(format!(
            "block body too large: {}",
            body.len()
        )));
    }
    let mut out = Vec::with_capacity(BLOCK);
    seal_into(body, &mut out);
    Ok(out)
}

/// The body of a sealed block, or None if its CRC does not match.
pub fn unseal(block: &[u8]) -> Option<&[u8]> {
    if block.len() < BLOCK {
        return None;
    }
    let want = rd_u32(block, BODY_END);
    let body = &block[..BODY_END];
    (crc32(body, 0) == want).then_some(body)
}

// ----------------------------------------------------------------------
// Names
// ----------------------------------------------------------------------

pub fn seg_name(seg: SegId) -> String {
    format!("seg.{}.{:016x}.{}", seg.0, seg.1, seg.2)
}

pub fn log_name(epoch: u32, nonce: u64, n: u64) -> String {
    format!("log.{epoch}.{nonce:016x}.{n}")
}

/// `SEG_NAME` / `LOG_NAME` fullmatch:
/// `<prefix>.(0|[1-9]\d*).([0-9a-f]{16}).(0|[1-9]\d*)`, only the names
/// `seg_name`/`log_name` write: one file has one id.
///
/// Returns the epoch and the trailing number as decimal strings' values,
/// saturating at u64::MAX (Python's ints are unbounded; an epoch that large
/// fails the next encode in both engines). Only ASCII digits match: Python's
/// `\d` also matches other Unicode decimal digits, which no engine writes
/// (recorded in native-port.md).
pub fn parse_name(name: &str, prefix: &str) -> Option<(u64, u64, u64)> {
    let rest = name.strip_prefix(prefix)?.strip_prefix('.')?;
    let mut it = rest.splitn(3, '.');
    let (a, b, c) = (it.next()?, it.next()?, it.next()?);
    let dec = |s: &str| -> Option<u64> {
        if s.is_empty()
            || !s.bytes().all(|x| x.is_ascii_digit())
            || (s.len() > 1 && s.starts_with('0'))
        {
            return None;
        }
        Some(s.bytes().fold(0u64, |acc, x| {
            acc.saturating_mul(10).saturating_add((x - b'0') as u64)
        }))
    };
    if b.len() != 16
        || !b
            .bytes()
            .all(|x| x.is_ascii_digit() || (b'a'..=b'f').contains(&x))
    {
        return None;
    }
    Some((dec(a)?, u64::from_str_radix(b, 16).ok()?, dec(c)?))
}

pub fn is_seg_name(name: &str) -> bool {
    parse_name(name, "seg").is_some()
}

pub fn is_log_name(name: &str) -> bool {
    parse_name(name, "log").is_some()
}

/// The segment a `seg.` file name names, if it fits the format's integers.
pub fn seg_of_name(name: &str) -> Option<SegId> {
    let (e, nonce, n) = parse_name(name, "seg")?;
    Some((u32::try_from(e).ok()?, nonce, u32::try_from(n).ok()?))
}

// ----------------------------------------------------------------------
// Identity seed and payload checks
// ----------------------------------------------------------------------

/// The 64-byte identity M of an object: tag, segment, offset, key hash,
/// length, layout fingerprint.
pub fn seed(seg: SegId, off: u64, khash: &KeyHash, length: u64, fp: u64) -> [u8; SEED_SIZE] {
    let mut v = Vec::with_capacity(SEED_SIZE);
    W(&mut v)
        .bytes(SEED_TAG)
        .seg(seg)
        .u64(off)
        .bytes(khash)
        .u64(length)
        .u64(fp);
    v.try_into().unwrap()
}

/// `(crc, digest)` of a payload given as consecutive parts.
pub fn payload_checks_parts(
    parts: &[&[u8]],
    seg: SegId,
    off: u64,
    khash: &KeyHash,
    length: u64,
    fp: u64,
) -> (u32, [u8; 16]) {
    let m = seed(seg, off, khash, length, fp);
    let mut c = PayloadChecks::new(&m);
    for p in parts {
        c.update(p);
    }
    c.finish()
}

// ----------------------------------------------------------------------
// Super
// ----------------------------------------------------------------------

impl Super {
    pub fn new(seq: u64, epoch: u32, nonce: u64, log_name: String) -> Self {
        Super {
            seq,
            epoch,
            nonce,
            log_name,
            version: FORMAT_VERSION,
        }
    }

    /// The sealed 4 KiB block of this copy.
    pub fn encode(&self) -> Vec<u8> {
        let mut body = Vec::with_capacity(SUPER_SIZE);
        let mut name = [0u8; 64];
        let nb = self.log_name.as_bytes();
        let n = nb.len().min(64); // struct "64s" truncates
        name[..n].copy_from_slice(&nb[..n]);
        W(&mut body)
            .bytes(SUPER_MAGIC)
            .u32(self.version)
            .u64(self.seq)
            .u32(self.epoch)
            .u64(self.nonce)
            .bytes(&name);
        let mut out = Vec::with_capacity(BLOCK);
        seal_into(&body, &mut out);
        out
    }

    /// Decode one copy; None when it is torn, unwritten or foreign.
    pub fn decode(block: &[u8]) -> Result<Option<Super>, FormatError> {
        let Some(body) = unseal(block) else {
            return Ok(None);
        };
        if &body[..8] != SUPER_MAGIC {
            return Ok(None);
        }
        let version = rd_u32(body, 8);
        if version != FORMAT_VERSION {
            return Err(FormatError::Corrupt(format!(
                "pool of manifest_fs format {version}, this is format {FORMAT_VERSION}: \
                 remove it or use another root"
            )));
        }
        let raw = &body[32..96];
        let end = raw.iter().rposition(|&b| b != 0).map_or(0, |p| p + 1);
        let name = std::str::from_utf8(&raw[..end])
            .map_err(|e| FormatError::Value(format!("super log name is not UTF-8: {e}")))?;
        let sb = Super {
            seq: rd_u64(body, 12),
            epoch: rd_u32(body, 20),
            nonce: rd_u64(body, 24),
            log_name: name.to_owned(),
            version,
        };
        if !sb.log_name.is_empty()
            && parse_name(&sb.log_name, "log")
                .is_none_or(|(e, n, _)| (e, n) != (sb.epoch as u64, sb.nonce))
        {
            // A log of another epoch, or a path, is never this pool's.
            return Err(FormatError::Corrupt(format!(
                "invalid log name in super: {:?}",
                sb.log_name
            )));
        }
        Ok(Some(sb))
    }
}

/// Valid copies of a super read (`n` bytes of two blocks), newest first by
/// `(epoch, seq)`; a stable sort, as Python's `sorted(reverse=True)`.
pub fn decode_supers(buf: &[u8]) -> Result<Vec<Super>, FormatError> {
    let mut valid = Vec::new();
    for i in 0..buf.len() / BLOCK {
        if let Some(s) = Super::decode(&buf[i * BLOCK..(i + 1) * BLOCK])? {
            valid.push(s);
        }
    }
    // Newest first; stable, as Python's sorted(..., reverse=True).
    valid.sort_by_key(|s| std::cmp::Reverse((s.epoch, s.seq)));
    Ok(valid)
}

// ----------------------------------------------------------------------
// Records
// ----------------------------------------------------------------------

pub fn encode_put_into(out: &mut Vec<u8>, khash: &KeyHash, e: &Entry, key: &[u8]) {
    W(out)
        .u8(REC_PUT)
        .bytes(khash)
        .seg(e.seg)
        .u64(e.off)
        .u64(e.length)
        .u64(e.fmt_fp)
        .u32(e.crc)
        .bytes(&e.digest)
        .u16(key.len() as u16)
        .bytes(key);
}

pub fn encode_put(khash: &KeyHash, e: &Entry, key: &[u8]) -> Vec<u8> {
    let mut v = Vec::with_capacity(PUT_SIZE + key.len());
    encode_put_into(&mut v, khash, e, key);
    v
}

pub fn encode_drop(seg: SegId) -> Vec<u8> {
    let mut v = Vec::with_capacity(DROP_SIZE);
    W(&mut v).u8(REC_DROP).seg(seg);
    v
}

pub fn encode_del(khash: &KeyHash, e: &Entry) -> Vec<u8> {
    let mut v = Vec::with_capacity(DEL_SIZE);
    W(&mut v).u8(REC_DEL).bytes(khash).seg(e.seg).u64(e.off);
    v
}

/// Pack encoded records into sealed log blocks starting at `first_block`.
/// A record never spans blocks; a batch always starts a fresh block.
pub fn pack_blocks<R: AsRef<[u8]>>(
    records: &[R],
    epoch: u32,
    nonce: u64,
    first_block: u64,
) -> Result<Vec<u8>, FormatError> {
    let mut out: Vec<u8> = Vec::new();
    let mut body: Vec<u8> = Vec::with_capacity(BODY_END);
    let mut nrec: u16 = 0;
    let mut used = 0usize;
    let mut nblocks = 0u64;
    let flush = |out: &mut Vec<u8>, body: &mut Vec<u8>, nrec: &mut u16, nblocks: &mut u64| {
        let mut head = Vec::with_capacity(BLK_SIZE);
        W(&mut head)
            .bytes(LOG_MAGIC)
            .u32(epoch)
            .u64(nonce)
            .u64(first_block + *nblocks)
            .u16(*nrec);
        head.extend_from_slice(body);
        seal_into(&head, out);
        body.clear();
        *nrec = 0;
        *nblocks += 1;
    };
    for rec in records {
        let r = rec.as_ref();
        if r.len() > BLOCK_ROOM {
            return Err(FormatError::Value(format!(
                "record too large for one block: {}",
                r.len()
            )));
        }
        if used + r.len() > BLOCK_ROOM {
            flush(&mut out, &mut body, &mut nrec, &mut nblocks);
            used = 0;
        }
        body.extend_from_slice(r);
        nrec += 1;
        used += r.len();
    }
    if nrec > 0 {
        flush(&mut out, &mut body, &mut nrec, &mut nblocks);
    }
    Ok(out)
}

/// Decode one block of the log `(epoch, nonce)` names; None at the end of
/// the log (torn, unwritten, or a block of another start or position).
///
/// Errors (`ValueError` in Python): the block is valid but malformed or has
/// a record of an unknown type.
pub fn parse_block(
    block: &[u8],
    epoch: u32,
    nonce: u64,
    block_no: u64,
    keys: bool,
) -> Result<Option<Vec<Record>>, FormatError> {
    let mut out = Vec::new();
    match parse_block_with(block, epoch, nonce, block_no, keys, |r| out.push(r))? {
        true => Ok(Some(out)),
        false => Ok(None),
    }
}

/// `parse_block` that hands each record to `f`; returns false at the end of
/// the log. On an error, `f` may have seen some records of the block.
pub fn parse_block_with<F: FnMut(Record)>(
    block: &[u8],
    epoch: u32,
    nonce: u64,
    block_no: u64,
    keys: bool,
    mut f: F,
) -> Result<bool, FormatError> {
    let Some(body) = unseal(block) else {
        return Ok(false);
    };
    if &body[..4] != LOG_MAGIC
        || rd_u32(body, 4) != epoch
        || rd_u64(body, 8) != nonce
        || rd_u64(body, 16) != block_no
    {
        return Ok(false);
    }
    let nrec = rd_u16(body, 24);
    let malformed =
        |what: &str| FormatError::Value(format!("malformed log block {block_no}: {what}"));
    let mut pos = BLK_SIZE;
    for _ in 0..nrec {
        if pos >= body.len() {
            return Err(malformed("index out of range"));
        }
        match body[pos] {
            REC_PUT => {
                if pos + PUT_SIZE > body.len() {
                    return Err(malformed("PUT runs past the block end"));
                }
                let khash = rd_16(body, pos + 1);
                let seg = rd_seg(body, pos + 17);
                let off = rd_u64(body, pos + 33);
                let length = rd_u64(body, pos + 41);
                let fmt_fp = rd_u64(body, pos + 49);
                let crc = rd_u32(body, pos + 57);
                let digest = rd_16(body, pos + 61);
                let klen = rd_u16(body, pos + 77) as usize;
                pos += PUT_SIZE;
                if pos + klen > body.len() {
                    return Err(FormatError::Value("key runs past the block end".into()));
                }
                let key = if keys {
                    std::str::from_utf8(&body[pos..pos + klen])
                        .map_err(|e| FormatError::Value(format!("storage key is not UTF-8: {e}")))?
                        .to_owned()
                } else {
                    String::new()
                };
                // Owners write neither: an extent the format cannot read, or
                // a key that does not hash to its key hash.
                let end = off as u128 + (length as u128).div_ceil(BLOCK as u128) * BLOCK as u128;
                if length == 0 || !off.is_multiple_of(BLOCK as u64) || end > MAX_OFF as u128 {
                    return Err(FormatError::Value("invalid entry geometry".into()));
                }
                if keys && key_hash(key.as_bytes()) != khash {
                    return Err(FormatError::Value("storage key hash mismatch".into()));
                }
                pos += klen;
                let e = Entry {
                    seg,
                    off,
                    length,
                    fmt_fp,
                    crc,
                    digest,
                };
                f(Record::Put { khash, e, key });
            }
            REC_DROP => {
                if pos + DROP_SIZE > body.len() {
                    return Err(malformed("DROP runs past the block end"));
                }
                f(Record::Drop {
                    seg: rd_seg(body, pos + 1),
                });
                pos += DROP_SIZE;
            }
            REC_DEL => {
                if pos + DEL_SIZE > body.len() {
                    return Err(malformed("DEL runs past the block end"));
                }
                f(Record::Del {
                    khash: rd_16(body, pos + 1),
                    seg: rd_seg(body, pos + 17),
                    off: rd_u64(body, pos + 33),
                });
                pos += DEL_SIZE;
            }
            kind => return Err(FormatError::Value(format!("unknown record type {kind}"))),
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes() {
        assert_eq!(MAX_KEY_BYTES, 3987);
        let e = Entry {
            seg: (1, 2, 3),
            off: 4,
            length: 5,
            fmt_fp: 6,
            crc: 7,
            digest: [8; 16],
        };
        assert_eq!(encode_put(&[0; 16], &e, b"").len(), PUT_SIZE);
        assert_eq!(encode_drop((1, 2, 3)).len(), DROP_SIZE);
        assert_eq!(encode_del(&[0; 16], &e).len(), DEL_SIZE);
        assert_eq!(seed((1, 2, 3), 4, &[0; 16], 5, 6).len(), SEED_SIZE);
        let s = Super::new(1, 2, 3, "log.2.0000000000000003.0".into());
        assert_eq!(Super::decode(&s.encode()).unwrap(), Some(s));
    }

    #[test]
    fn roundtrip_blocks() {
        let e = Entry {
            seg: (1, 0xdead, 3),
            off: 4096,
            length: 5000,
            fmt_fp: 9,
            crc: 77,
            digest: [3; 16],
        };
        let recs: Vec<Vec<u8>> = (0..200)
            .map(|i| match i % 3 {
                0 => {
                    let key = format!("key{i}");
                    encode_put(&key_hash(key.as_bytes()), &e, key.as_bytes())
                }
                1 => encode_drop((i, 1, 2)),
                _ => encode_del(&[i as u8; 16], &e),
            })
            .collect();
        let data = pack_blocks(&recs, 1, 0xdead, 7).unwrap();
        let mut got = Vec::new();
        for (i, b) in data.chunks(BLOCK).enumerate() {
            got.extend(
                parse_block(b, 1, 0xdead, 7 + i as u64, true)
                    .unwrap()
                    .unwrap(),
            );
        }
        assert_eq!(got.len(), 200);
        assert!(parse_block(&data[..BLOCK], 1, 0xdead, 8, true)
            .unwrap()
            .is_none());
    }

    #[test]
    fn names() {
        assert_eq!(seg_name((3, 0xab, 7)), "seg.3.00000000000000ab.7");
        assert_eq!(seg_of_name("seg.3.00000000000000ab.7"), Some((3, 0xab, 7)));
        assert!(!is_seg_name("seg.3.00000000000000AB.7"));
        assert!(!is_seg_name("seg.3.00000000000000ab.7.x"));
        assert!(is_log_name("log.1.0123456789abcdef.0"));
    }

    /// `test_format.py::test_super_newest_valid_copy_wins` on the native
    /// decoder: each copy sits in block `seq % 2`, as `write_super` puts it.
    #[test]
    fn super_newest_valid_copy_wins() {
        fn sb(seq: u64, epoch: u32, log_name: &str) -> Super {
            Super {
                seq,
                epoch,
                nonce: 7,
                log_name: log_name.into(),
                version: FORMAT_VERSION,
            }
        }
        fn put(buf: &mut [u8], s: &Super) {
            let at = (s.seq % 2) as usize * BLOCK;
            buf[at..at + BLOCK].copy_from_slice(&s.encode());
        }
        fn newest(buf: &[u8]) -> Option<Super> {
            decode_supers(buf).unwrap().into_iter().next()
        }
        let mut buf = vec![0u8; 2 * BLOCK];
        assert_eq!(newest(&buf), None);
        let older = sb(10, 1, "log.1.0000000000000007.0");
        put(&mut buf, &older);
        let newer = sb(11, 1, "log.1.0000000000000007.2");
        put(&mut buf, &newer);
        assert_eq!(newest(&buf), Some(newer.clone()));
        // Tear the newer copy: the older one, still complete, is used.
        let at = (newer.seq % 2) as usize * BLOCK + 100;
        buf[at..at + 64].fill(0xff);
        assert_eq!(newest(&buf), Some(older.clone()));
        let at = (older.seq % 2) as usize * BLOCK + 100;
        buf[at..at + 64].fill(0xff);
        assert_eq!(newest(&buf), None);
        // A higher epoch wins over a higher seq.
        let later = sb(2, 4, "log.4.0000000000000007.0");
        put(&mut buf, &later);
        put(&mut buf, &sb(9, 3, "log.3.0000000000000007.0"));
        assert_eq!(newest(&buf), Some(later));
    }

    /// `test_format.py::test_names_and_entries_no_writer_produces_fail_closed`:
    /// only canonical file names; a super naming another epoch's log; a PUT
    /// whose geometry cannot be read or whose key does not hash to its key
    /// hash.
    #[test]
    fn names_and_entries_no_writer_produces_fail_closed() {
        for bad in ["seg.03.000000000000abcd.9", "seg.3.000000000000abcd.09"] {
            assert!(!is_seg_name(bad), "{bad}");
        }
        assert!(!is_log_name("log.03.000000000000004d.1"));
        assert!(is_seg_name("seg.0.000000000000abcd.0"));
        let sb = |name: &str| Super::new(5, 3, 0x4d, name.into());
        for name in [
            "log.4.000000000000004d.1",
            "../x",
            "log.03.000000000000004d.1",
        ] {
            assert!(
                matches!(
                    Super::decode(&sb(name).encode()),
                    Err(FormatError::Corrupt(_))
                ),
                "{name}"
            );
        }
        assert_eq!(Super::decode(&sb("").encode()).unwrap(), Some(sb("")));
        let e = Entry {
            seg: (3, 0x4d, 1),
            off: 8192,
            length: 5000,
            fmt_fp: 9,
            crc: 1,
            digest: [2; 16],
        };
        let key = b"m@0@0@00";
        let parse = |e: &Entry, khash: &KeyHash, keys: bool| {
            let data = pack_blocks(&[encode_put(khash, e, key)], 3, 0x4d, 0).unwrap();
            parse_block(&data, 3, 0x4d, 0, keys)
        };
        let kh = key_hash(key);
        for bad in [
            Entry { length: 0, ..e },
            Entry {
                off: e.off + 1,
                ..e
            },
            Entry {
                off: (1 << 63) - BLOCK as u64,
                ..e
            },
        ] {
            let err = parse(&bad, &kh, true).unwrap_err();
            assert!(err.to_string().contains("geometry"), "{err}");
        }
        let other = key_hash(b"m@0@0@01");
        let err = parse(&e, &other, true).unwrap_err();
        assert!(err.to_string().contains("hash mismatch"), "{err}");
        let recs = parse(&e, &other, false).unwrap().unwrap();
        assert_eq!(
            recs,
            vec![Record::Put {
                khash: other,
                e,
                key: String::new()
            }]
        );
        assert!(parse(&e, &kh, true).unwrap().is_some());
    }
}
