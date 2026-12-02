// SPDX-License-Identifier: Apache-2.0
//! Golden vectors of format 2 (`tests/manifest_fs/golden/format2.tsv`),
//! frozen from the Python reference's `format.py` (`golden/reference.json`).

use lmcache_manifest_fs_native::checks::key_hash;
use lmcache_manifest_fs_native::format::{self, Entry, Super};

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

fn pattern(n: usize, salt: usize) -> Vec<u8> {
    (0..n)
        .map(|i| ((i * 131 + salt * 7 + (i >> 9)) & 0xFF) as u8)
        .collect()
}

#[test]
fn golden_vectors() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/manifest_fs/golden/format2.tsv"
    );
    let text = std::fs::read_to_string(path).expect("golden vectors");
    let e = Entry {
        seg: (3, 0xABCDEF, 4),
        off: 8192,
        length: 5000,
        fmt_fp: 42,
        crc: 0xDEADBEEF,
        digest: core::array::from_fn(|i| i as u8),
    };
    let mut n = 0;
    for line in text.lines().filter(|l| !l.is_empty()) {
        let f: Vec<&str> = line.split('\t').collect();
        match f[0] {
            "key_hash" => assert_eq!(key_hash(&unhex(f[1])).to_vec(), unhex(f[2])),
            "payload" => {
                let (len, salt): (usize, usize) = (f[1].parse().unwrap(), f[2].parse().unwrap());
                let s: Vec<u64> = f[3].split('.').map(|x| x.parse().unwrap()).collect();
                let kh: [u8; 16] = unhex(f[5]).try_into().unwrap();
                let (crc, dig) = format::payload_checks_parts(
                    &[&pattern(len, salt)],
                    (s[0] as u32, s[1], s[2] as u32),
                    f[4].parse().unwrap(),
                    &kh,
                    len as u64,
                    f[6].parse().unwrap(),
                );
                assert_eq!(format!("{crc:08x}"), f[7]);
                assert_eq!(dig.to_vec(), unhex(f[8]));
            }
            "super" => {
                let name = String::from_utf8(unhex(f[4])).unwrap();
                let sb = Super::new(
                    f[1].parse().unwrap(),
                    f[2].parse().unwrap(),
                    f[3].parse().unwrap(),
                    name,
                );
                assert_eq!(sb.encode(), unhex(f[5]));
                assert_eq!(Super::decode(&sb.encode()).unwrap(), Some(sb));
            }
            "put" => {
                let kh: [u8; 16] = unhex(f[1]).try_into().unwrap();
                assert_eq!(format::encode_put(&kh, &e, &unhex(f[2])), unhex(f[3]));
            }
            "drop" => assert_eq!(format::encode_drop((3, 0xABCDEF, 4)), unhex(f[1])),
            "del" => assert_eq!(format::encode_del(&key_hash(b"a"), &e), unhex(f[1])),
            "blocks" => {
                let recs: Vec<Vec<u8>> = f[4].split('|').map(unhex).collect();
                let data = format::pack_blocks(
                    &recs,
                    f[1].parse().unwrap(),
                    f[2].parse().unwrap(),
                    f[3].parse().unwrap(),
                )
                .unwrap();
                assert_eq!(data, unhex(f[5]));
            }
            "name" => {
                let name = String::from_utf8(unhex(f[1])).unwrap();
                assert_eq!(format::is_seg_name(&name), f[2] == "1", "{name}");
                assert_eq!(format::is_log_name(&name), f[3] == "1", "{name}");
            }
            k => panic!("unknown golden kind {k}"),
        }
        n += 1;
    }
    assert!(n >= 25);
}
