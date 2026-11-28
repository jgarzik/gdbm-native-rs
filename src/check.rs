//
// check.rs -- file space consistency checks (test only)
//
// Copyright (c) 2026 Jeff Garzik
//
// This file is part of the gdbm-native software project covered under
// the MIT License.  For the full license text, please see the LICENSE
// file in the root directory of this project.
// SPDX-License-Identifier: MIT

use std::collections::HashMap;
use std::io::{Seek, SeekFrom};

use crate::avail::AvailBlock;
use crate::bucket::Bucket;
use crate::{Gdbm, Layout, OpenOptions, Result};

impl Gdbm {
    // Sync, then verify from on-disk state that every in-use extent (header, directory, buckets,
    // records, avail stack blocks) and every free extent lies below next_block, and that no two
    // extents overlap.
    pub(crate) fn check_space(&mut self) -> Result<()> {
        self.sync()?;

        // like C GDBM, the file is extended to next_block on sync
        assert_eq!(
            self.f.metadata()?.len(),
            self.header.next_block,
            "file size"
        );

        if let Err(e) = self.verify() {
            panic!("{e}");
        }

        Ok(())
    }
}

// deterministic pseudo-random sequence for repeatable tests
struct Lcg(u64);

impl Lcg {
    fn next(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
}

fn value(n: u64, len: u64) -> Vec<u8> {
    format!("{n}:").bytes().cycle().take(len as usize).collect()
}

fn create(path: &std::path::Path) -> Gdbm {
    OpenOptions::new()
        .write(true)
        .create(true)
        .block_size(crate::BlockSize::Exactly(512))
        .open(path)
        .unwrap()
}

fn assert_contents(db: &mut Gdbm, model: &HashMap<String, Vec<u8>>) {
    assert_eq!(db.len().unwrap(), model.len());
    for (k, v) in model {
        assert_eq!(
            db.get::<_, Vec<u8>>(k).unwrap().as_ref(),
            Some(v),
            "key {k}"
        );
    }
}

// Random inserts/removes (remove_pct% of operations) of mixed sizes. With a small block size,
// remove-heavy phases overflow the header avail table onto the avail stack and insert-heavy
// phases pop it back. Space must never be double-used.
fn churn(
    db: &mut Gdbm,
    rng: &mut Lcg,
    model: &mut HashMap<String, Vec<u8>>,
    ops: usize,
    remove_pct: u64,
) {
    for op in 0..ops {
        let n = rng.next(1000);
        let key = n.to_string();
        if rng.next(100) < remove_pct {
            assert_eq!(db.remove(&key).unwrap(), model.remove(&key), "remove {key}");
        } else {
            let len = match rng.next(4) {
                0 => 1 + rng.next(30),
                1 => 1 + rng.next(400),
                2 => 400 + rng.next(800),
                _ => 1000 + rng.next(3000),
            };
            let v = value(n, len);
            db.insert(&key, &v).unwrap();
            model.insert(key, v);
        }

        if op % 100 == 0 {
            db.check_space().unwrap();
        }
    }
    db.check_space().unwrap();
}

#[test]
fn churn_space_consistent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    let mut rng = Lcg(1);
    let mut model = HashMap::new();
    let mut db = create(&path);

    let mut stack_used = false;
    for phase in 0..30 {
        churn(&mut db, &mut rng, &mut model, 500, [10, 80][phase % 2]);
        stack_used |= db.header.avail.next_block != 0;
        assert_contents(&mut db, &model);
    }
    assert!(stack_used, "test never exercised the avail stack");

    drop(db);
    let mut db = OpenOptions::new().write(true).open(&path).unwrap();
    assert_contents(&mut db, &model);
    churn(&mut db, &mut rng, &mut model, 2000, 30);
    assert_contents(&mut db, &model);
}

// A database whose free space extends past the physical end of file must reopen.
#[test]
fn reopen_after_churn() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    let mut model = HashMap::new();
    {
        let mut db = create(&path);
        for n in 0..200 {
            let v = value(n, 700);
            db.insert(&n.to_string(), &v).unwrap();
            model.insert(n.to_string(), v);
        }
        for n in (0..200).step_by(2) {
            db.remove(&n.to_string()).unwrap();
        }
        for n in (0..200).step_by(2) {
            let v = value(n, 100 + n * 7);
            db.insert(&n.to_string(), &v).unwrap();
            model.insert(n.to_string(), v);
        }
        db.check_space().unwrap();
    }

    let mut db = OpenOptions::new().write(true).open(&path).unwrap();
    assert_contents(&mut db, &model);
}

// free_record() must not assume a bucket is cached; set_numsync() may free space first thing.
#[test]
fn set_numsync_on_fresh_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    {
        let mut db = OpenOptions::new()
            .write(true)
            .create(true)
            .numsync(false)
            .block_size(crate::BlockSize::Exactly(512))
            .open(&path)
            .unwrap();
        db.insert("k", "v").unwrap();
    }

    let mut db = OpenOptions::new().write(true).open(&path).unwrap();
    // fill the header avail table with blocks freshly allocated from the end of file
    while db.header.avail.elems.len() < db.header.avail.sz as usize {
        let (offset, length) = db.extend(1024).unwrap();
        db.header.free(offset, length);
    }
    db.rw().state = crate::WriteState::Dirty;

    db.set_numsync(true).unwrap();
    db.check_space().unwrap();
    assert_eq!(db.get::<_, String>("k").unwrap().as_deref(), Some("v"));
}

// A 512-byte-block database churned until its avail stack is in use.
fn create_with_avail_stack(
    path: &std::path::Path,
    numsync: bool,
    rng: &mut Lcg,
    model: &mut HashMap<String, Vec<u8>>,
) -> Gdbm {
    let mut db = OpenOptions::new()
        .write(true)
        .create(true)
        .numsync(numsync)
        .block_size(crate::BlockSize::Exactly(512))
        .open(path)
        .unwrap();
    for phase in 0..40 {
        churn(&mut db, rng, model, 500, [10, 80][phase % 2]);
        if phase % 2 == 1 && db.header.avail.next_block != 0 {
            return db;
        }
    }
    panic!("avail stack never used");
}

// Insert small new records until done(): they use up the header avail table's free space,
// which pops the avail stack. (Larger records leave the small extents there unused and extend
// the file instead, so never pop.)
fn pop_with_small_inserts(
    db: &mut Gdbm,
    model: &mut HashMap<String, Vec<u8>>,
    done: impl Fn(&Gdbm) -> bool,
) {
    for n in 0..50_000 {
        if done(db) {
            break;
        }
        let (key, v) = (format!("new {n}"), value(n, 1 + n % 24));
        db.insert(&key, &v).unwrap();
        model.insert(key, v);
        if n % 2000 == 0 {
            db.check_space().unwrap();
        }
    }
    db.check_space().unwrap();
}

// the header avail table size recorded in each block of the avail stack
fn stack_table_sizes(db: &Gdbm) -> Vec<u32> {
    let mut sizes = vec![];
    let mut next = db.header.avail.next_block;
    while next != 0 {
        let (block, _) = db.read_stack_block(next).unwrap();
        sizes.push(block.sz);
        next = block.next_block;
    }
    sizes
}

// Bug: set_numsync() changes the size of the header avail table, and with it the size of blocks
// pushed onto the avail stack, but blocks already on the stack were then sized (when verified
// and when popped) by the new table size: 16 bytes of a neighbouring extent were freed along
// with each, or 16 bytes of each were leaked. The stack is rebuilt at the new size, which is
// also what C GDBM (which sizes blocks by the current table size) needs to pop it.
#[test]
fn set_numsync_with_avail_stack() {
    for numsync in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.db");
        let mut rng = Lcg(3);
        let mut model = HashMap::new();
        let mut db = create_with_avail_stack(&path, numsync, &mut rng, &mut model);
        let old_table_size = db.header.avail.sz;
        assert!(
            stack_table_sizes(&db)
                .iter()
                .all(|&sz| sz == old_table_size)
        );

        db.set_numsync(!numsync).unwrap();
        assert_ne!(db.header.avail.sz, old_table_size);
        db.check_space().unwrap();
        assert_contents(&mut db, &model);
        let sizes = stack_table_sizes(&db);
        assert!(
            sizes.iter().all(|&sz| sz == db.header.avail.sz),
            "numsync {numsync}: stack blocks of table sizes {sizes:?}"
        );

        // pop the rebuilt stack, grow another and convert back
        pop_with_small_inserts(&mut db, &mut model, |db| db.header.avail.next_block == 0);
        assert_eq!(db.header.avail.next_block, 0, "numsync {numsync}");
        for _ in 0..20 {
            if db.header.avail.next_block != 0 {
                break;
            }
            churn(&mut db, &mut rng, &mut model, 500, 80);
            churn(&mut db, &mut rng, &mut model, 500, 10);
            churn(&mut db, &mut rng, &mut model, 500, 80);
        }
        assert_ne!(db.header.avail.next_block, 0, "numsync {numsync}");
        db.set_numsync(numsync).unwrap();
        assert!(
            stack_table_sizes(&db)
                .iter()
                .all(|&sz| sz == old_table_size)
        );
        db.check_space().unwrap();
        churn(&mut db, &mut rng, &mut model, 3000, 5);
        assert_contents(&mut db, &model);

        drop(db);
        let mut db = OpenOptions::new().write(true).open(&path).unwrap();
        db.check_space().unwrap();
        assert_contents(&mut db, &model);
    }
}

// C GDBM's gdbm_convert() leaves the avail stack alone, so a database it converted has stack
// blocks of the old size under a header of the new one. Each block records the table size it
// was pushed under; it must be sized by that, not by the current table size.
#[test]
fn pop_avail_stack_of_c_converted_database() {
    for numsync in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.db");
        let mut rng = Lcg(4);
        let mut model = HashMap::new();
        let mut db = create_with_avail_stack(&path, numsync, &mut rng, &mut model);
        let old_table_size = db.header.avail.sz;

        // convert as C does: only the header table's overflow is freed
        for (offset, length) in db.header.convert_numsync(!numsync) {
            db.free_record(offset, length).unwrap();
        }
        db.rw().state = crate::WriteState::Dirty;
        let old_blocks = |db: &Gdbm| {
            stack_table_sizes(db)
                .iter()
                .filter(|&&sz| sz == old_table_size)
                .count()
        };
        let before = old_blocks(&db);
        assert_ne!(before, 0);

        db.check_space().unwrap();

        pop_with_small_inserts(&mut db, &mut model, |db| old_blocks(db) == 0);
        assert_eq!(old_blocks(&db), 0, "numsync {numsync}: of {before}");
        db.check_space().unwrap();
        churn(&mut db, &mut rng, &mut model, 2000, 30);
        assert_contents(&mut db, &model);
    }
}

// avail.db.le64 was written by C GDBM and has a deep avail stack. Popping C-written stack
// blocks must free exactly the space C allocated for them.
#[test]
fn pop_c_avail_stack() {
    let data = |name: &str| -> std::path::PathBuf {
        [env!("CARGO_MANIFEST_DIR"), "tests/data", name]
            .iter()
            .collect()
    };
    let json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(data("avail.json.le64")).unwrap()).unwrap();
    let mut model = json["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|kv| {
            (
                kv[0].as_str().unwrap().to_string(),
                kv[1].as_str().unwrap().into(),
            )
        })
        .collect::<HashMap<String, Vec<u8>>>();

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    std::fs::copy(data("avail.db.le64"), &path).unwrap();

    let mut db = OpenOptions::new().write(true).open(&path).unwrap();
    assert_ne!(db.header.avail.next_block, 0, "fixture has no avail stack");
    db.check_space().unwrap();
    assert_contents(&mut db, &model);

    let mut rng = Lcg(2);
    churn(&mut db, &mut rng, &mut model, 3000, 5);
    assert_contents(&mut db, &model);
}

// set_numsync(true) on a numsync database must not reset the sync counter.
#[test]
fn set_numsync_keeps_counter() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    let mut db = OpenOptions::new()
        .write(true)
        .create(true)
        .numsync(true)
        .open(&path)
        .unwrap();
    for n in 0..5 {
        db.insert(&n.to_string(), "v").unwrap();
        db.sync().unwrap();
    }
    let numsync = db.header.numsync;
    assert!(numsync.unwrap() > 0);

    db.set_numsync(true).unwrap();
    db.sync().unwrap();
    assert_eq!(db.header.numsync, numsync);
}

// compact() rebuilds the database; it must keep the block size and numsync counter.
#[test]
fn compact_keeps_block_size() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    let mut db = OpenOptions::new()
        .write(true)
        .create(true)
        .block_size(crate::BlockSize::Exactly(1024))
        .open(&path)
        .unwrap();
    for n in 0..500 {
        db.insert(&n.to_string(), &value(n, 300)).unwrap();
    }
    db.sync().unwrap();
    let numsync = db.header.numsync;

    db.compact().unwrap();
    assert_eq!(db.header.block_sz, 1024);
    assert!(db.header.numsync >= numsync);
    db.check_space().unwrap();
    for n in 0..500 {
        assert_eq!(
            db.get::<_, Vec<u8>>(&n.to_string()).unwrap(),
            Some(value(n, 300))
        );
    }
}

// Create a one-record database, then overwrite it with `bytes` at `offset`.
fn corrupt(
    offset: impl Fn(&mut Gdbm) -> u64,
    bytes: &[u8],
) -> (tempfile::TempDir, std::path::PathBuf) {
    use std::io::Write;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    let offset = {
        let mut db = create(&path);
        db.insert("key", "value").unwrap();
        db.sync().unwrap();
        offset(&mut db)
    };

    let mut f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    f.seek(SeekFrom::Start(offset)).unwrap();
    f.write_all(bytes).unwrap();

    (dir, path)
}

// Corrupt a database, then reopen it and read the record. Must be an error, never a panic or
// huge allocation.
fn corrupt_and_get(offset: impl Fn(&mut Gdbm) -> u64, bytes: &[u8]) -> Result<()> {
    let (_dir, path) = corrupt(offset, bytes);
    let db = OpenOptions::new().open(&path)?;
    db.get::<_, Vec<u8>>("key")?;

    db.iter::<Vec<u8>, Vec<u8>>()
        .try_for_each(|kv| kv.map(|_| ()))
}

// Corrupt a database, then reopen it and insert records. Must be an error, never a panic or
// overwriting of unrelated parts of the file.
fn corrupt_and_insert(offset: impl Fn(&mut Gdbm) -> u64, bytes: &[u8]) -> Result<()> {
    let (_dir, path) = corrupt(offset, bytes);
    let mut db = OpenOptions::new().write(true).open(&path)?;
    for n in 0..10 {
        db.insert(&n.to_string(), "v")?;
    }
    db.sync()?;
    drop(db);
    OpenOptions::new().open(&path).map(|_| ())
}

// file offset of field `field_ofs` within the occupied element of the first bucket
fn element_field(db: &mut Gdbm, field_ofs: u64) -> u64 {
    let bucket_ofs = db.dir.dir[0];
    db.f.seek(SeekFrom::Start(bucket_ofs)).unwrap();
    let bucket = Bucket::from_reader(db.header.bucket_elems, db.header.layout, &mut db.f).unwrap();
    let index = bucket
        .tab
        .iter()
        .position(super::bucket::BucketElement::is_occupied)
        .unwrap() as u64;
    bucket_ofs
        + u64::from(Bucket::sizeof(db.header.layout))
        + index * u64::from(crate::bucket::BucketElement::sizeof(db.header.layout))
        + field_ofs
}

#[test]
fn corrupt_element_data_size() {
    // LFS element: hash 4, key_start 4, data_ofs 8, key_size 4, data_size 4
    assert!(corrupt_and_get(|db| element_field(db, 20), &[0xff; 4]).is_err());
}

#[test]
fn corrupt_element_data_ofs() {
    assert!(corrupt_and_get(|db| element_field(db, 8), &[0xff; 8]).is_err());
}

#[test]
fn corrupt_header_dir_ofs() {
    // LFS header: magic 4, block_size 4, dir_ofs 8
    assert!(corrupt_and_get(|_| 8, &[0xff; 8]).is_err());
}

#[test]
fn corrupt_directory_entry() {
    assert!(corrupt_and_get(|db| db.header.dir_ofs, &[0xff; 8]).is_err());
}

#[test]
fn corrupt_bucket_avail_count() {
    // first field of a bucket is the avail count, of at most Bucket::AVAIL
    assert!(corrupt_and_get(|db| db.dir.dir[0], &1000u32.to_le_bytes()).is_err());
}

#[test]
fn corrupt_bucket_avail_elem() {
    // Align64/LFS bucket: av_count 4, pad 4, then avail elements of sz 4, pad 4, addr 8.
    // One free extent covering the file header.
    let mut bytes = 1u32.to_le_bytes().to_vec();
    bytes.extend_from_slice(&[0; 4]);
    bytes.extend_from_slice(&512u32.to_le_bytes());
    bytes.extend_from_slice(&[0; 4]);
    bytes.extend_from_slice(&0u64.to_le_bytes());
    assert!(corrupt_and_insert(|db| db.dir.dir[0], &bytes).is_err());
}

#[test]
fn corrupt_header_avail_size() {
    let avail_ofs = |db: &mut Gdbm| {
        u64::from(
            crate::header::Header::sizeof(db.header.layout, db.header.magic.is_numsync(), 0)
                - AvailBlock::sizeof(db.header.layout, 0),
        )
    };
    assert!(corrupt_and_get(avail_ofs, &[0xff; 4]).is_err());
}

// An avail stack block must lie wholly within [block_sz, next_block): popping one that does not
// would add the header, or space beyond the database, to the free list.
#[test]
fn pop_rejects_misplaced_stack_block() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    let mut db = create(&path);
    db.insert("key", "value").unwrap();
    db.sync().unwrap();

    let next_block = db.header.next_block;
    for offset in [
        8,
        u64::from(db.header.block_sz) - 1,
        next_block - 8,
        next_block,
    ] {
        db.header.avail.next_block = offset;
        assert!(
            matches!(
                db.pop_avail_block(),
                Err(crate::Error::BadAvailBlock { .. })
            ),
            "offset {offset}"
        );
        assert!(db.header.avail.elems.is_empty(), "offset {offset}");
        assert!(db.verify().is_err(), "offset {offset}");
    }
}

// Databases with 32-bit offsets cannot grow past what C GDBM's 32-bit (signed) off_t can address;
// offsets beyond that were silently truncated when written.
#[test]
fn small_offset_limit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    let mut db = OpenOptions::new()
        .write(true)
        .create(true)
        .layout(crate::Layout::Off32)
        .block_size(crate::BlockSize::Exactly(512))
        .open(&path)
        .unwrap();
    db.insert("small", "fits").unwrap();

    // pretend the file has grown to just under the limit
    db.header.next_block = u64::from(i32::MAX as u32) - 1024;
    assert!(matches!(
        db.insert("big", &vec![0u8; 4096]),
        Err(crate::Error::FileTooLarge { .. })
    ));
}

// Every layout, byte order and numsync combination supports the full write path (bucket splits,
// avail stack push/pop), and reopens with its layout detected.
#[test]
fn churn_every_format() {
    for layout in [Layout::Off32, Layout::Off64Align4, Layout::Off64Align8] {
        for endian in [crate::Endian::Little, crate::Endian::Big] {
            for numsync in [false, true] {
                let what = format!("{layout:?} {endian:?} numsync {numsync}");
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("test.db");
                let mut rng = Lcg(3);
                let mut model = HashMap::new();

                let mut db = OpenOptions::new()
                    .write(true)
                    .create(true)
                    .layout(layout)
                    .endian(endian)
                    .numsync(numsync)
                    .block_size(crate::BlockSize::Exactly(512))
                    .open(&path)
                    .unwrap();
                for phase in 0..6 {
                    churn(&mut db, &mut rng, &mut model, 400, [10, 80][phase % 2]);
                }
                drop(db);

                let mut db = OpenOptions::new().write(true).open(&path).unwrap();
                assert_eq!(db.layout(), layout, "{what}");
                assert_eq!(db.endian(), endian, "{what}");
                assert_contents(&mut db, &model);
                db.check_space().unwrap();
            }
        }
    }
}

// Bug: replace_with() (used by compact() and recover()) overwrote the file without first marking
// the database inconsistent, so after a failure part way through, a later sync wrote the old
// in-memory header, directory and buckets over a partly replaced file.
#[test]
fn failed_replace_leaves_database_inconsistent() {
    use std::io::Write;

    // a database without a path is replaced by copying over it in place
    let mut db = OpenOptions::new().tempfile().unwrap();
    db.insert("key", "value").unwrap();

    // a rebuilt database whose file has a bad magic number, so reloading it fails after the copy
    let (mut tmpdb, temp_path) = db.new_like().unwrap();
    assert!(temp_path.is_none());
    tmpdb.sync().unwrap();
    let mut f = &tmpdb.f;
    f.seek(SeekFrom::Start(0)).unwrap();
    f.write_all(b"XXXX").unwrap();

    assert!(db.replace_with(tmpdb, temp_path).is_err());
    assert!(matches!(
        db.insert("other", "x"),
        Err(crate::Error::Inconsistent)
    ));
    assert!(matches!(db.sync(), Err(crate::Error::Inconsistent)));
}

// Bug (found by fuzzing): read_ofs() allocated the claimed record length up front, so a corrupt
// key or data size (bounded only by the header's claimed next_block) made it allocate gigabytes.
// It must read incrementally and fail on a short read.
#[test]
fn read_ofs_does_not_trust_length() {
    let mut f = tempfile::tempfile().unwrap();
    std::io::Write::write_all(&mut f, b"short file").unwrap();
    assert!(crate::read_ofs(&f, 0, 1 << 40).is_err());
    assert_eq!(crate::read_ofs(&f, 6, 4).unwrap(), b"file");
}

// Bug: only a failure to keep the owner made compact()/recover() fall back to rewriting the
// database in place; a failure to give the new file the database's permissions (or lock) was
// returned as an error, though the fallback needs neither.
#[test]
#[cfg(target_os = "linux")]
fn file_that_cannot_adopt_metadata_is_not_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let db = create(&dir.path().join("test.db"));

    // The kernel refuses to change the mode of a file in /proc. Where it does not, there is
    // nothing to test with: QEMU's user-mode emulation (as used by `cross`) serves its own
    // ordinary file in place of /proc/self/stat.
    let unchangeable = std::fs::File::open("/proc/self/stat").unwrap();
    let permissions = unchangeable.metadata().unwrap().permissions();
    if unchangeable.set_permissions(permissions).is_ok() {
        return;
    }

    assert!(!db.adopt_metadata(&unchangeable));
}

// Bug: open() re-opened the database file for as long as the file it had locked was not the one
// at the database's path. On a filesystem that does not report stable file identities that is
// never the case, and open() never returned.
#[test]
fn open_stops_reopening_a_file_that_never_matches() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    std::fs::write(&path, "").unwrap();

    let opens = std::cell::Cell::new(0);
    let mut options = OpenOptions::new();
    options.lock_wait(std::time::Duration::from_secs(60));
    options
        .open_locked(
            false,
            || {
                opens.set(opens.get() + 1);
                assert!(opens.get() <= 1000, "open() does not give up");
                std::fs::File::open(&path)
            },
            |_| Ok(false),
        )
        .unwrap();
    assert_eq!(opens.get(), 8);
}

// recover() after a failed update salvages the file (tests/regressions.rs), except when a
// completed update could not be written: then memory is whole and the file is not, so
// reloading the file would lose what was only partly written.
#[test]
fn recover_after_failed_write_salvages_memory() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    {
        let mut db = create(&path);
        for i in 0..10 {
            db.insert(format!("key {i}").as_str(), "value").unwrap();
        }
        db.sync().unwrap();
    }

    // a handle that believes it can write, on a file that was opened read-only
    let f = std::fs::File::open(&path).unwrap();
    let mut db = Gdbm::open(f, &OpenOptions::new(), true).unwrap();
    assert!(matches!(db.remove("key 3"), Err(crate::Error::Io(_))));
    let rw = *db.rw();
    assert_eq!(rw.state, crate::WriteState::Inconsistent);
    assert!(rw.unwritten);
    assert!(db.needs_recovery());

    // the file still holds the record; recover(), now able to write, does not bring it back
    db.f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    assert_eq!(db.recover(false).unwrap().recovered_keys, 9);
    assert!(!db.needs_recovery());
    assert_eq!(db.get::<_, String>("key 3").unwrap(), None);
    db.check_space().unwrap();
    drop(db);

    let db = OpenOptions::new().open(&path).unwrap();
    assert_eq!(db.len().unwrap(), 9);
    db.verify().unwrap();
}
