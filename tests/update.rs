//
// tests/update.rs -- testing GDBM read-write APIs
//
// Copyright (c) 2019-2024 Jeff Garzik
//
// This file is part of the gdbm-native software project covered under
// the MIT License.  For the full license text, please see the LICENSE
// file in the root directory of this project.
// SPDX-License-Identifier: MIT

extern crate gdbm_native;

mod common;

use common::init_tests;
use gdbm_native::OpenOptions;
use std::fs;
use tempfile::NamedTempFile;

#[test]
fn api_remove() {
    let tests = init_tests();

    for testdb in tests {
        if testdb.is_basic {
            // Create temporary filename for writable db
            let newdb_fn = String::from(&testdb.db_path) + ".rmtest";

            // Copy existing test db to temp filepath
            fs::copy(&testdb.db_path, &newdb_fn).expect("DB File copy failed");

            // Open database for testing
            let mut db = OpenOptions::new()
                .write(true)
                .open(&newdb_fn)
                .expect("GDBM open failed");

            // Test: remove non-existent key
            let res = db
                .remove("This key does not exist.")
                .expect("GDBM remove failed");
            assert_eq!(res, None);

            // Test: remove existing key
            let key = "key 1";
            let res = db.remove(key).expect("GDBM remove failed");
            let removed_val = res.expect("Expected some value data");
            let val1 = String::from("value 1");
            assert_eq!(removed_val, val1.as_bytes());

            // Test: validate that just-removed key is not in db anymore
            let res = db
                .contains_key(key.as_bytes())
                .expect("GDBM contains-key failed");
            assert!(!res);

            // Cleanup
            fs::remove_file(newdb_fn).expect("Test file remove failed");
        }
    }
}

#[test]
fn api_insert() {
    let tests = init_tests();

    tests
        .iter()
        .filter_map(|test| (!test.is_basic).then_some(test.db_path.clone()))
        .try_for_each(|filename| {
            let file = NamedTempFile::new().unwrap();
            let test_filename = file.path();
            fs::copy(filename, test_filename).unwrap();

            let mut db = OpenOptions::new()
                .write(true)
                .open(test_filename.to_str().unwrap())
                .map_err(|e| e.to_string())?;

            // insert items
            (0..10000).try_for_each(|n| {
                let key = format!("key {n}");
                let value = format!("value {n}");

                db.insert(&key, &value)
                    .map_err(|e| format!("inserting key \"{key}\" with value \"{value}\": {e}"))
                    .and_then(|_| {
                        db.try_insert(&key, &value)
                            .map_err(|e| {
                                format!("inserting key \"{key}\" with value \"{value}\": {e}")
                            })
                            .and_then(|old| old.ok_or_else(|| "try_insert should fail".to_string()))
                    })
                    .map(|_| ())
            })?;

            // try_insert again (all should fail)
            (0..10000).try_for_each(|n| {
                let key = format!("key {n}");
                let value = format!("value {n}");

                db.try_insert(&key, &value)
                    .map_err(|e| format!("inserting key \"{key}\" with value \"{value}\": {e}"))
                    .and_then(|old| {
                        old.ok_or_else(|| "try_insert should fail".to_string())
                            .map(|_| ())
                    })
            })?;

            // make sure we can get them all
            (0..10000).try_for_each(|n| {
                let key = format!("key {n}");
                let value = format!("value {n}");

                db.get::<_, String>(&key)
                    .map_err(|e| format!("getting key \"{key}\": {e}"))
                    .and_then(|v| match v {
                        None => Err(format!("no value for key \"{key}\"")),
                        Some(v) if v != value => Err(format!("wrong value for key \"{key}\"")),
                        _ => Ok(()),
                    })
            })?;

            Ok(())
        })
        .map_err(|e: String| println!("{e}"))
        .unwrap();
}

// one record of each of several sizes, some large enough to grow the file
fn crash_records() -> Vec<(String, Vec<u8>)> {
    (0..60usize)
        .map(|i| (format!("key {i}"), vec![i as u8; 1 + (i % 6) * 700]))
        .collect()
}

#[test]
// Bug: updates wrote record data at once but the header, directory and buckets only on sync()
// or drop. A process that died in between left a file larger than its header's next_block,
// which could not be opened at all ("end of allocated space ... is before the end of the
// file"), so not even recover() was reachable. Like C GDBM, every update now leaves the file
// consistent.
fn unsynced_updates_survive_a_crash() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    // unlocked: the "crashed" handle below is never closed, so would keep its lock
    let mut db = OpenOptions::new()
        .create(true)
        .lock(false)
        .block_size(gdbm_native::BlockSize::Exactly(512))
        .open(&path)
        .unwrap();
    db.insert("first", "synced").unwrap();
    db.sync().unwrap();

    let records = crash_records();
    for (key, value) in &records {
        db.insert(key.as_str(), value).unwrap();
    }
    for (key, _) in records.iter().step_by(3) {
        db.remove(key.as_str()).unwrap();
    }
    db.set_numsync(false).unwrap();
    // the process dies: nothing is written or flushed on the way out
    std::mem::forget(db);

    for write in [false, true] {
        let db = OpenOptions::new()
            .write(write)
            .lock(false)
            .open(&path)
            .unwrap();
        assert!(!db.needs_recovery());
        assert!(!db.is_numsync());
        db.verify().unwrap();
        assert_eq!(
            db.len().unwrap(),
            1 + records.len() - records.len().div_ceil(3)
        );
        for (i, (key, value)) in records.iter().enumerate() {
            let expected = (i % 3 != 0).then_some(value);
            assert_eq!(
                db.get::<_, Vec<u8>>(key.as_str()).unwrap().as_ref(),
                expected
            );
        }
        std::mem::forget(db);
    }
}

// Every read fails with Error::Inconsistent, and exports write nothing.
fn assert_refuses_reads(db: &gdbm_native::Gdbm) {
    use gdbm_native::Error::Inconsistent;

    assert!(db.needs_recovery());
    assert!(matches!(db.get::<_, String>("key 7"), Err(Inconsistent)));
    assert!(matches!(db.contains_key("key 7"), Err(Inconsistent)));
    assert!(matches!(db.len(), Err(Inconsistent)));
    assert!(matches!(db.is_empty(), Err(Inconsistent)));
    assert!(matches!(
        db.iter::<Vec<u8>, Vec<u8>>().collect::<Vec<_>>().as_slice(),
        [Err(Inconsistent)]
    ));
    assert!(matches!(
        db.keys::<Vec<u8>>().collect::<Vec<_>>().as_slice(),
        [Err(Inconsistent)]
    ));
    assert!(matches!(
        db.values::<Vec<u8>>().collect::<Vec<_>>().as_slice(),
        [Err(Inconsistent)]
    ));
    let mut dump = Vec::new();
    assert!(matches!(
        db.export_bin(&mut dump, gdbm_native::BinDumpFormat::Long64Le),
        Err(Inconsistent)
    ));
    assert!(matches!(
        db.export_ascii(&mut dump, None::<&str>),
        Err(Inconsistent)
    ));
    assert!(dump.is_empty());
}

#[test]
// A file larger than its header's next_block was not closed properly: like C GDBM
// (GDBM_NEED_RECOVERY), it opens, but refuses reads and writes until recovered.
//
// Bug: reads were served from such a file as far as it allowed, so could silently miss records
// (a dump would succeed with some missing).
fn interrupted_update_needs_recovery() {
    use std::io::Write;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut db = OpenOptions::new().create(true).open(&path).unwrap();
    assert!(!db.needs_recovery());
    for i in 0..50 {
        db.insert(format!("key {i}").as_str(), "value").unwrap();
    }
    db.close().unwrap();

    // as left by an update that wrote a record at the end of the file, but not its metadata
    std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(&[0xaa; 3000])
        .unwrap();

    // read-only: opens, but can only be inspected
    let mut db = OpenOptions::new().open(&path).unwrap();
    assert_refuses_reads(&db);
    assert!(matches!(
        db.recover(false),
        Err(gdbm_native::Error::ReadOnly)
    ));
    assert_eq!(db.block_size(), db.bucket_size());
    assert_eq!(db.verify().unwrap().records, 50);
    db.close().unwrap();

    let mut db = OpenOptions::new().write(true).open(&path).unwrap();
    assert_refuses_reads(&db);
    assert!(matches!(
        db.insert("new", "value"),
        Err(gdbm_native::Error::Inconsistent)
    ));
    assert!(matches!(
        db.try_insert("new", "value"),
        Err(gdbm_native::Error::Inconsistent)
    ));
    assert!(matches!(
        db.remove("key 7"),
        Err(gdbm_native::Error::Inconsistent)
    ));
    assert!(matches!(
        db.compact(),
        Err(gdbm_native::Error::Inconsistent)
    ));
    assert!(matches!(db.sync(), Err(gdbm_native::Error::Inconsistent)));

    let report = db.recover(false).unwrap();
    assert_eq!(report.recovered_keys, 50);
    assert!(!db.needs_recovery());
    assert_eq!(
        db.get::<_, String>("key 7").unwrap().as_deref(),
        Some("value")
    );
    db.insert("new", "value").unwrap();
    db.close().unwrap();

    let db = OpenOptions::new().open(&path).unwrap();
    assert!(!db.needs_recovery());
    assert_eq!(db.len().unwrap(), 51);
    db.verify().unwrap();
}
