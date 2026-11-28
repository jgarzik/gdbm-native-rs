//
// tests/lock.rs -- testing database file locking
//
// Copyright (c) 2026 Jeff Garzik
//
// This file is part of the gdbm-native software project covered under
// the MIT License.  For the full license text, please see the LICENSE
// file in the root directory of this project.
// SPDX-License-Identifier: MIT

extern crate gdbm_native;

use gdbm_native::{Error, OpenOptions};
use tempfile::tempdir;

fn is_locked<T>(result: gdbm_native::Result<T>) -> bool {
    matches!(result, Err(Error::Locked))
}

#[test]
fn writer_excludes_writers_and_readers() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("db");

    let db = OpenOptions::new()
        .write(true)
        .create(true)
        .open(&path)
        .unwrap();
    assert!(is_locked(OpenOptions::new().write(true).open(&path)));
    assert!(is_locked(
        OpenOptions::new().write(true).create(true).open(&path)
    ));
    assert!(is_locked(OpenOptions::new().open(&path)));

    drop(db);
    assert!(OpenOptions::new().write(true).open(&path).is_ok());
}

#[test]
fn readers_share() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("db");
    drop(
        OpenOptions::new()
            .write(true)
            .create(true)
            .open(&path)
            .unwrap(),
    );

    let r1 = OpenOptions::new().open(&path).unwrap();
    let r2 = OpenOptions::new().open(&path).unwrap();
    assert!(is_locked(OpenOptions::new().write(true).open(&path)));

    drop((r1, r2));
    assert!(OpenOptions::new().write(true).open(&path).is_ok());
}

#[test]
fn lock_disabled() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("db");

    let mut w = OpenOptions::new()
        .lock(false)
        .write(true)
        .create(true)
        .open(&path)
        .unwrap();
    w.sync().unwrap();
    assert!(OpenOptions::new().lock(false).open(&path).is_ok());
    assert!(
        OpenOptions::new()
            .lock(false)
            .write(true)
            .open(&path)
            .is_ok()
    );
}

#[test]
// Bug: compact() and recover() replace the database file by renaming a new one over it. An
// open() that had already opened the old file and was waiting for its lock got that lock when
// the old file was closed, and then used a file no longer reachable by the database's path: it
// missed later changes, its own writes were lost, and it excluded nobody.
fn waiting_open_follows_a_replaced_file() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("db");
    let mut db = OpenOptions::new().create(true).open(&path).unwrap();
    for i in 0..100 {
        db.insert(format!("key {i}").as_str(), "value").unwrap();
    }

    let waiter = std::thread::spawn({
        let path = path.clone();
        move || {
            let mut db = OpenOptions::new()
                .write(true)
                .lock_wait(std::time::Duration::from_secs(20))
                .open(&path)
                .unwrap();
            let seen = db.get::<_, String>("after").unwrap();
            db.insert("waiter", "was here").unwrap();
            db.close().unwrap();
            seen
        }
    });

    // let the waiter open the file and start waiting for its lock
    std::thread::sleep(std::time::Duration::from_millis(300));
    db.compact().unwrap();
    db.insert("after", "compaction").unwrap();
    db.close().unwrap();

    assert_eq!(waiter.join().unwrap().as_deref(), Some("compaction"));
    let db = OpenOptions::new().open(&path).unwrap();
    assert_eq!(
        db.get::<_, String>("waiter").unwrap().as_deref(),
        Some("was here")
    );
    assert_eq!(db.len().unwrap(), 102);
}
