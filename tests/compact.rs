extern crate gdbm_native;

use gdbm_native::{Endian, Layout, OpenOptions};

#[test]
fn api_compact() {
    let test = |layout, endian, numsync| {
        // create a temporary database
        let mut db = OpenOptions::new()
            .write(true)
            .create(true)
            .layout(layout)
            .endian(endian)
            .numsync(numsync)
            .tempfile()
            .map_err(|e| format!("creating: {e}"))?;

        // add 0..1000
        (0usize..1000)
            .try_for_each(|n| {
                let v = vec![1u8; n];
                db.insert(&n.to_le_bytes(), &v).map(|_| ())
            })
            .map_err(|e| format!("inserting entries: {e}"))?;

        // remove even numbere records to create "holes"
        (0usize..1000)
            .filter(|n| n % 2 == 0)
            .try_for_each(|n| db.remove(&n.to_le_bytes()).map(|_| ()))
            .map_err(|e| format!("removing: {e}"))?;

        // compact
        db.compact().map_err(|e| format!("compacting: {e}"))?;

        // check database contents
        (0usize..1000)
            .try_for_each(|n| {
                let v = db
                    .get::<_, Vec<u8>>(&n.to_le_bytes())
                    .map_err(|e| format!("reading {n}: {e}"))?;
                if n % 2 != 0 {
                    (v == Some(vec![1; n]))
                        .then_some(())
                        .ok_or_else(|| format!("wrong read: {n}"))
                } else {
                    v.is_none()
                        .then_some(())
                        .ok_or_else(|| format!("unexpected read: {n}"))
                }
            })
            .map_err(|e| format!("removing: {e}"))?;

        // check database layout
        (layout == db.layout() && numsync == db.magic().is_numsync() && endian == db.endian())
            .then_some(())
            .ok_or_else(|| "wrong layout".to_string())
    };

    for layout in [Layout::Off32, Layout::Off64Align4, Layout::Off64Align8] {
        for endian in [Endian::Little, Endian::Big] {
            for numsync in [false, true] {
                test(layout, endian, numsync)
                    .unwrap_or_else(|e| panic!("{layout:?} {endian:?} numsync {numsync}: {e}"));
            }
        }
    }
}

fn fill(path: &std::path::Path, options: &OpenOptions) -> gdbm_native::Gdbm {
    let mut db = options.clone().create(true).open(path).unwrap();
    for n in 0usize..1000 {
        db.insert(&n.to_le_bytes(), &vec![1u8; n]).unwrap();
    }
    for n in (0usize..1000).step_by(2) {
        db.remove(&n.to_le_bytes()).unwrap();
    }
    db.sync().unwrap();
    db
}

fn assert_filled(db: &gdbm_native::Gdbm) {
    assert_eq!(db.len().unwrap(), 500);
    for n in 0usize..1000 {
        let expected = (n % 2 != 0).then(|| vec![1u8; n]);
        assert_eq!(db.get::<_, Vec<u8>>(&n.to_le_bytes()).unwrap(), expected);
    }
}

fn file_names(dir: &std::path::Path) -> Vec<String> {
    let mut names = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect::<Vec<_>>();
    names.sort();
    names
}

#[test]
// Bug: compact() and recover() copied the rebuilt database over the open file in place and never
// flushed it, so a crash part way through destroyed the only copy. Like C GDBM, the rebuilt
// database is now a new file renamed over the original: same permissions, still locked, and no
// temporary file left behind.
fn compact_replaces_the_file_by_rename() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    #[cfg(unix)]
    let options = {
        let mut options = OpenOptions::new();
        options.mode(0o640);
        options
    };
    #[cfg(not(unix))]
    let options = OpenOptions::new();

    let mut db = fill(&path, &options);
    let before = std::fs::metadata(&path).unwrap();

    db.compact().unwrap();

    let after = std::fs::metadata(&path).unwrap();
    assert!(after.len() < before.len());
    assert_eq!(file_names(dir.path()), ["db"]);
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        assert_ne!(after.ino(), before.ino(), "database was rewritten in place");
        assert_eq!(after.mode() & 0o777, 0o640);
        assert_eq!((after.uid(), after.gid()), (before.uid(), before.gid()));
    }

    // the handle now refers to the new file, and holds its lock
    assert_filled(&db);
    db.verify().unwrap();
    assert!(matches!(
        OpenOptions::new().open(&path),
        Err(gdbm_native::Error::Locked)
    ));
    db.insert("after", "compaction").unwrap();
    db.close().unwrap();

    let db = OpenOptions::new().open(&path).unwrap();
    assert_eq!(std::fs::metadata(&path).unwrap().len() % 512, 0);
    assert_eq!(
        db.get::<_, String>("after").unwrap().as_deref(),
        Some("compaction")
    );
    db.verify().unwrap();
}

#[test]
// A database opened without locking stays unlocked across compact() and recover(), and
// recover() leaves only the database and the requested backup.
fn recover_replaces_the_file_by_rename() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut options = OpenOptions::new();
    options.lock(false);
    let mut db = fill(&path, &options);
    let before = std::fs::read(&path).unwrap();

    let report = db.recover(true).unwrap();
    assert_eq!(report.recovered_keys, 500);
    assert_eq!(
        report.backup.as_deref(),
        Some(dir.path().join("db.bak").as_path())
    );
    assert_eq!(file_names(dir.path()), ["db", "db.bak"]);
    assert_eq!(std::fs::read(dir.path().join("db.bak")).unwrap(), before);
    assert_filled(&db);

    db.compact().unwrap();
    assert_eq!(file_names(dir.path()), ["db", "db.bak"]);
    // not locked: a second handle may open it
    assert_filled(&OpenOptions::new().open(&path).unwrap());
    db.close().unwrap();
    assert_filled(&OpenOptions::new().open(&path).unwrap());
}

#[test]
#[cfg(unix)]
// Where no file can be created beside the database, compact() falls back to rewriting it in
// place.
fn compact_in_read_only_directory() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut db = fill(&path, &OpenOptions::new());
    let before = std::fs::metadata(&path).unwrap();

    let set_mode = |mode| {
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(mode)).unwrap();
    };
    set_mode(0o555);
    // root may create files regardless, in which case this tests nothing new
    let read_only = std::fs::File::create(dir.path().join("probe")).is_err();
    let _ = std::fs::remove_file(dir.path().join("probe"));

    let result = db.compact();
    set_mode(0o755);
    result.unwrap();

    let after = std::fs::metadata(&path).unwrap();
    assert!(after.len() < before.len());
    if read_only {
        assert_eq!(after.ino(), before.ino());
    }
    assert_eq!(file_names(dir.path()), ["db"]);
    assert_filled(&db);
    db.close().unwrap();
    assert_filled(&OpenOptions::new().open(&path).unwrap());
}

#[test]
#[cfg(unix)]
// Bug: compact() and recover() renamed the rebuilt database to the path given when opening. If
// the database file had since been moved, that put the new database where the file used to be,
// replacing whatever was there now, and left the handle using it instead of the moved file.
fn compact_after_the_file_was_moved() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let moved = dir.path().join("moved");
    let mut db = fill(&path, &OpenOptions::new());
    let before = std::fs::metadata(&path).unwrap();

    // the path now names an unrelated file
    std::fs::rename(&path, &moved).unwrap();
    std::fs::write(&path, "unrelated").unwrap();
    db.compact().unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"unrelated");
    assert_eq!(file_names(dir.path()), ["db", "moved"]);
    assert!(std::fs::metadata(&moved).unwrap().len() < before.len());
    assert_filled(&db);

    // the path names nothing
    std::fs::remove_file(&path).unwrap();
    db.insert("after", "compaction").unwrap();
    assert_eq!(db.recover(false).unwrap().recovered_keys, 501);
    assert_eq!(file_names(dir.path()), ["moved"]);
    db.remove("after").unwrap();
    db.close().unwrap();

    let db = OpenOptions::new().open(&moved).unwrap();
    assert_filled(&db);
    db.verify().unwrap();
}

#[test]
#[cfg(unix)]
// Bug: a database opened through a symbolic link had the link, not the file it names, replaced
// by the rebuilt database: the original file was left behind with the old contents.
fn compact_through_a_symlink() {
    use std::os::unix::fs::MetadataExt;

    let dir = tempfile::tempdir().unwrap();
    let real = dir.path().join("real");
    let link = dir.path().join("link");
    fill(&real, &OpenOptions::new()).close().unwrap();
    let before = std::fs::metadata(&real).unwrap();
    std::os::unix::fs::symlink("real", &link).unwrap();

    let mut db = OpenOptions::new().write(true).open(&link).unwrap();
    db.compact().unwrap();
    assert!(std::fs::symlink_metadata(&link).unwrap().is_symlink());
    assert_eq!(file_names(dir.path()), ["link", "real"]);
    let after = std::fs::metadata(&real).unwrap();
    assert!(after.len() < before.len());
    // replaced by rename, not rewritten in place
    assert_ne!(after.ino(), before.ino());
    assert_filled(&db);
    db.close().unwrap();

    assert_filled(&OpenOptions::new().open(&real).unwrap());
    assert_filled(&OpenOptions::new().open(&link).unwrap());
}

#[test]
#[cfg(unix)]
// Bug: for a database opened by relative path, compact() and recover() resolved that path
// against the current directory at the time of the call, not of the open, so after a change of
// directory the rebuilt database (and recover()'s backup) landed in the wrong directory.
//
// This changes the process's current directory: no test in this file may rely on it.
fn compact_after_changing_directory() {
    let dir = tempfile::tempdir().unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    fill(&path, &OpenOptions::new()).close().unwrap();
    let before = std::fs::metadata(&path).unwrap();
    std::fs::write(elsewhere.path().join("db"), "unrelated").unwrap();

    let original = std::env::current_dir().unwrap();
    std::env::set_current_dir(dir.path()).unwrap();
    let db = OpenOptions::new().write(true).open("db");
    std::env::set_current_dir(elsewhere.path()).unwrap();
    let result = db.and_then(|mut db| {
        db.compact()?;
        let report = db.recover(true)?;
        Ok((db, report))
    });
    std::env::set_current_dir(original).unwrap();
    let (db, report) = result.unwrap();

    assert_eq!(db.path(), Some(std::path::Path::new("db")));
    assert_eq!(file_names(elsewhere.path()), ["db"]);
    assert_eq!(
        std::fs::read(elsewhere.path().join("db")).unwrap(),
        b"unrelated"
    );
    assert_eq!(file_names(dir.path()), ["db", "db.bak"]);
    let backup = report.backup.unwrap();
    assert!(backup.is_absolute(), "{backup:?}");
    assert_eq!(backup.file_name().unwrap(), "db.bak");
    assert!(std::fs::metadata(&path).unwrap().len() < before.len());
    assert_filled(&db);
    db.close().unwrap();
    assert_filled(&OpenOptions::new().open(&path).unwrap());
}
