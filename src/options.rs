//
// options.rs -- GDBM database open options
//
// Copyright (c) 2024 Jeff Garzik, John Hedges
//
// This file is part of the gdbm-native software project covered under
// the MIT License.  For the full license text, please see the LICENSE
// file in the root directory of this project.
// SPDX-License-Identifier: MIT

use crate::{CharSign, Endian, Error, Gdbm, Layout, Result};

/// `Blocksize` can be used when creating a database to override the default block size, which is
/// the underlying filesystem block size, or 512, whichever is largest. The minimum blocksize is
/// 512.
#[derive(Copy, Clone, Debug, PartialOrd, PartialEq, Default)]
#[non_exhaustive]
pub enum BlockSize {
    /// Use the filesystem default block size. This is the default.
    #[default]
    Filesystem,
    /// Use this blocksize unless it is not a power of 2, in which case round up to the next power
    /// of two (minimum 512).
    Roughly(u32),
    /// Use this blocksize only if it is a power of 2 and >= 512. Any other value will result in
    /// failure when creating the database.
    Exactly(u32),
}

/// Options for opening or creating a database, in the style of [`std::fs::OpenOptions`].
///
/// By default a database is opened read-only. Use [`write`](OpenOptions::write) to open it for
/// reading and writing, and [`create`](OpenOptions::create) to create it if needed. Options
/// marked "new databases" are stored in the database when it is created and are ignored when
/// opening an existing one, whose format is detected.
///
/// # Example
/// ```
/// # fn main() -> Result<(), String> {
/// #     || -> gdbm_native::Result<()> {
/// # use gdbm_native::OpenOptions;
/// // Open a database in read-only mode.
/// let db = OpenOptions::new().open("my-data")?;
///
/// // Open a database for read-write access.
/// let mut db = OpenOptions::new().write(true).open("my-data")?;
///
/// // Open a database for read-write access, creating it if needed.
/// let mut db = OpenOptions::new().create(true).open("my-data")?;
///
/// // Create a temporary database.
/// let mut db = OpenOptions::new().tempfile()?;
/// #         Ok(())
/// #     }().or_else(|_| Ok(()))
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct OpenOptions {
    pub(crate) write: bool,
    pub(crate) create: bool,
    pub(crate) sync: bool,
    pub(crate) lock: bool,
    pub(crate) lock_wait: Option<std::time::Duration>,
    pub(crate) mode: Option<u32>,
    pub(crate) cachesize: Option<usize>,
    pub(crate) char_sign: Option<CharSign>,
    pub(crate) numsync: bool,
    pub(crate) block_size: BlockSize,
    pub(crate) layout: Layout,
    pub(crate) endian: Endian,
}

// Whether path still names the open file f, where the platform can tell.
pub(crate) fn is_file_at(f: &std::fs::File, path: &std::path::Path) -> Result<bool> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let opened = f.metadata()?;
        match std::fs::metadata(path) {
            Ok(named) => Ok((named.dev(), named.ino()) == (opened.dev(), opened.ino())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(Error::Io(e)),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (f, path);
        Ok(true)
    }
}

impl Default for OpenOptions {
    fn default() -> Self {
        Self {
            write: false,
            create: false,
            sync: false,
            lock: true,
            lock_wait: None,
            mode: None,
            cachesize: None,
            char_sign: None,
            numsync: true,
            block_size: BlockSize::default(),
            layout: Layout::default(),
            endian: Endian::default(),
        }
    }
}

impl OpenOptions {
    /// Default options: open an existing database read-only.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Open the database for writing as well as reading.
    pub fn write(&mut self, write: bool) -> &mut Self {
        self.write = write;
        self
    }

    /// Create the database if the file does not exist or is empty. Implies
    /// [`write`](OpenOptions::write). As with any open, an existing file that is not a valid
    /// database results in an error and is left untouched.
    pub fn create(&mut self, create: bool) -> &mut Self {
        self.create = create;
        self
    }

    /// Sync mode (default `false`) flushes data to disk after every database update. It improves
    /// the chances of surviving a system crash, at the expense of performance. See
    /// [`Gdbm::set_sync`](crate::Gdbm::set_sync).
    pub fn sync(&mut self, sync: bool) -> &mut Self {
        self.sync = sync;
        self
    }

    /// Whether to lock the database file (default `true`). Like C GDBM, a database opened for
    /// reading takes a shared lock and one opened for writing takes an exclusive lock, so many
    /// readers or one writer may use the database at a time. Opening fails with
    /// [`Error::Locked`] rather than waiting if the lock is not available.
    pub fn lock(&mut self, lock: bool) -> &mut Self {
        self.lock = lock;
        self
    }

    /// If the lock is not available, keep trying for up to `timeout` before failing with
    /// [`Error::Locked`], like C GDBM's `GDBM_LOCKWAIT_RETRY`. By default opening fails at once.
    pub fn lock_wait(&mut self, timeout: std::time::Duration) -> &mut Self {
        self.lock_wait = Some(timeout);
        self
    }

    /// New database files: their Unix permission bits (default `0o666`, less the umask), like
    /// the mode argument of C GDBM's `gdbm_open`. Ignored on other platforms.
    pub fn mode(&mut self, mode: u32) -> &mut Self {
        self.mode = Some(mode);
        self
    }

    /// Size in bytes of the in-memory bucket cache (default
    /// [`DEFAULT_CACHESIZE`](crate::DEFAULT_CACHESIZE)).
    pub fn cachesize(&mut self, cachesize: usize) -> &mut Self {
        self.cachesize = Some(cachesize);
        self
    }

    /// Hash keys with `char_sign` instead of detecting it; see [`CharSign`](crate::CharSign).
    pub fn char_sign(&mut self, char_sign: CharSign) -> &mut Self {
        self.char_sign = Some(char_sign);
        self
    }

    /// New databases: whether to give them a numsync header (default `true`). For information on
    /// numsync see <https://www.gnu.org.ua/software/gdbm/manual/Numsync.html>.
    pub fn numsync(&mut self, numsync: bool) -> &mut Self {
        self.numsync = numsync;
        self
    }

    /// New databases: their [`BlockSize`].
    pub fn block_size(&mut self, block_size: BlockSize) -> &mut Self {
        self.block_size = block_size;
        self
    }

    /// New databases: their [`Layout`](crate::Layout) (default `Layout::Off64Align8`). Use this to
    /// create databases for use by C GDBM on another platform.
    pub fn layout(&mut self, layout: Layout) -> &mut Self {
        self.layout = layout;
        self
    }

    /// New databases: their byte order (default `Endian::Little`).
    pub fn endian(&mut self, endian: Endian) -> &mut Self {
        self.endian = endian;
        self
    }

    // Lock f, shared or exclusive, unless locking is disabled. Waits for the lock until
    // `deadline`, if there is one.
    fn lock_file(
        &self,
        f: &std::fs::File,
        exclusive: bool,
        deadline: Option<std::time::Instant>,
    ) -> Result<()> {
        if !self.lock {
            return Ok(());
        }

        loop {
            let result = if exclusive {
                f.try_lock()
            } else {
                f.try_lock_shared()
            };
            match result {
                Ok(()) => return Ok(()),
                Err(std::fs::TryLockError::Error(e)) => return Err(Error::Io(e)),
                Err(std::fs::TryLockError::WouldBlock) => {
                    let now = std::time::Instant::now();
                    match deadline {
                        Some(deadline) if now < deadline => std::thread::sleep(
                            (deadline - now).min(std::time::Duration::from_millis(10)),
                        ),
                        _ => return Err(Error::Locked),
                    }
                }
            }
        }
    }

    // Open the database file with `open` and lock it, shared or exclusive.
    //
    // compact() and recover() replace the database file by renaming a new one over it, so the
    // file opened may no longer be the database by the time its lock is granted (the lock is
    // released when the replaced file is closed). Open again until the locked file is the one
    // the database's path names, which `is_current` tells.
    //
    // Both are bounded. The lock_wait timeout covers all the attempts together. And after
    // REOPEN_LIMIT attempts the file last opened and locked is used regardless: a filesystem
    // that does not report stable file identities (some FUSE and network filesystems) never
    // passes `is_current`, and its databases must still open, as they did before this check.
    pub(crate) fn open_locked(
        &self,
        exclusive: bool,
        mut open: impl FnMut() -> std::io::Result<std::fs::File>,
        is_current: impl Fn(&std::fs::File) -> Result<bool>,
    ) -> Result<std::fs::File> {
        const REOPEN_LIMIT: usize = 8;

        let deadline = self.lock_wait.map(|wait| std::time::Instant::now() + wait);
        let mut attempt = 1;
        loop {
            let f = open()?;
            self.lock_file(&f, exclusive, deadline)?;
            if !self.lock || attempt >= REOPEN_LIMIT || is_current(&f)? {
                return Ok(f);
            }
            attempt += 1;
        }
    }

    /// Open the database at `path` with these options.
    ///
    /// # Errors
    /// Fails if the file cannot be opened, locked or created, or is not a valid GDBM database.
    pub fn open<P: AsRef<std::path::Path>>(&self, path: P) -> Result<Gdbm> {
        let writable = self.write || self.create;
        let mut options = std::fs::OpenOptions::new();
        options
            .read(true)
            .write(writable)
            .create(self.create)
            .truncate(false);
        #[cfg(unix)]
        if let Some(mode) = self.mode {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(mode);
        }
        let f = self.open_locked(
            writable,
            || options.open(&path),
            |f| is_file_at(f, path.as_ref()),
        )?;

        let mut db = if self.create && f.metadata()?.len() == 0 {
            Gdbm::create(f, self, false)
        } else {
            Gdbm::open(f, self, writable)
        }?;
        db.path = Some(path.as_ref().to_path_buf());
        db.location = std::path::absolute(path.as_ref()).ok();
        db.locked = self.lock;
        Ok(db)
    }

    /// Create a temporary database.
    ///
    /// The database file is created using `tempfile::tempfile` and therefore is never visible in
    /// the filesystem, and is deleted when the `Gdbm` struct is dropped/closed. This is useful for
    /// creating a key-value dataset that is too large to fit in system memory, but is not required
    /// to be opened again.
    ///
    /// # Errors
    /// Fails if the temporary file cannot be created.
    ///
    /// # Example
    /// ```
    /// # fn main() -> Result<(), String> {
    /// #     || -> gdbm_native::Result<()> {
    /// let db = gdbm_native::OpenOptions::new()
    ///     .cachesize(100 * 1024)
    ///     .tempfile()?;
    /// #         Ok(())
    /// #     }().map_err(|e| e.to_string())
    /// # }
    /// ```
    pub fn tempfile(&self) -> Result<Gdbm> {
        // nothing can open the file after a crash, so its metadata need not be kept current
        Gdbm::create(tempfile::tempfile()?, self, true)
    }
}
