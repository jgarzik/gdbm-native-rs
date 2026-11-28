# gdbm-native

Pure-Rust GDBM; on-disk compatible with GNU GDBM 1.23 (C).

## Rules
- Pre-1.0 (0.9.0), no external users: change API freely, no compat shims. Keep `~/repo/gdbmtool-rs` (sole consumer; crates.io dep `gdbm-native = "0.9"`, `diagnostic` feature) building: a plain build there does not see local changes, so check a scratch copy with `--config 'patch.crates-io.gdbm-native.path="..."'`. History is git; no changelog file.
- Never push, never open PRs, never install anything or touch the Rust toolchain (`rustup`, `cross`): ask the user.
- On-disk behaviour must match C GDBM. Port from C source (`src/falloc.c`, `avail.c`, `findkey.c`, `gdbmopen.c`), not memory; verify with real libgdbm.
- File/dump contents are untrusted: checked/saturating math, validate before use, never allocate a claimed length.

## Commands
- Test: `cargo test --all-features`
- Lint (CI uses -D warnings): `cargo fmt --check && cargo clippy --all-targets --all-features -- -D warnings`
- C interop: `tests/interop/run.sh` (needs libgdbm + headers; `GDBM_PREFIX=...` if nonstandard; `REQUIRE_GDBM=1` fails instead of skipping).
- CI (`.github/workflows/TestingCI.yml`; PRs + pushes to main): test on linux x86_64/aarch64, macOS aarch64, Windows x86_64 (C interop on all but Windows); lint (fmt, clippy with and without features, rustdoc `-D warnings`); cargo-deny (`deny.toml`); fuzz smoke (`fuzz/`, nightly); MSRV = `rust-version` in Cargo.toml (1.89: edition 2024, `File::try_lock`). No 32-bit or big-endian host runs the tests: those formats are covered by the `tests/data` fixtures only. Local MSRV: `cargo +1.89 test` (installed). Local Windows: `CARGO_TARGET_X86_64_PC_WINDOWS_GNU_RUNNER=wine cargo test --target x86_64-pc-windows-gnu --all-features` (scratch `WINEPREFIX`; wine does not enforce Windows' mandatory file locks).
- `.gitattributes` is `* -text`: fixtures are byte-exact, never let Git convert line endings.
- Docs: `#![warn(missing_docs)]`; every public `Result` fn has `# Errors`; crate guide in `lib.rs` header.

## Map
- `lib.rs`: one `Gdbm` (runtime RO/RW: `read_write: Option<WriteMode>`, writes `check_writable()` → `Error::ReadOnly`), alloc/free (port of `falloc.c`), iteration, import/export. Reads take `&self`: cache in `RefCell`, access buckets only via `with_bucket(dir, |b| ..)` (never hold a borrow across loads); write paths use `bucket_cache.get_mut()`.
- `options.rs`: `std::fs`-style `OpenOptions` (`&mut self` setters, `create` implies write). `dump.rs`: `BinDumpFormat`, `ImportMode`, `DumpInfo`. `bytes.rs`: public `ToBytesRef`/`FromBytes` (no int/bool encodings). `header/dir/bucket/avail.rs`: on-disk structs.
- `check.rs` (test only): `check_space()` asserts no overlapping extents and file size == `next_block`; churn and corruption tests.
- `tests/data/<platform>/`: C GDBM-written `mixed` db (+numsync), C binary/ASCII dumps, `manifest.json` (char sign, sizeof long, off_t, align, endian) per platform; expected records `tests/data/mixed.json` (hex). Regenerate: `tests/testgen/gen-platforms.sh [PLATFORM...]` (Docker+QEMU, Debian 13; `*-off32` build GDBM 1.26 with 32-bit off_t). Tested by `tests/platforms.rs`.
- `tests/data/{basic,empty,hash,avail}.*`: legacy fixtures (`tests/testgen/gen-legacy.sh`, `Dockerfile.legacy`). Generator: `tests/testgen/testgen.cc`.
- Work from repo root; scripts take paths, never `cd` first.

## Gotchas
- Key hash depends on C `char` signedness (`CharSign`: Signed = x86/MIPS/macOS, Unsigned = Linux ARM/PPC/RISC-V/s390x). Auto-detected lazily (`Gdbm::hash` → `detect_char_sign`) on first key with a byte >= 0x80; ASCII keys hash identically; fallback Signed.
- Avail stack block size is C's `(sz*elem)/2 + sizeof(avail_block)`, which includes one elem: `AvailBlock::stack_block_size`. `sz` is the header table size when pushed, recorded in the block; it differs from the header's after numsync conversion. C sizes blocks by the current header (misreads them after `gdbm_convert`); we size by the block (`read_stack_block`) and `set_numsync` rebuilds the stack at the new size.
- Free space may lie past EOF up to `next_block`; validate against `next_block`. `sync` extends the file to `next_block`; buckets are padded to `bucket_sz` (C sets it to `block_size`). A new db is C's 4 blocks (header, dir, bucket, free block in that bucket's avail), byte-identical to C's (`tests/data/empty.db.*`).
- Layout (struct alignment) and byte order are detected on open (`Header::from_reader` → `detect_format`): magic gives endian + offset size; alignment from avail capacity + bucket_elems. Public `Layout {Off32, Off64Align4, Off64Align8}`; internal `ser::Format` (offset, alignment, endian).
- `Layout::Off32` files are capped at 2 GiB (C's signed 32-bit `off_t`).
- Binary dump length = C `long` holding BE32 length, host byte order: `BinDumpFormat {Long32, Long64Le, Long64Be}`; import detects from first length field. ASCII dumps: write an empty line after `#:len=0` (C gdbm_load 1.23–1.26 cannot load C gdbm_dump's line-less form); read both. C < 1.24 cannot binary export/import empty values.
- Mutations set `WriteState::Inconsistent`; an error leaves the db refusing reads and writes until `recover()`. Each public update ends with `end_update()` (C `_gdbm_end_update`): dirty buckets/dir/header written, no fsync, state `Dirty`; `sync()` bumps numsync + fsyncs → `Clean`. `WriteMode.batch` (pathless temp dbs, compact/recover's rebuild) defers the writes to `sync()`. `recover()` on an Inconsistent handle first `reload()`s header/dir from the file and drops the cache (memory is half-updated), unless `WriteMode.unwritten` (`write_dirty()` failed: memory whole, file not) or batch.
- Open with `next_block < file size` (interrupted update) succeeds, read-only too, with `needs_recovery()` (C `GDBM_NEED_RECOVERY`). While `needs_recovery()` (that, or a failed write on this handle) every public read and write → `Error::Inconsistent` via `check_consistent()` (C `GDBM_ASSERT_CONSISTENCY`); iterators yield one `Err`. Only `recover()`, `verify()`, getters and `show_*` work.
- `compact`/`recover` (`new_like` → `replace_with`): rebuild into `<name>.XXXXXX` beside the db, fsync, copy mode/owner/lock, rename over it and swap the handle (C `_gdbm_finish_transfer`); ACLs/xattrs/SELinux labels are not copied (same as C, documented). Rename target = `rename_target()`: open-time absolute path (`location`; `path` stays as given), canonicalized, and still the open file (dev/ino; re-checked before the rename). Fallback to in-place copy + fsync: pathless db, file moved/replaced since open, unwritable directory, owner/mode/lock cannot be kept, rename fails, locked db on non-Unix. `OpenOptions::open` re-opens until the file it locked is still the one at the path (dev/ino), so an open that waited across the rename does not use the orphaned file (`open_locked`: at most 8 attempts, `lock_wait` spans them all).
