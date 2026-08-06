use crate::ArchiveCursor;
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use thiserror::Error;

const MAX_CURSOR_BYTES: usize = 256;
const TEMP_ATTEMPTS: u64 = 128;
static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// Failure to load, validate, or durably replace an archive cursor.
#[derive(Debug, Error)]
pub enum CursorError {
    #[error("cursor path {0:?} has no filename")]
    InvalidPath(PathBuf),
    #[error("cursor {path:?} exceeds the {max_bytes}-byte limit")]
    Oversized { path: PathBuf, max_bytes: usize },
    #[error("cursor {path:?} is malformed: {source}")]
    Malformed {
        path: PathBuf,
        #[source]
        source: serde_json::Error,
    },
    #[error("cursor {path:?} is valid JSON but not in canonical cursor encoding")]
    NonCanonical { path: PathBuf },
    #[error("cursor {path:?} is invalid: {reason}")]
    Invalid { path: PathBuf, reason: String },
    #[error("could not allocate a temporary cursor beside {0:?}")]
    TempExhausted(PathBuf),
    #[error("could not serialize cursor: {0}")]
    Serialize(#[from] serde_json::Error),
    #[error("could not {operation} {path:?}: {source}")]
    Io {
        operation: &'static str,
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

/// A single durable archive-consumption cursor.
///
/// The on-disk representation is canonical compact JSON followed by exactly one
/// newline. [`load`](Self::load) rejects noncanonical, malformed, oversized, or
/// semantically invalid files rather than guessing a recovery position.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CursorStore {
    path: PathBuf,
}

impl CursorStore {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    /// Load the durable cursor, returning `default` only when the file is absent.
    ///
    /// The fallback receives the same semantic validation as a stored cursor.
    /// Any existing but unreadable or invalid file is an error. This distinction
    /// prevents corruption from silently replaying or skipping journal input.
    pub fn load(&self, default: ArchiveCursor) -> Result<ArchiveCursor, CursorError> {
        validate_cursor(default).map_err(|reason| CursorError::Invalid {
            path: self.path.clone(),
            reason,
        })?;
        let file = match File::open(&self.path) {
            Ok(file) => file,
            Err(source) if source.kind() == io::ErrorKind::NotFound => return Ok(default),
            Err(source) => return Err(self.io_error("open", self.path.clone(), source)),
        };
        let mut bytes = Vec::with_capacity(MAX_CURSOR_BYTES + 1);
        file.take((MAX_CURSOR_BYTES + 1) as u64)
            .read_to_end(&mut bytes)
            .map_err(|source| self.io_error("read", self.path.clone(), source))?;
        if bytes.len() > MAX_CURSOR_BYTES {
            return Err(CursorError::Oversized {
                path: self.path.clone(),
                max_bytes: MAX_CURSOR_BYTES,
            });
        }

        let cursor: ArchiveCursor =
            serde_json::from_slice(&bytes).map_err(|source| CursorError::Malformed {
                path: self.path.clone(),
                source,
            })?;
        validate_cursor(cursor).map_err(|reason| CursorError::Invalid {
            path: self.path.clone(),
            reason,
        })?;
        let canonical = canonical_bytes(&cursor)?;
        if bytes != canonical {
            return Err(CursorError::NonCanonical {
                path: self.path.clone(),
            });
        }
        Ok(cursor)
    }

    /// Atomically and durably replace the stored cursor.
    ///
    /// If the final directory does not exist, each missing directory is created
    /// from the top down, then both the new directory and its parent are
    /// `sync_all`ed before cursor publication. The complete canonical record is
    /// written to a unique temporary file in the cursor's final directory,
    /// flushed, and `sync_all`ed. It is then atomically renamed over the old
    /// cursor and the parent directory is `sync_all`ed before success is
    /// returned. Callers must invoke this only after all Parquet parts covered by
    /// `cursor` have received the same durable publication sequence.
    pub fn commit(&self, cursor: &ArchiveCursor) -> Result<(), CursorError> {
        validate_cursor(*cursor).map_err(|reason| CursorError::Invalid {
            path: self.path.clone(),
            reason,
        })?;
        let bytes = canonical_bytes(cursor)?;
        let parent = effective_parent(&self.path);
        self.create_parent_durably(parent)?;
        let filename = self
            .path
            .file_name()
            .ok_or_else(|| CursorError::InvalidPath(self.path.clone()))?;

        let (temp_path, mut temp_file) = self.create_temp(parent, filename)?;
        let write_result = (|| {
            temp_file.write_all(&bytes).map_err(|source| {
                self.io_error("write temporary cursor", temp_path.clone(), source)
            })?;
            temp_file.flush().map_err(|source| {
                self.io_error("flush temporary cursor", temp_path.clone(), source)
            })?;
            temp_file.sync_all().map_err(|source| {
                self.io_error("sync temporary cursor", temp_path.clone(), source)
            })?;
            drop(temp_file);
            fs::rename(&temp_path, &self.path).map_err(|source| {
                self.io_error("rename temporary cursor", temp_path.clone(), source)
            })?;
            File::open(parent)
                .and_then(|directory| directory.sync_all())
                .map_err(|source| {
                    self.io_error("sync cursor parent directory", parent.to_owned(), source)
                })?;
            Ok(())
        })();
        if write_result.is_err() {
            let _ = fs::remove_file(&temp_path);
        }
        write_result
    }

    fn create_parent_durably(&self, directory: &Path) -> Result<(), CursorError> {
        match fs::metadata(directory) {
            Ok(metadata) if metadata.is_dir() => return Ok(()),
            Ok(_) => {
                return Err(self.io_error(
                    "create parent directory",
                    directory.to_owned(),
                    io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        "path exists and is not a directory",
                    ),
                ));
            }
            Err(source) if source.kind() == io::ErrorKind::NotFound => {}
            Err(source) => {
                return Err(self.io_error(
                    "inspect parent directory",
                    directory.to_owned(),
                    source,
                ));
            }
        }

        let parent = effective_parent(directory);
        self.create_parent_durably(parent)?;
        match fs::create_dir(directory) {
            Ok(()) => {}
            Err(source) if source.kind() == io::ErrorKind::AlreadyExists => {
                if !fs::metadata(directory)
                    .map_err(|source| {
                        self.io_error("inspect parent directory", directory.to_owned(), source)
                    })?
                    .is_dir()
                {
                    return Err(self.io_error(
                        "create parent directory",
                        directory.to_owned(),
                        source,
                    ));
                }
            }
            Err(source) => {
                return Err(self.io_error("create parent directory", directory.to_owned(), source));
            }
        }
        File::open(directory)
            .and_then(|new_directory| new_directory.sync_all())
            .map_err(|source| {
                self.io_error("sync new cursor directory", directory.to_owned(), source)
            })?;
        File::open(parent)
            .and_then(|parent_directory| parent_directory.sync_all())
            .map_err(|source| {
                self.io_error(
                    "sync new cursor directory parent",
                    parent.to_owned(),
                    source,
                )
            })
    }

    fn create_temp(
        &self,
        parent: &Path,
        filename: &std::ffi::OsStr,
    ) -> Result<(PathBuf, File), CursorError> {
        for _ in 0..TEMP_ATTEMPTS {
            let sequence = TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
            let mut temp_name = OsString::from(".");
            temp_name.push(filename);
            temp_name.push(format!(".tmp-{}-{sequence}", std::process::id()));
            let temp_path = parent.join(temp_name);
            match OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temp_path)
            {
                Ok(file) => return Ok((temp_path, file)),
                Err(source) if source.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(source) => {
                    return Err(self.io_error("create temporary cursor", temp_path, source));
                }
            }
        }
        Err(CursorError::TempExhausted(self.path.clone()))
    }

    fn io_error(&self, operation: &'static str, path: PathBuf, source: io::Error) -> CursorError {
        CursorError::Io {
            operation,
            path,
            source,
        }
    }
}

fn canonical_bytes(cursor: &ArchiveCursor) -> Result<Vec<u8>, CursorError> {
    let mut bytes = serde_json::to_vec(cursor)?;
    bytes.push(b'\n');
    Ok(bytes)
}

fn validate_cursor(cursor: ArchiveCursor) -> Result<(), String> {
    match cursor.day {
        Some(_) => Ok(()),
        None if cursor.offset == 0 => Ok(()),
        None => Err("a cursor without a day must have offset zero".to_owned()),
    }
}

fn effective_parent(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

#[cfg(test)]
mod tests {
    use super::{CursorError, CursorStore, MAX_CURSOR_BYTES};
    use crate::ArchiveCursor;
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

    struct TestDir(PathBuf);

    impl TestDir {
        fn new() -> Self {
            let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "feed-parquet-cursor-test-{}-{sequence}",
                std::process::id()
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }

        fn join(&self, path: impl AsRef<Path>) -> PathBuf {
            self.0.join(path)
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn cursor(day: u32, offset: u64) -> ArchiveCursor {
        ArchiveCursor {
            day: Some(day),
            offset,
        }
    }

    #[test]
    fn missing_cursor_returns_the_callers_default() {
        let directory = TestDir::new();
        let default = cursor(2026_08_05, 71);
        assert_eq!(
            CursorStore::new(directory.join("missing.json"))
                .load(default)
                .unwrap(),
            default
        );
    }

    #[test]
    fn missing_cursor_rejects_an_invalid_callers_default() {
        let directory = TestDir::new();
        let invalid_default = ArchiveCursor {
            day: None,
            offset: 71,
        };

        assert!(matches!(
            CursorStore::new(directory.join("missing.json")).load(invalid_default),
            Err(CursorError::Invalid { .. })
        ));
    }

    #[test]
    fn valid_canonical_cursor_loads() {
        let directory = TestDir::new();
        let path = directory.join("cursor.json");
        fs::write(&path, b"{\"day\":20260805,\"offset\":71}\n").unwrap();
        assert_eq!(
            CursorStore::new(path)
                .load(ArchiveCursor::default())
                .unwrap(),
            cursor(2026_08_05, 71)
        );
    }

    #[test]
    fn zero_segment_identifies_an_undated_journal() {
        let directory = TestDir::new();
        let path = directory.join("cursor.json");
        let store = CursorStore::new(path);
        store.commit(&cursor(0, 71)).unwrap();
        assert_eq!(store.load(ArchiveCursor::default()).unwrap(), cursor(0, 71));
    }

    #[test]
    fn malformed_cursor_fails_closed() {
        let directory = TestDir::new();
        let path = directory.join("cursor.json");
        fs::write(&path, b"{not-json}\n").unwrap();
        assert!(matches!(
            CursorStore::new(path).load(ArchiveCursor::default()),
            Err(CursorError::Malformed { .. })
        ));
    }

    #[test]
    fn oversized_cursor_fails_closed() {
        let directory = TestDir::new();
        let path = directory.join("cursor.json");
        fs::write(&path, vec![b'x'; MAX_CURSOR_BYTES + 1]).unwrap();
        assert!(matches!(
            CursorStore::new(path).load(ArchiveCursor::default()),
            Err(CursorError::Oversized { .. })
        ));
    }

    #[test]
    fn noncanonical_cursor_fails_closed() {
        let directory = TestDir::new();
        let path = directory.join("cursor.json");
        fs::write(&path, b"{ \"day\": 20260805, \"offset\": 71 }\n").unwrap();
        assert!(matches!(
            CursorStore::new(path).load(ArchiveCursor::default()),
            Err(CursorError::NonCanonical { .. })
        ));
    }

    #[test]
    fn commit_creates_nested_parent_directories_durably() {
        let directory = TestDir::new();
        let parent = directory.join("new/first/second");
        let path = parent.join("cursor.json");
        let store = CursorStore::new(&path);
        let committed = cursor(2026_08_05, 71);

        store.commit(&committed).unwrap();

        assert!(parent.is_dir());
        assert_eq!(store.load(ArchiveCursor::default()).unwrap(), committed);
        assert_eq!(
            fs::read(path).unwrap(),
            b"{\"day\":20260805,\"offset\":71}\n"
        );
    }

    #[test]
    fn commit_atomically_replaces_the_existing_cursor() {
        let directory = TestDir::new();
        let path = directory.join("cursor.json");
        let store = CursorStore::new(&path);
        store.commit(&cursor(2026_08_05, 71)).unwrap();
        store.commit(&cursor(2026_08_06, 19)).unwrap();

        assert_eq!(
            store.load(ArchiveCursor::default()).unwrap(),
            cursor(2026_08_06, 19)
        );
        assert_eq!(
            fs::read(&path).unwrap(),
            b"{\"day\":20260806,\"offset\":19}\n"
        );
        assert_eq!(fs::read_dir(&directory.0).unwrap().count(), 1);
    }
}
