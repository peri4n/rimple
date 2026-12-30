use std::{
    path::PathBuf,
    sync::{Arc, Mutex, MutexGuard},
};

use log::{debug, trace};

use crate::{
    file::{FileManager, Page, PageId},
    log::{Lsn, iterator::LogIterator},
};

/// Errors returned by the [`LogManager`].
#[derive(Debug, thiserror::Error)]
pub enum LogError {
    /// The record does not fit on an empty log page.
    #[error("Log record of {size} bytes is too large (maximum {max})")]
    RecordTooLarge {
        /// The size of the rejected record.
        size: usize,
        /// The largest record that fits on a log page.
        max: usize,
    },
}

/// Manages the write-ahead log file.
///
/// The `LogManager` appends log records to a single log file and hands out
/// a log sequence number (LSN) for each record. Records are opaque byte
/// slices; the log manager does not interpret them.
///
/// # Features
///
/// - **Append-only log**: Records are appended to the last page of the log file
/// - **Buffered writes**: The current page is kept in memory and only written
///   to disk when it is full or when [`flush`](Self::flush) is called
/// - **Reverse iteration**: [`records`](Self::records) returns the records newest first,
///   which is the order rollback and recovery need. It flushes first, so it
///   also sees records that were only in memory
/// - **Thread safety**: All mutable state lives behind an internal lock, so the
///   log manager is shared as a plain `Arc<LogManager>` and callers never lock it
///
/// # Log Page Format
///
/// Every page of the log file starts with a 4-byte big-endian `boundary`: the
/// offset of the most recently written record. Records are filled in from the
/// end of the page towards the front, so the newest record is always the one
/// at `boundary`. Each record is stored as a length-prefixed byte array (see
/// [`Page`]).
///
/// ```text
/// 0          4            boundary                                           page_size
/// │          │            │                                                  │
/// ▼          ▼            ▼                                                  ▼
/// ┌──────────┬────────────┬────────────────┬────────────────┬────────────────┐
/// │ boundary │ free space │ len │ record 3 │ len │ record 2 │ len │ record 1 │
/// └──────────┴────────────┴────────────────┴────────────────┴────────────────┘
///  ╰─ i32 ──╯              ╰─── newest ───╯                  ╰─── oldest ───╯
/// ```
///
/// An empty page has `boundary == page_size`. A page is full when the next
/// record would overlap the `boundary` field. The page is then written to
/// disk and a new page is appended to the log file with a single write.
///
/// A `boundary` of 0 also counts as an empty page. That way a page that is
/// still all zeros, for example after a crash right after it was allocated,
/// is a valid empty page rather than a damaged one. Any other value outside
/// `4..=page_size` means the page is damaged.
///
/// # Log File Layout
///
/// ```text
///           ┌─────────┬─────────┬─────────┐
/// log file  │ block 0 │ block 1 │ block 2 │  ◀── current page (also kept in memory)
///           └─────────┴─────────┴─────────┘
/// append    ──────────────────────────────▶   new records go to the last block
/// records   ◀──────────────────────────────   newest record first
/// ```
///
/// # Log Sequence Numbers
///
/// LSNs are counted in memory. They start at 1 for each `LogManager` instance
/// and are not stored in the log file.
///
/// # Limitations
///
/// - A record must fit into one page, so it can be at most `page_size - 8`
///   bytes long. This is not checked.
///
/// # Examples
///
/// ```
/// # use std::sync::Arc;
/// # use rimple::file::FileManager;
/// # use rimple::log::manager::LogManager;
/// # let dir = tempfile::tempdir().unwrap();
/// let file_manager = Arc::new(FileManager::new(dir.path(), 4096).unwrap());
/// let log = LogManager::new(file_manager, dir.path().join("simpledb.log")).unwrap();
///
/// log.append(b"first").unwrap();
/// let lsn = log.append(b"second").unwrap();
/// log.flush(lsn).unwrap();
///
/// let records: Vec<Vec<u8>> = log.records().unwrap().collect();
/// assert_eq!(records, vec![b"second".to_vec(), b"first".to_vec()]);
/// ```
pub struct LogManager {
    file_manager: Arc<FileManager>,
    log_file: PathBuf,
    state: Mutex<LogState>,
}

/// The mutable part of the log manager, guarded by `LogManager::state`.
struct LogState {
    /// In-memory copy of the last page of the log file.
    log_page: Page,

    /// The identifier of the page `log_page` belongs to.
    current_page: PageId,

    /// The LSN of the most recently appended record, or 0 before the first.
    latest_lsn: Lsn,

    /// The value of `latest_lsn` when `log_page` was last written to disk.
    latest_saved_lsn: Lsn,
}

impl LogManager {
    /// Creates a log manager for the specified log file.
    ///
    /// If the log file is empty or does not exist, a first empty page is
    /// appended to it. Otherwise the last page of the file is loaded and new
    /// records continue after the existing ones.
    ///
    /// # Arguments
    ///
    /// * `file_manager` - The file manager used for all I/O on the log file
    /// * `log_file` - Path to the log file
    ///
    /// # Returns
    ///
    /// Returns a new `LogManager` instance on success.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the log file cannot be opened, read or extended.
    pub fn new(
        file_manager: Arc<FileManager>,
        log_file: impl Into<PathBuf>,
    ) -> anyhow::Result<Self> {
        debug!("Start to initialize log manager");
        let log_file = log_file.into();
        let log_size = file_manager.size(log_file.as_path())?;

        let (current_page, log_page) = if log_size == 0 {
            trace!(
                "Log file at {} is empty. Allocating page.",
                log_file.display()
            );
            let log_page = empty_log_page(file_manager.page_size())?;
            let blk = file_manager.append_page_with(log_file.as_path(), &log_page)?;
            (blk, log_page)
        } else {
            trace!("Log file at {} already exists.", log_file.display());
            let blk = PageId::new(log_file.clone(), log_size - 1);
            let mut log_page = Page::with_size(file_manager.page_size());
            file_manager.read(&blk, &mut log_page)?;
            (blk, log_page)
        };

        debug!("Log manager initialization done");
        Ok(Self {
            file_manager,
            log_file,
            state: Mutex::new(LogState {
                log_page,
                current_page,
                latest_lsn: Lsn::new(0),
                latest_saved_lsn: Lsn::new(0),
            }),
        })
    }

    /// Appends a record to the log.
    ///
    /// The record is only written to the in-memory log page. It reaches the
    /// disk when the page is full or when [`flush`](Self::flush) is called.
    ///
    /// # Arguments
    ///
    /// * `record` - The record bytes to append (at most `page_size - 8` bytes)
    ///
    /// # Returns
    ///
    /// Returns the LSN assigned to the record.
    ///
    /// # Errors
    ///
    /// Returns [`LogError::RecordTooLarge`] if the record does not fit on an
    /// empty log page; the log is left unchanged. Returns an I/O error if the
    /// current page is full and cannot be written, or if a new page cannot be
    /// appended to the log file. Also returns an error if the internal lock is
    /// poisoned.
    pub fn append(&self, record: &[u8]) -> anyhow::Result<Lsn> {
        let max = self
            .file_manager
            .page_size()
            .saturating_sub(BOUNDARY_SIZE + std::mem::size_of::<i32>());
        if record.len() > max {
            return Err(LogError::RecordTooLarge {
                size: record.len(),
                max,
            }
            .into());
        }

        let mut state = self.lock_state()?;
        let mut boundary = read_boundary(&state.log_page)?;

        let record_size = record.len();
        let bytes_needed = record_size + std::mem::size_of::<i32>();

        if boundary < BOUNDARY_SIZE + bytes_needed {
            // Not enough space for the record and its size
            self.flush_internal(&mut state)?;
            self.start_new_page(&mut state)?;
            boundary = read_boundary(&state.log_page)?;
        }

        let rec_pos = boundary - bytes_needed;
        state.log_page.set_bytes(rec_pos, record)?;
        state.log_page.set_offset(0, rec_pos)?;
        state.latest_lsn = state.latest_lsn.next();
        Ok(state.latest_lsn)
    }

    /// Makes sure the record with the specified LSN is on disk.
    ///
    /// Writes the current log page to disk, unless `lsn` is older than the
    /// LSN that was current at the last write.
    ///
    /// # Arguments
    ///
    /// * `lsn` - The LSN of the record that must be durable
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the log page cannot be written, or an error if
    /// the internal lock is poisoned.
    pub fn flush(&self, lsn: Lsn) -> anyhow::Result<()> {
        let mut state = self.lock_state()?;
        if lsn >= state.latest_saved_lsn {
            return self.flush_internal(&mut state);
        }
        Ok(())
    }

    /// Returns an iterator over all log records, newest first.
    ///
    /// The iterator reads pages from disk. To make sure it sees every record
    /// appended so far, the current log page is written to disk first if it
    /// holds records that have not been flushed yet.
    ///
    /// The internal lock is only held while the iterator is created, not
    /// while it is consumed. Records appended by other threads after this
    /// call returns may or may not be seen.
    ///
    /// # Returns
    ///
    /// Returns a [`LogIterator`] that starts at the most recently appended record.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the current log page cannot be written or
    /// read, or an error if the internal lock is poisoned.
    pub fn records(&self) -> anyhow::Result<LogIterator> {
        let mut state = self.lock_state()?;
        if state.latest_lsn != state.latest_saved_lsn {
            self.flush_internal(&mut state)?;
        }
        LogIterator::new(self.file_manager.clone(), state.current_page.clone())
    }

    /// Acquires the lock on the mutable state.
    fn lock_state(&self) -> anyhow::Result<MutexGuard<'_, LogState>> {
        self.state
            .lock()
            .map_err(|e| anyhow::anyhow!("Failed to acquire log manager lock: {e}"))
    }

    /// Writes the current log page to disk and records the LSN it covers.
    fn flush_internal(&self, state: &mut LogState) -> anyhow::Result<()> {
        self.file_manager
            .write(&state.current_page, &state.log_page)?;
        state.latest_saved_lsn = state.latest_lsn;
        Ok(())
    }

    /// Appends an empty log page to the log file and makes it the current page.
    ///
    /// The page is written with a single write, and the state is only
    /// changed once that write has succeeded. If it fails, the current page
    /// and its in-memory copy stay as they were.
    fn start_new_page(&self, state: &mut LogState) -> anyhow::Result<()> {
        let log_page = empty_log_page(self.file_manager.page_size())?;
        let blk = self
            .file_manager
            .append_page_with(self.log_file.as_path(), &log_page)?;
        state.log_page = log_page;
        state.current_page = blk;
        Ok(())
    }
}

/// Size of the `boundary` field at the start of every log page.
const BOUNDARY_SIZE: usize = std::mem::size_of::<i32>();

/// Creates an empty log page: all zeros except `boundary == page_size`.
fn empty_log_page(page_size: usize) -> anyhow::Result<Page> {
    let mut page = Page::with_size(page_size);
    page.set_offset(0, page_size)?;
    Ok(page)
}

/// Reads the `boundary` of a log page, the offset of its newest record.
///
/// A boundary of 0 means the page is empty, the same as `page.len()`. This is
/// what a page looks like that is still all zeros, for example after a crash
/// right after it was appended to the log file.
///
/// # Errors
///
/// Returns an error if the boundary is outside `BOUNDARY_SIZE..=page.len()`,
/// which means the page is damaged.
pub(crate) fn read_boundary(page: &Page) -> anyhow::Result<usize> {
    match page.get_offset(0)? {
        0 => Ok(page.len()),
        boundary if boundary < BOUNDARY_SIZE => {
            Err(anyhow::anyhow!("Invalid log page boundary {boundary}"))
        }
        boundary => Ok(boundary),
    }
}
