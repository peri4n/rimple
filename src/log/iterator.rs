use std::sync::Arc;

use crate::file::{PageId, FileManager, Page};

/// Iterates over the log records on disk, newest first.
///
/// A `LogIterator` is created with [`LogManager::iter`](crate::log::manager::LogManager::iter).
/// It starts at the newest record of the last log page, walks through that
/// page towards its end, and then continues with the previous page until the
/// first page of the log file is exhausted.
///
/// Each item is the raw bytes of one record, exactly as they were passed to
/// [`LogManager::append`](crate::log::manager::LogManager::append).
///
/// # Errors
///
/// The iterator has no way to report errors. If a page cannot be read or a
/// record is malformed, the iteration ends early.
pub struct LogIterator {
    file_manager: Arc<FileManager>,

    /// Offset of the next record within `page`.
    current_position: usize,

    /// The identifier of the log page currently being read.
    blk: PageId,

    /// The contents of the log page currently being read.
    page: Page,

    /// Offset of the newest record in `page`.
    boundary: i32,
}

impl LogIterator {
    /// Creates an iterator that starts at the newest record of the specified page.
    ///
    /// # Arguments
    ///
    /// * `file_manager` - The file manager used to read the log pages
    /// * `blk` - The log page to start from (usually the last page of the log file)
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the page cannot be read.
    pub(crate) fn new(file_manager: Arc<FileManager>, blk: PageId) -> anyhow::Result<Self> {
        let page_size = file_manager.page_size();
        let mut page = Page::with_size(page_size);
        file_manager.read(&blk, &mut page)?;
        let boundary = page.get_integer(0)?;
        let current_position = boundary as usize;

        Ok(Self {
            file_manager,
            page,
            blk,
            boundary,
            current_position,
        })
    }
}

impl Iterator for LogIterator {
    type Item = Vec<u8>;

    /// Returns the next record, moving to the previous log page when the
    /// current one is exhausted.
    fn next(&mut self) -> Option<Self::Item> {
        if self.current_position >= self.file_manager.page_size() && self.blk.block_no() == 0 {
            return None;
        }

        if self.current_position == self.file_manager.page_size() {
            self.blk = PageId::new(self.blk.path().to_path_buf(), self.blk.block_no() - 1);
            self.file_manager.read(&self.blk, &mut self.page).ok()?;
            self.boundary = self.page.get_integer(0).ok()?;
            self.current_position = self.boundary as usize;
        }

        let record = self.page.get_bytes(self.current_position).ok()?.to_vec();
        self.current_position += std::mem::size_of::<i32>() + record.len();
        Some(record)
    }
}
