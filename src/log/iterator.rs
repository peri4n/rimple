use std::sync::Arc;

use crate::{
    file::{FileManager, Page, PageId},
    log::manager::read_boundary,
};

/// Iterates over the log records on disk, newest first.
///
/// A `LogIterator` is created with [`LogManager::records`](crate::log::manager::LogManager::records).
/// It starts at the newest record of the last log page, walks through that
/// page towards its end, and then continues with the previous page until the
/// first page of the log file is exhausted. Empty pages are skipped.
///
/// Each item is the raw bytes of one record, exactly as they were passed to
/// [`LogManager::append`](crate::log::manager::LogManager::append).
///
/// # Errors
///
/// The iterator has no way to report errors. If a page cannot be read, has
/// an invalid `boundary`, or contains a record whose length runs past the end
/// of the page, the iteration ends early. Once it has ended, it keeps
/// returning `None`.
pub struct LogIterator {
    file_manager: Arc<FileManager>,

    /// Offset of the next record within `page`.
    current_position: usize,

    /// The identifier of the log page currently being read.
    blk: PageId,

    /// The contents of the log page currently being read.
    page: Page,

    /// Set once the iteration has ended, so it stays ended.
    done: bool,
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
        let mut page = Page::with_size(file_manager.page_size());
        file_manager.read(&blk, &mut page)?;
        let current_position = read_boundary(&page)?;

        Ok(Self {
            file_manager,
            current_position,
            blk,
            page,
            done: false,
        })
    }

    /// Returns the next record, or `None` at the end of the log or if a page
    /// cannot be read or is damaged.
    fn read_next(&mut self) -> Option<Vec<u8>> {
        // Skip to the previous page until one with a record left is found.
        // Empty pages are skipped as well.
        while self.current_position >= self.page.len() {
            if self.blk.block_no() == 0 {
                return None;
            }
            self.blk = PageId::new(self.blk.path().to_path_buf(), self.blk.block_no() - 1);
            self.file_manager.read(&self.blk, &mut self.page).ok()?;
            self.current_position = read_boundary(&self.page).ok()?;
        }

        let record = self.page.get_bytes(self.current_position).ok()?.to_vec();
        self.current_position += std::mem::size_of::<i32>() + record.len();
        Some(record)
    }
}

impl Iterator for LogIterator {
    type Item = Vec<u8>;

    /// Returns the next record, moving to the previous log page when the
    /// current one is exhausted.
    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let record = self.read_next();
        self.done = record.is_none();
        record
    }
}
