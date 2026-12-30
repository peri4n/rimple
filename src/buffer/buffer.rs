use crate::{
    file::{FileManager, Page, PageId},
    log::{Lsn, manager::LogManager},
    tx::TxNum,
};

/// A buffer is a page of main memory that can hold the contents of a disk page.
///
/// Buffers are owned by the [`BufferManager`](crate::buffer::manager::BufferManager)
/// and accessed through a [`PinnedBuffer`](crate::buffer::manager::PinnedBuffer).
/// The buffer manager keeps track of which page a buffer holds and how often
/// it is pinned; the buffer holds the page contents and what is needed to
/// write them back to disk.
pub struct Buffer {
    /// The contents of the buffer, represented as a Page.
    page: Page,

    /// The identifier of the disk page currently stored in this buffer, if any.
    page_id: Option<PageId>,

    /// The transaction that last modified this buffer, or `None` if the
    /// buffer has not been modified since it was last written to disk.
    modified_by: Option<TxNum>,

    /// The log sequence number (LSN) of the most recent log record that modified this buffer, if any.
    lsn: Option<Lsn>,
}

impl Buffer {
    pub(super) fn new(page_size: usize) -> Self {
        Self {
            page: Page::with_size(page_size),
            page_id: None,
            modified_by: None,
            lsn: None,
        }
    }

    #[must_use]
    pub fn contents(&self) -> &Page {
        &self.page
    }

    // For in-place modifications
    pub fn contents_mut(&mut self) -> &mut Page {
        &mut self.page
    }

    #[must_use]
    pub fn page_id(&self) -> Option<&PageId> {
        self.page_id.as_ref()
    }

    /// Marks the buffer as modified by the transaction.
    ///
    /// # Arguments
    ///
    /// * `tx_num` - The transaction that modified the buffer
    /// * `lsn` - The LSN of the log record describing the modification, or
    ///   `None` if the modification was not logged. `None` keeps the LSN of
    ///   an earlier logged modification.
    pub fn set_modified(&mut self, tx_num: TxNum, lsn: Option<Lsn>) {
        self.modified_by = Some(tx_num);
        if lsn.is_some() {
            self.lsn = lsn;
        }
    }

    /// Returns the transaction that modified the buffer since it was last
    /// written to disk, if any.
    #[must_use]
    pub fn modifying_txn(&self) -> Option<TxNum> {
        self.modified_by
    }

    /// Writes the current contents back to disk if needed and loads the
    /// specified page into the buffer.
    pub(super) fn assign_to_page(
        &mut self,
        page_id: &PageId,
        file_manager: &FileManager,
        log_manager: &LogManager,
    ) -> anyhow::Result<()> {
        self.flush(file_manager, log_manager)?;
        // Not assigned to any page while the contents are replaced, so a
        // failed read does not leave the old contents under the new page id.
        self.page_id = None;
        file_manager.read(page_id, &mut self.page)?;
        self.page_id = Some(page_id.clone());

        Ok(())
    }

    /// Writes the buffer to disk if it was modified.
    ///
    /// If a modification was logged, the log is flushed up to the buffer's LSN
    /// first, so the log records describing it are on disk before the page is
    /// (write-ahead logging). Afterwards the buffer counts as unmodified.
    pub(super) fn flush(
        &mut self,
        file_manager: &FileManager,
        log_manager: &LogManager,
    ) -> anyhow::Result<()> {
        if self.modified_by.is_some()
            && let Some(page_id) = &self.page_id
        {
            if let Some(lsn) = self.lsn {
                log_manager.flush(lsn)?;
            }
            file_manager.write(page_id, &self.page)?;
            self.modified_by = None;
        }

        Ok(())
    }
}
