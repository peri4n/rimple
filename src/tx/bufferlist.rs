use std::{collections::HashMap, sync::Arc};

use crate::{
    buffer::manager::{BufferManager, PinnedBuffer},
    file::PageId,
};

/// The buffers pinned by one transaction.
///
/// Each pin is kept as its own [`PinnedBuffer`], so a page that was pinned
/// several times stays pinned until it has been unpinned as often.
pub struct BufferList {
    buffers: HashMap<PageId, Vec<PinnedBuffer>>,
    buffer_manager: Arc<BufferManager>,
}

impl BufferList {
    #[must_use]
    pub fn new(buffer_manager: Arc<BufferManager>) -> Self {
        BufferList {
            buffers: HashMap::new(),
            buffer_manager,
        }
    }

    /// Returns the buffer pinned to the page, if the page is pinned.
    #[must_use]
    pub fn get_buffer(&self, page_id: &PageId) -> Option<&PinnedBuffer> {
        self.buffers.get(page_id).and_then(|pins| pins.first())
    }

    /// Pins the page.
    ///
    /// # Errors
    ///
    /// Returns an error if the buffer manager cannot pin the page.
    pub fn pin(&mut self, page_id: &PageId) -> anyhow::Result<()> {
        let buffer = self.buffer_manager.pin(page_id)?;
        self.buffers
            .entry(page_id.clone())
            .or_default()
            .push(buffer);

        Ok(())
    }

    /// Unpins the page once. Does nothing if the page is not pinned.
    pub fn unpin(&mut self, page_id: &PageId) {
        if let Some(pins) = self.buffers.get_mut(page_id) {
            // Dropping the `PinnedBuffer` unpins the buffer.
            pins.pop();
            if pins.is_empty() {
                self.buffers.remove(page_id);
            }
        }
    }

    /// Unpins all pages.
    pub fn unpin_all(&mut self) {
        self.buffers.clear();
    }
}
