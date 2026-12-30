use std::{
    sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use anyhow::anyhow;
use log::{debug, trace, warn};

use crate::{
    buffer::buffer::Buffer,
    file::{FileManager, PageId},
    log::manager::LogManager,
    tx::TxNum,
};

#[derive(thiserror::Error, Debug)]
pub enum BufferError {
    #[error("Buffer pinning failed: {0}")]
    Timeout(String),
}

/// Manages the pool of buffers that hold disk pages in memory.
///
/// The buffer manager is shared between threads as `Arc<BufferManager>`, and
/// all locking happens inside it. A page is pinned with [`pin`](Self::pin),
/// which returns a [`PinnedBuffer`]; the buffer is unpinned when that handle
/// is dropped.
///
/// # Locking
///
/// - The pool lock guards which page each buffer holds and how often it is
///   pinned. It is held for this bookkeeping and while an unpinned buffer is
///   assigned to a new page.
/// - Each buffer has its own lock for its contents, taken with
///   [`PinnedBuffer::lock`].
///
/// While holding a buffer's lock, do not call [`flush_all`](Self::flush_all)
/// and do not lock another `PinnedBuffer` for the same page: both wait for the
/// lock that is already held and never return.
pub struct BufferManager {
    file_manager: Arc<FileManager>,
    log_manager: Arc<LogManager>,

    /// The buffers. The vector never changes after construction; each buffer
    /// has its own lock for its contents.
    buffers: Vec<Mutex<Buffer>>,

    /// Which page each buffer holds and how often it is pinned, by index into
    /// `buffers`.
    slots: Mutex<Vec<Slot>>,

    /// Signalled whenever a buffer becomes unpinned.
    buffer_unpinned: Condvar,

    /// How long `pin` waits for a buffer to become available.
    max_wait: Duration,
}

/// Bookkeeping for one buffer, guarded by `BufferManager::slots`.
#[derive(Default)]
struct Slot {
    /// The page the buffer holds; mirrors `Buffer::page_id`.
    page_id: Option<PageId>,

    /// How many `PinnedBuffer`s exist for the buffer.
    pins: usize,
}

impl BufferManager {
    /// How long [`pin`](Self::pin) waits for a buffer by default.
    pub const DEFAULT_MAX_WAIT: Duration = Duration::from_secs(1);

    pub fn new(
        file_manager: Arc<FileManager>,
        log_manager: Arc<LogManager>,
        num_buffers: usize,
    ) -> Self {
        debug!("Start to initialize buffer manager with {num_buffers} buffers");
        let buffers = (0..num_buffers)
            .map(|_| Mutex::new(Buffer::new(file_manager.page_size())))
            .collect();
        let slots = (0..num_buffers).map(|_| Slot::default()).collect();

        debug!("Buffer manager initialization done");
        Self {
            file_manager,
            log_manager,
            buffers,
            slots: Mutex::new(slots),
            buffer_unpinned: Condvar::new(),
            max_wait: Self::DEFAULT_MAX_WAIT,
        }
    }

    /// Sets how long [`pin`](Self::pin) waits for a buffer to become available.
    #[must_use]
    pub fn with_max_wait(mut self, max_wait: Duration) -> Self {
        self.max_wait = max_wait;
        self
    }

    /// Pins a buffer to the specified page.
    ///
    /// If a buffer already holds the page, it is shared. Otherwise an
    /// unpinned buffer is assigned to the page; its previous contents are
    /// written to disk first if they were modified. If every buffer is
    /// pinned, this waits until one is unpinned.
    ///
    /// # Returns
    ///
    /// Returns a [`PinnedBuffer`] that keeps the buffer pinned until it is
    /// dropped.
    ///
    /// # Errors
    ///
    /// Returns [`BufferError::Timeout`] if no buffer becomes available within
    /// the maximum wait time, an I/O error if the previous contents cannot be
    /// written or the page cannot be read, or an error if a lock is poisoned.
    pub fn pin(self: &Arc<Self>, page_id: &PageId) -> anyhow::Result<PinnedBuffer> {
        trace!("Pinning page {page_id}");
        let slots = self.lock_slots()?;
        let (mut slots, wait) = self
            .buffer_unpinned
            .wait_timeout_while(slots, self.max_wait, |slots| !can_pin(slots, page_id))
            .map_err(|e| anyhow!("Failed to acquire buffer pool lock: {e}"))?;
        if wait.timed_out() {
            warn!(
                "No buffer became available for page {page_id} within {:?}",
                self.max_wait
            );
            return Err(BufferError::Timeout(format!(
                "no buffer became available for page {page_id} within {:?}",
                self.max_wait
            ))
            .into());
        }

        let index = if let Some(index) = find(&slots, page_id) {
            index
        } else {
            let index = find_unpinned(&slots).ok_or_else(|| anyhow!("No unpinned buffer"))?;
            self.assign(&mut slots, index, page_id)?;
            index
        };
        slots[index].pins += 1;

        debug!("Pinned page {page_id} in buffer {index}");
        Ok(PinnedBuffer {
            manager: Arc::clone(self),
            index,
            page_id: page_id.clone(),
        })
    }

    /// Returns the number of buffers that are not pinned.
    ///
    /// # Errors
    ///
    /// Returns an error if the pool lock is poisoned.
    pub fn available(&self) -> anyhow::Result<usize> {
        Ok(self
            .lock_slots()?
            .iter()
            .filter(|slot| slot.pins == 0)
            .count())
    }

    /// Writes all buffers modified by the specified transaction to disk.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if a buffer cannot be written, or an error if a
    /// lock is poisoned.
    pub fn flush_all(&self, tx_num: TxNum) -> anyhow::Result<()> {
        for buffer in &self.buffers {
            let mut buffer = lock(buffer)?;
            if buffer.modifying_txn() == Some(tx_num) {
                buffer.flush(&self.file_manager, &self.log_manager)?;
            }
        }

        Ok(())
    }

    /// Assigns the unpinned buffer at `index` to the specified page.
    fn assign(&self, slots: &mut [Slot], index: usize, page_id: &PageId) -> anyhow::Result<()> {
        // The buffer is unpinned, so no `PinnedBuffer` for it exists. Only
        // `flush_all` can hold its lock, and it never waits for the pool lock.
        let mut buffer = lock(&self.buffers[index])?;
        let result = buffer.assign_to_page(page_id, &self.file_manager, &self.log_manager);
        // Keep the slot in sync with the buffer, also if the assignment failed.
        slots[index].page_id = buffer.page_id().cloned();
        result
    }

    /// Unpins the buffer at `index` once.
    fn unpin(&self, index: usize) {
        // Called from `PinnedBuffer::drop`, which cannot return an error. A
        // poisoned lock only means another thread panicked while holding it;
        // the pin count must still go down.
        let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
        let slot = &mut slots[index];
        slot.pins -= 1;
        trace!("Unpinned buffer {index}, {} pins left", slot.pins);
        if slot.pins == 0 {
            self.buffer_unpinned.notify_all();
        }
    }

    fn lock_slots(&self) -> anyhow::Result<MutexGuard<'_, Vec<Slot>>> {
        self.slots
            .lock()
            .map_err(|e| anyhow!("Failed to acquire buffer pool lock: {e}"))
    }
}

/// A buffer pinned to a page.
///
/// The buffer stays assigned to the page as long as this handle exists, and
/// is unpinned when the handle is dropped. Several handles for the same page
/// share one buffer.
pub struct PinnedBuffer {
    manager: Arc<BufferManager>,
    index: usize,
    page_id: PageId,
}

impl PinnedBuffer {
    /// Returns the page this buffer is pinned to.
    #[must_use]
    pub fn page_id(&self) -> &PageId {
        &self.page_id
    }

    /// Locks the buffer to read or modify its contents.
    ///
    /// See the locking rules on [`BufferManager`].
    ///
    /// # Errors
    ///
    /// Returns an error if the buffer's lock is poisoned.
    pub fn lock(&self) -> anyhow::Result<MutexGuard<'_, Buffer>> {
        lock(&self.manager.buffers[self.index])
    }
}

impl Drop for PinnedBuffer {
    fn drop(&mut self) {
        self.manager.unpin(self.index);
    }
}

fn lock(buffer: &Mutex<Buffer>) -> anyhow::Result<MutexGuard<'_, Buffer>> {
    buffer
        .lock()
        .map_err(|e| anyhow!("Failed to acquire buffer lock: {e}"))
}

/// Returns the index of the buffer that holds the specified page.
fn find(slots: &[Slot], page_id: &PageId) -> Option<usize> {
    slots
        .iter()
        .position(|slot| slot.page_id.as_ref() == Some(page_id))
}

/// Returns the index of a buffer that is not pinned.
fn find_unpinned(slots: &[Slot]) -> Option<usize> {
    slots.iter().position(|slot| slot.pins == 0)
}

/// Returns whether the specified page can be pinned without waiting.
fn can_pin(slots: &[Slot], page_id: &PageId) -> bool {
    find(slots, page_id).is_some() || find_unpinned(slots).is_some()
}
