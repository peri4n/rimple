use std::{
    collections::HashMap,
    sync::{Condvar, Mutex, MutexGuard},
    time::Duration,
};

use anyhow::anyhow;

use crate::file::PageId;

/// Errors returned by the [`LockTable`].
#[derive(Debug, thiserror::Error)]
pub enum LockTableError {
    /// The lock could not be acquired within the maximum wait time.
    #[error("Timed out waiting for a lock on page {page_id}")]
    LockAbort {
        /// The page that could not be locked.
        page_id: PageId,
    },

    /// The page is not locked, so it cannot be unlocked.
    #[error("Page {page_id} is not locked")]
    NotLocked {
        /// The page that was not locked.
        page_id: PageId,
    },
}

/// Handles locking for transactions.
///
/// Each page can have multiple shared locks or a single exclusive lock.
/// If the page is not locked, it will not be present in the locks map.
///
/// The lock table is shared between transactions as `Arc<LockTable>`, and all
/// locking happens inside it. A request that conflicts with a lock held by
/// another transaction waits until that lock is released, for at most the
/// maximum wait time.
pub struct LockTable {
    locks: Mutex<HashMap<PageId, PageLock>>,

    /// Signalled whenever a lock is released.
    lock_released: Condvar,

    /// How long a lock request waits before it gives up.
    max_wait: Duration,
}

/// The locks held on one page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PageLock {
    /// Shared locks held by this many transactions. Never 0: the page's entry
    /// is removed from the locks map instead.
    Shared(usize),

    /// An exclusive lock held by one transaction.
    Exclusive,
}

impl Default for LockTable {
    fn default() -> Self {
        Self::new()
    }
}

impl LockTable {
    /// How long a lock request waits by default before it gives up.
    pub const DEFAULT_MAX_WAIT: Duration = Duration::from_secs(10);

    /// Creates an empty lock table with the default maximum wait time.
    #[must_use]
    pub fn new() -> Self {
        Self::with_max_wait(Self::DEFAULT_MAX_WAIT)
    }

    /// Creates an empty lock table whose lock requests wait at most `max_wait`.
    #[must_use]
    pub fn with_max_wait(max_wait: Duration) -> Self {
        Self {
            locks: Mutex::new(HashMap::new()),
            lock_released: Condvar::new(),
            max_wait,
        }
    }

    /// Acquires a shared lock on the specified page.
    ///
    /// Waits while another transaction holds an exclusive lock on the page.
    ///
    /// # Errors
    ///
    /// Returns [`LockTableError::LockAbort`] if the exclusive lock is not
    /// released within the maximum wait time, or an error if the internal lock
    /// is poisoned.
    pub fn s_lock(&self, page_id: &PageId) -> anyhow::Result<()> {
        let mut locks = self.wait_while(page_id, |locks| has_x_lock(locks, page_id))?;
        let count = match locks.get(page_id) {
            Some(PageLock::Shared(count)) => count + 1,
            _ => 1,
        };
        locks.insert(page_id.clone(), PageLock::Shared(count));
        Ok(())
    }

    /// Acquires an exclusive lock on the specified page.
    ///
    /// The caller must already hold a shared lock on the page. Waits while
    /// other transactions hold shared locks on it as well.
    ///
    /// # Errors
    ///
    /// Returns [`LockTableError::LockAbort`] if the other shared locks are not
    /// released within the maximum wait time, or an error if the internal lock
    /// is poisoned.
    pub fn x_lock(&self, page_id: &PageId) -> anyhow::Result<()> {
        let mut locks = self.wait_while(page_id, |locks| has_other_s_locks(locks, page_id))?;
        locks.insert(page_id.clone(), PageLock::Exclusive);
        Ok(())
    }

    /// Releases the lock on the specified page.
    ///
    /// If there are multiple shared locks, it will decrement the count.
    /// If there is only one lock (either shared or exclusive), it will remove the entry from the locks map.
    /// Waiting lock requests are woken up in both cases.
    ///
    /// # Errors
    ///
    /// Returns [`LockTableError::NotLocked`] if the page is not locked, or an
    /// error if the internal lock is poisoned.
    pub fn unlock(&self, page_id: &PageId) -> anyhow::Result<()> {
        let mut locks = self.lock_locks()?;
        match locks.get_mut(page_id) {
            None => {
                return Err(LockTableError::NotLocked {
                    page_id: page_id.clone(),
                }
                .into());
            }
            Some(PageLock::Shared(count)) if *count > 1 => *count -= 1,
            Some(_) => {
                locks.remove(page_id);
            }
        }
        self.lock_released.notify_all();
        Ok(())
    }

    /// Locks the locks map, waiting as long as `must_wait` returns `true`.
    fn wait_while(
        &self,
        page_id: &PageId,
        must_wait: impl FnMut(&mut HashMap<PageId, PageLock>) -> bool,
    ) -> anyhow::Result<MutexGuard<'_, HashMap<PageId, PageLock>>> {
        let locks = self.lock_locks()?;
        let (locks, wait) = self
            .lock_released
            .wait_timeout_while(locks, self.max_wait, must_wait)
            .map_err(|e| anyhow!("Failed to acquire lock table lock: {e}"))?;
        if wait.timed_out() {
            return Err(LockTableError::LockAbort {
                page_id: page_id.clone(),
            }
            .into());
        }
        Ok(locks)
    }

    fn lock_locks(&self) -> anyhow::Result<MutexGuard<'_, HashMap<PageId, PageLock>>> {
        self.locks
            .lock()
            .map_err(|e| anyhow!("Failed to acquire lock table lock: {e}"))
    }
}

fn has_x_lock(locks: &HashMap<PageId, PageLock>, page_id: &PageId) -> bool {
    matches!(locks.get(page_id), Some(PageLock::Exclusive))
}

/// Returns whether other transactions hold shared locks on the page, assuming
/// the caller holds one of them.
fn has_other_s_locks(locks: &HashMap<PageId, PageLock>, page_id: &PageId) -> bool {
    matches!(locks.get(page_id), Some(PageLock::Shared(count)) if *count > 1)
}
