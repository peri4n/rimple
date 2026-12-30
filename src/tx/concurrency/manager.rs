use std::{collections::HashMap, sync::Arc};

use crate::{file::PageId, tx::concurrency::lock_table::LockTable};

/// Manages locks for a single transaction. Each transaction has its own ConcurrencyManager instance, which keeps track of the locks it holds.
/// The lock table is shared across all transactions, and the ConcurrencyManager interacts with it to acquire and release locks.
pub struct ConcurrencyManager {
    // static member, there should only be one lock table for the entire system
    lock_tbl: Arc<LockTable>,

    locks: HashMap<PageId, LockMode>,
}

/// The kind of lock a transaction holds on a page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LockMode {
    Shared,
    Exclusive,
}

// TODO: Look through
// https://github.com/cutsea110/simpledb/blob/master/src/tx/concurrency/manager.rs#L77 to see if
// the locking has to be reworked
impl ConcurrencyManager {
    #[must_use]
    pub fn new(lock_tbl: Arc<LockTable>) -> Self {
        Self {
            lock_tbl,
            locks: HashMap::new(),
        }
    }

    /// Acquires a shared lock on the page, unless the transaction already
    /// holds a lock on it.
    ///
    /// # Errors
    ///
    /// Returns an error if the lock table cannot grant the lock.
    pub fn s_lock(&mut self, page_id: &PageId) -> anyhow::Result<()> {
        if !self.locks.contains_key(page_id) {
            self.lock_tbl.s_lock(page_id)?;
            self.locks.insert(page_id.clone(), LockMode::Shared);
        }

        Ok(())
    }

    /// Acquires an exclusive lock on the page, unless the transaction already
    /// holds one.
    ///
    /// # Errors
    ///
    /// Returns an error if the lock table cannot grant the lock.
    pub fn x_lock(&mut self, page_id: &PageId) -> anyhow::Result<()> {
        if !self.has_x_lock(page_id) {
            self.s_lock(page_id)?;
            self.lock_tbl.x_lock(page_id)?;
            self.locks.insert(page_id.clone(), LockMode::Exclusive);
        }

        Ok(())
    }

    /// Releases all locks held by the transaction.
    ///
    /// # Errors
    ///
    /// Returns an error if the lock table cannot release a lock.
    pub fn release(&mut self) -> anyhow::Result<()> {
        for page_id in self.locks.keys() {
            self.lock_tbl.unlock(page_id)?;
        }
        self.locks.clear();
        Ok(())
    }

    fn has_x_lock(&self, page_id: &PageId) -> bool {
        self.locks.get(page_id) == Some(&LockMode::Exclusive)
    }
}
