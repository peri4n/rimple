use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicI32, Ordering},
    },
};

use anyhow::anyhow;

use crate::{
    buffer::manager::{BufferManager, PinnedBuffer},
    file::{FileManager, PageId},
    log::manager::LogManager,
    tx::{
        bufferlist::BufferList,
        concurrency::{lock_table::LockTable, manager::ConcurrencyManager},
        recovery::manager::RecoveryManager,
    },
};

static END_OF_FILE: u64 = 42;

pub struct Transaction {
    file_manager: Arc<FileManager>,
    buffer_manager: Arc<BufferManager>,
    recovery_manager: RecoveryManager,
    concurrency_manager: ConcurrencyManager,
    tx_num: i32,
    buffer_list: BufferList,
}

impl Transaction {
    /// Starts a new transaction.
    ///
    /// # Arguments
    ///
    /// * `next_tx_num` - Counter shared by all transactions; the transaction
    ///   takes the next number from it
    /// * `lock_table` - The lock table shared by all transactions
    pub fn new(
        file_manager: Arc<FileManager>,
        log_manager: Arc<LogManager>,
        buffer_manager: Arc<BufferManager>,
        next_tx_num: &AtomicI32,
        lock_table: Arc<LockTable>,
    ) -> Self {
        let tx_num = next_tx_num.fetch_add(1, Ordering::Relaxed) + 1;
        let recovery_manager =
            RecoveryManager::new(tx_num, log_manager, Arc::clone(&buffer_manager));
        Self {
            file_manager,
            buffer_list: BufferList::new(Arc::clone(&buffer_manager)),
            buffer_manager,
            recovery_manager,
            concurrency_manager: ConcurrencyManager::new(lock_table),
            tx_num,
        }
    }

    pub fn commit(&mut self) -> anyhow::Result<()> {
        self.recovery_manager.commit()
    }

    pub fn rollback(&mut self) -> anyhow::Result<()> {
        self.recovery_manager.rollback()?;
        self.concurrency_manager.release()?;
        self.buffer_list.unpin_all();

        Ok(())
    }

    pub fn recover(&mut self) -> anyhow::Result<()> {
        self.buffer_manager.flush_all(self.tx_num)?;
        self.recovery_manager.recover()
    }

    pub fn pin(&mut self, page_id: &PageId) -> anyhow::Result<()> {
        self.buffer_list.pin(page_id)
    }

    pub fn unpin(&mut self, page_id: &PageId) {
        self.buffer_list.unpin(page_id);
    }

    pub fn get_int(&mut self, page_id: &PageId, offset: usize) -> anyhow::Result<i32> {
        let buffer = self.buffer(page_id)?.lock()?;
        buffer.contents().get_i32(offset)
    }

    pub fn set_int(
        &mut self,
        page_id: &PageId,
        offset: usize,
        value: i32,
        log: bool,
    ) -> anyhow::Result<()> {
        self.concurrency_manager.x_lock(page_id)?;
        let mut buffer = self.buffer(page_id)?.lock()?;
        let mut lsn: i32 = -1;
        if log {
            lsn = self
                .recovery_manager
                .set_int(&mut buffer, offset, value)?
                .try_into()
                .unwrap();
        }
        buffer.contents_mut().set_i32(offset, value)?;
        buffer.set_modified(self.tx_num, lsn);

        Ok(())
    }

    pub fn get_string(&mut self, page_id: &PageId, offset: usize) -> anyhow::Result<String> {
        self.concurrency_manager.s_lock(page_id)?;
        let buffer = self.buffer(page_id)?.lock()?;
        buffer.contents().get_string(offset)
    }

    pub fn set_string(
        &mut self,
        page_id: &PageId,
        offset: usize,
        value: &str,
        log: bool,
    ) -> anyhow::Result<()> {
        self.concurrency_manager.x_lock(page_id)?;
        let mut buffer = self.buffer(page_id)?.lock()?;
        let mut lsn: i32 = -1;
        if log {
            lsn = self
                .recovery_manager
                .set_string(&mut buffer, offset, value)?
                .try_into()
                .unwrap();
        }
        buffer.contents_mut().set_string(offset, value)?;
        buffer.set_modified(self.tx_num, lsn);

        Ok(())
    }

    pub fn available_buffers(&self) -> anyhow::Result<usize> {
        self.buffer_manager.available()
    }

    pub fn size(&mut self, path: &Path) -> anyhow::Result<u64> {
        let dummyblk = PageId::new(path.to_path_buf(), END_OF_FILE);
        self.concurrency_manager.s_lock(&dummyblk)?;
        self.file_manager.size(path)
    }

    pub fn append(&mut self, path: &Path) -> anyhow::Result<PageId> {
        let dummyblk = PageId::new(path.to_path_buf(), END_OF_FILE);
        self.concurrency_manager.x_lock(&dummyblk)?;
        self.file_manager.append_page(path)
    }

    pub fn page_size(&self) -> usize {
        self.file_manager.page_size()
    }

    /// Returns the buffer the transaction has pinned to the page.
    fn buffer(&self, page_id: &PageId) -> anyhow::Result<&PinnedBuffer> {
        self.buffer_list.get_buffer(page_id).ok_or_else(|| {
            anyhow!(
                "Page {page_id} is not pinned by transaction {}",
                self.tx_num
            )
        })
    }
}
