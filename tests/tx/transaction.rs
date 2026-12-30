use std::{
    path::PathBuf,
    sync::{Arc, atomic::AtomicI32},
    time::Duration,
};

use rimple::{
    buffer::manager::BufferManager,
    file::{FileManager, Page, PageId},
    log::manager::LogManager,
    tx::{concurrency::lock_table::LockTable, transaction::Transaction},
};
use tempfile::TempDir;

const PAGE_SIZE: usize = 512;
const NUM_BUFFERS: usize = 3;
const INITIAL_VALUE: i32 = 7;

struct Db {
    file_manager: Arc<FileManager>,
    log_manager: Arc<LogManager>,
    buffer_manager: Arc<BufferManager>,
    lock_table: Arc<LockTable>,
    next_tx_num: AtomicI32,
    data_file: PathBuf,
    _tmp: TempDir,
}

impl Db {
    /// Creates the components and a data file with one page that stores
    /// `INITIAL_VALUE` at offset 0.
    fn new(lock_wait: Duration) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let file_manager = Arc::new(FileManager::new(tmp.path(), PAGE_SIZE).unwrap());
        let log_manager =
            Arc::new(LogManager::new(Arc::clone(&file_manager), tmp.path().join("log")).unwrap());
        let buffer_manager = Arc::new(BufferManager::new(
            Arc::clone(&file_manager),
            Arc::clone(&log_manager),
            NUM_BUFFERS,
        ));
        let data_file = tmp.path().join("data");
        let mut page = Page::with_size(PAGE_SIZE);
        page.set_i32(0, INITIAL_VALUE).unwrap();
        file_manager.append_page_with(&data_file, &page).unwrap();

        Self {
            file_manager,
            log_manager,
            buffer_manager,
            lock_table: Arc::new(LockTable::with_max_wait(lock_wait)),
            next_tx_num: AtomicI32::new(0),
            data_file,
            _tmp: tmp,
        }
    }

    fn begin(&self) -> Transaction {
        Transaction::new(
            Arc::clone(&self.file_manager),
            Arc::clone(&self.log_manager),
            Arc::clone(&self.buffer_manager),
            &self.next_tx_num,
            Arc::clone(&self.lock_table),
        )
    }

    fn page(&self) -> PageId {
        PageId::new(self.data_file.clone(), 0)
    }

    fn value_on_disk(&self) -> i32 {
        let mut page = Page::with_size(PAGE_SIZE);
        self.file_manager.read(&self.page(), &mut page).unwrap();
        page.get_i32(0).unwrap()
    }
}

const LONG_WAIT: Duration = Duration::from_secs(5);

#[test]
fn set_int_is_visible_within_the_transaction() {
    let db = Db::new(LONG_WAIT);
    let mut tx = db.begin();
    tx.pin(&db.page()).unwrap();
    assert_eq!(tx.get_int(&db.page(), 0).unwrap(), INITIAL_VALUE);

    tx.set_int(&db.page(), 0, 99, true).unwrap();

    assert_eq!(tx.get_int(&db.page(), 0).unwrap(), 99);
}

#[test]
fn reading_a_page_that_is_not_pinned_is_an_error() {
    let db = Db::new(LONG_WAIT);
    let mut tx = db.begin();

    assert!(tx.get_int(&db.page(), 0).is_err());
}

#[test]
fn commit_writes_the_changes_to_disk() {
    let db = Db::new(LONG_WAIT);
    let mut tx = db.begin();
    tx.pin(&db.page()).unwrap();
    tx.set_int(&db.page(), 0, 99, true).unwrap();
    assert_eq!(db.value_on_disk(), INITIAL_VALUE);

    tx.commit().unwrap();

    assert_eq!(db.value_on_disk(), 99);
}

#[test]
fn rollback_restores_the_old_value_and_unpins_all_buffers() {
    let db = Db::new(LONG_WAIT);
    let mut tx = db.begin();
    tx.pin(&db.page()).unwrap();
    tx.set_int(&db.page(), 0, 99, true).unwrap();
    assert_eq!(tx.available_buffers().unwrap(), NUM_BUFFERS - 1);

    tx.rollback().unwrap();

    assert_eq!(db.value_on_disk(), INITIAL_VALUE);
    assert_eq!(db.buffer_manager.available().unwrap(), NUM_BUFFERS);
}

#[test]
fn a_page_written_by_one_transaction_is_locked_for_others_until_rollback() {
    let db = Db::new(Duration::from_millis(50));
    let mut first = db.begin();
    let mut second = db.begin();
    first.pin(&db.page()).unwrap();
    second.pin(&db.page()).unwrap();

    first.set_int(&db.page(), 0, 1, true).unwrap();
    assert!(second.set_int(&db.page(), 0, 2, true).is_err());

    first.rollback().unwrap();
    second.set_int(&db.page(), 0, 2, true).unwrap();
    assert_eq!(second.get_int(&db.page(), 0).unwrap(), 2);
}
