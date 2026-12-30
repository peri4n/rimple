use std::{
    path::PathBuf,
    sync::{Arc, atomic::AtomicU32},
    time::Duration,
};

use rimple::{
    buffer::manager::BufferManager,
    file::{FileManager, Page, PageId},
    log::manager::LogManager,
    tx::{
        TxNum, concurrency::lock_table::LockTable, recovery::logrecord::LogRecord,
        transaction::Transaction,
    },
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
    next_tx_num: AtomicU32,
    data_file: PathBuf,
    log_file: PathBuf,
    _tmp: TempDir,
}

impl Db {
    /// Creates the components and a data file with two pages that store
    /// `INITIAL_VALUE` at offset 0.
    fn new(lock_wait: Duration) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let file_manager = Arc::new(FileManager::new(tmp.path(), PAGE_SIZE).unwrap());
        let log_file = tmp.path().join("log");
        let log_manager = Arc::new(LogManager::new(Arc::clone(&file_manager), &log_file).unwrap());
        let buffer_manager = Arc::new(BufferManager::new(
            Arc::clone(&file_manager),
            Arc::clone(&log_manager),
            NUM_BUFFERS,
        ));
        let data_file = tmp.path().join("data");
        let mut page = Page::with_size(PAGE_SIZE);
        page.set_i32(0, INITIAL_VALUE).unwrap();
        for _ in 0..2 {
            file_manager.append_page_with(&data_file, &page).unwrap();
        }

        Self {
            file_manager,
            log_manager,
            buffer_manager,
            lock_table: Arc::new(LockTable::with_max_wait(lock_wait)),
            next_tx_num: AtomicU32::new(0),
            data_file,
            log_file,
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
        self.page_at(0)
    }

    fn page_at(&self, block: u64) -> PageId {
        PageId::new(self.data_file.clone(), block)
    }

    /// Reads offset 0 of the page through the buffer pool, bypassing locks.
    fn value_in_buffer_pool(&self, block: u64) -> i32 {
        let buffer = self.buffer_manager.pin(&self.page_at(block)).unwrap();
        buffer.lock().unwrap().contents().get_i32(0).unwrap()
    }

    fn value_on_disk(&self) -> i32 {
        let mut page = Page::with_size(PAGE_SIZE);
        self.file_manager.read(&self.page(), &mut page).unwrap();
        page.get_i32(0).unwrap()
    }

    /// Returns the log records that are on disk, newest first, by reading the
    /// log file with a second log manager.
    fn records_on_disk(&self) -> Vec<LogRecord> {
        LogManager::new(Arc::clone(&self.file_manager), &self.log_file)
            .unwrap()
            .records()
            .unwrap()
            .map(|bytes| LogRecord::decode(&bytes).unwrap())
            .collect()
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
fn rollback_restores_old_strings() {
    let db = Db::new(LONG_WAIT);
    let mut tx = db.begin();
    tx.pin(&db.page()).unwrap();
    tx.set_string(&db.page(), 20, "hi", true).unwrap();
    tx.set_string(&db.page(), 20, "hello", true).unwrap();

    tx.rollback().unwrap();

    let mut page = Page::with_size(PAGE_SIZE);
    db.file_manager.read(&db.page(), &mut page).unwrap();
    assert_eq!(page.get_string(20).unwrap(), "");
}

#[test]
fn rollback_does_not_undo_earlier_committed_transactions() {
    let db = Db::new(LONG_WAIT);
    let mut committed = db.begin();
    committed.pin(&db.page_at(1)).unwrap();
    committed.set_int(&db.page_at(1), 0, 11, true).unwrap();
    committed.commit().unwrap();

    let mut rolled_back = db.begin();
    rolled_back.pin(&db.page()).unwrap();
    rolled_back.set_int(&db.page(), 0, 22, true).unwrap();
    rolled_back.rollback().unwrap();

    assert_eq!(db.value_in_buffer_pool(1), 11);
    assert_eq!(db.value_in_buffer_pool(0), INITIAL_VALUE);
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

#[test]
fn recover_undoes_only_the_changes_of_unfinished_transactions() {
    let db = Db::new(LONG_WAIT);
    let (first, second) = (db.page_at(0), db.page_at(1));

    let mut rolled_back = db.begin();
    rolled_back.pin(&first).unwrap();
    rolled_back.set_int(&first, 0, 33, true).unwrap();
    rolled_back.rollback().unwrap();

    let mut committed = db.begin();
    committed.pin(&first).unwrap();
    committed.set_int(&first, 0, 11, true).unwrap();
    committed.commit().unwrap();

    let mut unfinished = db.begin();
    unfinished.pin(&second).unwrap();
    unfinished.set_int(&second, 0, 22, true).unwrap();

    db.begin().recover().unwrap();

    // Undoing the rolled-back change again would restore `INITIAL_VALUE`.
    assert_eq!(db.value_in_buffer_pool(0), 11);
    assert_eq!(db.value_in_buffer_pool(1), INITIAL_VALUE);
}

#[test]
fn recover_stops_at_the_last_checkpoint() {
    let db = Db::new(LONG_WAIT);
    let page = db.page_at(1);
    let mut unfinished = db.begin();
    unfinished.pin(&page).unwrap();
    unfinished.set_int(&page, 0, 22, true).unwrap();
    db.begin().recover().unwrap(); // writes a checkpoint

    // A change that is not logged, so only undoing the record from before the
    // checkpoint could revert it.
    {
        let buffer = db.buffer_manager.pin(&page).unwrap();
        buffer
            .lock()
            .unwrap()
            .contents_mut()
            .set_i32(0, 99)
            .unwrap();
    }
    db.begin().recover().unwrap();

    assert_eq!(db.value_in_buffer_pool(1), 99);
}

#[test]
fn transactions_log_their_operations() {
    let db = Db::new(LONG_WAIT);
    let page = db.page();
    let mut tx = db.begin();
    tx.pin(&page).unwrap();
    tx.set_int(&page, 0, 42, true).unwrap();
    tx.set_string(&page, 20, "hi", true).unwrap();
    tx.set_string(&page, 20, "hello", true).unwrap();
    tx.commit().unwrap();
    db.begin().rollback().unwrap();
    db.begin().recover().unwrap();

    let set_string = |old_value: &str| LogRecord::SetString {
        tx_num: TxNum::new(1),
        page_id: page.clone(),
        offset: 20,
        old_value: old_value.to_string(),
    };
    let expected = vec![
        LogRecord::Start {
            tx_num: TxNum::new(1),
        },
        LogRecord::SetI32 {
            tx_num: TxNum::new(1),
            page_id: page.clone(),
            offset: 0,
            old_value: INITIAL_VALUE,
        },
        set_string(""),
        set_string("hi"),
        LogRecord::Commit {
            tx_num: TxNum::new(1),
        },
        LogRecord::Start {
            tx_num: TxNum::new(2),
        },
        LogRecord::Rollback {
            tx_num: TxNum::new(2),
        },
        LogRecord::Start {
            tx_num: TxNum::new(3),
        },
        LogRecord::Checkpoint,
    ];
    let mut records: Vec<LogRecord> = db
        .log_manager
        .records()
        .unwrap()
        .map(|bytes| LogRecord::decode(&bytes).unwrap())
        .collect();
    records.reverse();
    assert_eq!(records, expected);
}

#[test]
fn a_logged_change_reaches_the_log_before_the_page_reaches_the_disk() {
    type Change = fn(&mut Transaction, &PageId) -> anyhow::Result<()>;
    let changes: [(&str, Change); 2] = [
        ("set_int", |tx, page| tx.set_int(page, 0, 42, true)),
        ("set_string", |tx, page| tx.set_string(page, 20, "hi", true)),
    ];

    for (name, change) in changes {
        let db = Db::new(LONG_WAIT);
        let mut tx = db.begin();
        tx.pin(&db.page()).unwrap();
        change(&mut tx, &db.page()).unwrap();
        assert!(
            db.records_on_disk().is_empty(),
            "{name}: log not flushed yet"
        );

        db.buffer_manager.flush_all(TxNum::new(1)).unwrap();

        let records = db.records_on_disk();
        assert!(
            matches!(
                records.first(),
                Some(LogRecord::SetI32 { .. } | LogRecord::SetString { .. })
            ),
            "{name}: the change is the newest record on disk, got {records:?}"
        );
    }
}
