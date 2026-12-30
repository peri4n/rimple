use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use proptest::{collection::vec, prelude::*, sample::Index};
use rimple::{
    buffer::manager::{BufferError, BufferManager, PinnedBuffer},
    file::{FileManager, Page, PageId},
    log::{Lsn, manager::LogManager},
    tx::TxNum,
};
use tempfile::TempDir;

const PAGE_SIZE: usize = 512;
const LONG_WAIT: Duration = Duration::from_secs(5);
const SHORT_WAIT: Duration = Duration::from_millis(50);
const TX_1: TxNum = TxNum::new(1);
const TX_2: TxNum = TxNum::new(2);

struct Setup {
    file_manager: Arc<FileManager>,
    log_manager: Arc<LogManager>,
    buffer_manager: Arc<BufferManager>,
    data_file: PathBuf,
    log_file: PathBuf,
    _tmp: TempDir,
}

/// Creates a buffer manager and a data file with `pages` pages, where page
/// `n` stores the value `n` at offset 0.
fn setup(num_buffers: usize, max_wait: Duration, pages: u64) -> Setup {
    let tmp = tempfile::tempdir().unwrap();
    let file_manager = Arc::new(FileManager::new(tmp.path(), PAGE_SIZE).unwrap());
    let log_file = tmp.path().join("log");
    let log_manager = Arc::new(LogManager::new(Arc::clone(&file_manager), &log_file).unwrap());
    let data_file = tmp.path().join("data");
    for block in 0..pages {
        let mut page = Page::with_size(PAGE_SIZE);
        page.set_i32(0, i32::try_from(block).unwrap()).unwrap();
        file_manager.append_page_with(&data_file, &page).unwrap();
    }
    let buffer_manager = Arc::new(
        BufferManager::new(
            Arc::clone(&file_manager),
            Arc::clone(&log_manager),
            num_buffers,
        )
        .with_max_wait(max_wait),
    );
    Setup {
        file_manager,
        log_manager,
        buffer_manager,
        data_file,
        log_file,
        _tmp: tmp,
    }
}

impl Setup {
    fn page(&self, block: u64) -> PageId {
        PageId::new(self.data_file.clone(), block)
    }

    fn pin(&self, block: u64) -> PinnedBuffer {
        self.buffer_manager.pin(&self.page(block)).unwrap()
    }

    fn value_on_disk(&self, block: u64) -> i32 {
        let mut page = Page::with_size(PAGE_SIZE);
        self.file_manager
            .read(&self.page(block), &mut page)
            .unwrap();
        page.get_i32(0).unwrap()
    }

    /// Returns the log records that are on disk, newest first, by reading the
    /// log file with a second log manager.
    fn records_on_disk(&self) -> Vec<Vec<u8>> {
        LogManager::new(Arc::clone(&self.file_manager), &self.log_file)
            .unwrap()
            .records()
            .unwrap()
            .collect()
    }
}

fn modify(buffer: &PinnedBuffer, value: i32, tx_num: TxNum, lsn: Option<Lsn>) {
    let mut locked = buffer.lock().unwrap();
    locked.contents_mut().set_i32(0, value).unwrap();
    locked.set_modified(tx_num, lsn);
}

#[test]
fn pinning_a_page_loads_its_contents() {
    let s = setup(2, LONG_WAIT, 3);

    let buffer = s.pin(2);

    assert_eq!(buffer.page_id(), &s.page(2));
    assert_eq!(buffer.lock().unwrap().contents().get_i32(0).unwrap(), 2);
}

#[test]
fn pinning_the_same_page_twice_shares_one_buffer() {
    let s = setup(2, LONG_WAIT, 1);

    let first = s.pin(0);
    let second = s.pin(0);
    assert_eq!(s.buffer_manager.available().unwrap(), 1);

    first.lock().unwrap().contents_mut().set_i32(0, 42).unwrap();
    assert_eq!(second.lock().unwrap().contents().get_i32(0).unwrap(), 42);

    drop(first);
    assert_eq!(
        s.buffer_manager.available().unwrap(),
        1,
        "still pinned by `second`"
    );
    drop(second);
    assert_eq!(s.buffer_manager.available().unwrap(), 2);
}

#[test]
fn pin_times_out_when_all_buffers_stay_pinned() {
    let s = setup(2, SHORT_WAIT, 3);
    let _first = s.pin(0);
    let _second = s.pin(1);

    let start = Instant::now();
    let err = s.buffer_manager.pin(&s.page(2)).err().unwrap();

    assert!(start.elapsed() >= SHORT_WAIT);
    assert!(matches!(
        err.downcast_ref::<BufferError>(),
        Some(BufferError::Timeout(_))
    ));
}

#[test]
fn pin_waits_until_another_thread_unpins_a_buffer() {
    let s = setup(1, LONG_WAIT, 2);
    let held = s.pin(0);

    let buffer_manager = Arc::clone(&s.buffer_manager);
    let page = s.page(1);
    let waiter = thread::spawn(move || {
        let buffer = buffer_manager.pin(&page).unwrap();
        buffer.lock().unwrap().contents().get_i32(0).unwrap()
    });

    thread::sleep(SHORT_WAIT);
    assert!(
        !waiter.is_finished(),
        "pin should wait while the only buffer is pinned"
    );
    drop(held);
    assert_eq!(waiter.join().unwrap(), 1);
}

#[test]
fn modified_buffer_is_written_back_before_it_is_reused() {
    let s = setup(1, LONG_WAIT, 2);
    modify(&s.pin(0), 100, TX_1, None);
    assert_eq!(
        s.value_on_disk(0),
        0,
        "not written while it stays in the buffer"
    );

    let _other = s.pin(1);

    assert_eq!(s.value_on_disk(0), 100);
}

#[test]
fn flush_all_writes_only_the_buffers_of_the_given_transaction() {
    let s = setup(2, LONG_WAIT, 2);
    let first = s.pin(0);
    let second = s.pin(1);
    modify(&first, 10, TX_1, None);
    modify(&second, 20, TX_2, None);

    s.buffer_manager.flush_all(TX_1).unwrap();

    assert_eq!(s.value_on_disk(0), 10);
    assert_eq!(s.value_on_disk(1), 1);
}

#[test]
fn a_flushed_buffer_is_not_written_again() {
    let s = setup(1, LONG_WAIT, 1);
    let buffer = s.pin(0);
    modify(&buffer, 10, TX_1, None);
    s.buffer_manager.flush_all(TX_1).unwrap();

    // Change the page on disk behind the buffer manager's back.
    let mut page = Page::with_size(PAGE_SIZE);
    page.set_i32(0, 77).unwrap();
    s.file_manager.write(&s.page(0), &page).unwrap();
    s.buffer_manager.flush_all(TX_1).unwrap();

    assert_eq!(s.value_on_disk(0), 77);
}

#[test]
fn writing_back_a_buffer_first_flushes_the_log_up_to_its_lsn() {
    let s = setup(1, LONG_WAIT, 1);
    let lsn = s.log_manager.append(b"change").unwrap();
    modify(&s.pin(0), 10, TX_1, Some(lsn));
    assert_eq!(s.records_on_disk(), Vec::<Vec<u8>>::new());

    s.buffer_manager.flush_all(TX_1).unwrap();

    assert_eq!(s.records_on_disk(), vec![b"change".to_vec()]);
    assert_eq!(s.value_on_disk(0), 10);
}

#[test]
fn writing_back_a_buffer_with_only_unlogged_changes_does_not_flush_the_log() {
    let s = setup(1, LONG_WAIT, 1);
    s.log_manager.append(b"unrelated").unwrap();
    modify(&s.pin(0), 10, TX_1, None);

    s.buffer_manager.flush_all(TX_1).unwrap();

    assert_eq!(s.value_on_disk(0), 10);
    assert_eq!(s.records_on_disk(), Vec::<Vec<u8>>::new());
}

#[test]
fn an_unlogged_change_keeps_the_lsn_of_an_earlier_logged_change() {
    let s = setup(1, LONG_WAIT, 1);
    let lsn = s.log_manager.append(b"change").unwrap();
    let buffer = s.pin(0);
    modify(&buffer, 10, TX_1, Some(lsn));
    modify(&buffer, 20, TX_1, None);

    s.buffer_manager.flush_all(TX_1).unwrap();

    assert_eq!(s.records_on_disk(), vec![b"change".to_vec()]);
}

// --- properties ---------------------------------------------------------------

const POOL_SIZE: usize = 3;
const DATA_PAGES: u64 = 5;

#[derive(Debug, Clone, Copy)]
enum Op {
    Pin(u64),
    /// Drops one of the held pins.
    Unpin(Index),
    /// Writes a value through one of the held pins.
    Write(Index, i32),
    FlushAll,
}

fn any_op() -> impl Strategy<Value = Op> {
    prop_oneof![
        3 => (0..DATA_PAGES).prop_map(Op::Pin),
        2 => any::<Index>().prop_map(Op::Unpin),
        3 => (any::<Index>(), any::<i32>()).prop_map(|(pin, value)| Op::Write(pin, value)),
        1 => Just(Op::FlushAll),
    ]
}

fn read(buffer: &PinnedBuffer) -> i32 {
    buffer.lock().unwrap().contents().get_i32(0).unwrap()
}

fn pinned_pages(pins: &[(u64, PinnedBuffer)]) -> HashSet<u64> {
    pins.iter().map(|(block, _)| *block).collect()
}

proptest! {
    // Writing back a modified buffer syncs it to disk, so keep the number of cases low.
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn pages_keep_their_latest_values_however_buffers_are_reused(
        ops in vec(any_op(), 0..40),
    ) {
        // Without waiting, pinning fails at once when every buffer is pinned.
        let s = setup(POOL_SIZE, Duration::ZERO, DATA_PAGES);
        let mut values: HashMap<u64, i32> =
            (0..DATA_PAGES).map(|block| (block, i32::try_from(block).unwrap())).collect();
        let mut pins: Vec<(u64, PinnedBuffer)> = vec![];

        for op in ops {
            match op {
                Op::Pin(block) => {
                    let pinned = pinned_pages(&pins);
                    let can_pin = pinned.contains(&block) || pinned.len() < POOL_SIZE;
                    match s.buffer_manager.pin(&s.page(block)) {
                        Ok(buffer) => {
                            prop_assert!(can_pin, "{op:?} should have timed out");
                            pins.push((block, buffer));
                        }
                        Err(err) => prop_assert!(
                            !can_pin && matches!(err.downcast_ref(), Some(BufferError::Timeout(_))),
                            "{op:?} failed: {err}"
                        ),
                    }
                }
                Op::Unpin(pin) if !pins.is_empty() => {
                    pins.remove(pin.index(pins.len()));
                }
                Op::Write(pin, value) if !pins.is_empty() => {
                    let (block, buffer) = &pins[pin.index(pins.len())];
                    modify(buffer, value, TX_1, None);
                    values.insert(*block, value);
                }
                Op::FlushAll => {
                    s.buffer_manager.flush_all(TX_1).unwrap();
                    for (block, value) in &values {
                        prop_assert_eq!(s.value_on_disk(*block), *value, "page {}", block);
                    }
                }
                Op::Unpin(_) | Op::Write(..) => {}
            }

            for (block, buffer) in &pins {
                prop_assert_eq!(read(buffer), values[block], "page {} after {:?}", block, op);
            }
            let available = POOL_SIZE - pinned_pages(&pins).len();
            prop_assert_eq!(s.buffer_manager.available().unwrap(), available);
        }

        pins.clear();
        s.buffer_manager.flush_all(TX_1).unwrap();
        for (block, value) in &values {
            prop_assert_eq!(s.value_on_disk(*block), *value, "page {}", block);
        }
    }
}
