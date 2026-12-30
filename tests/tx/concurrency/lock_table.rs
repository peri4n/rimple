use std::{
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use rimple::{
    file::PageId,
    tx::concurrency::lock_table::{LockTable, LockTableError},
};

const LONG_WAIT: Duration = Duration::from_secs(5);
const SHORT_WAIT: Duration = Duration::from_millis(50);

fn page(block: u64) -> PageId {
    PageId::new("testfile".into(), block)
}

fn is_lock_abort(err: &anyhow::Error) -> bool {
    matches!(
        err.downcast_ref::<LockTableError>(),
        Some(LockTableError::LockAbort { .. })
    )
}

#[test]
fn multiple_shared_locks_are_allowed() {
    let table = LockTable::with_max_wait(SHORT_WAIT);
    table.s_lock(&page(1)).unwrap();
    table.s_lock(&page(1)).unwrap();
    table.s_lock(&page(2)).unwrap();
}

#[test]
fn exclusive_lock_blocks_shared_locks_until_it_is_released() {
    let table = LockTable::with_max_wait(SHORT_WAIT);
    table.s_lock(&page(1)).unwrap();
    table.x_lock(&page(1)).unwrap();

    let err = table.s_lock(&page(1)).unwrap_err();
    assert!(is_lock_abort(&err));

    table.unlock(&page(1)).unwrap();
    table.s_lock(&page(1)).unwrap();
}

#[test]
fn lock_request_gives_up_after_the_maximum_wait() {
    let table = LockTable::with_max_wait(SHORT_WAIT);
    table.s_lock(&page(1)).unwrap();
    table.x_lock(&page(1)).unwrap();

    let start = Instant::now();
    let err = table.s_lock(&page(1)).unwrap_err();

    assert!(is_lock_abort(&err));
    assert!(start.elapsed() >= SHORT_WAIT);
}

#[test]
fn shared_lock_waits_until_another_thread_releases_the_exclusive_lock() {
    let table = Arc::new(LockTable::with_max_wait(LONG_WAIT));
    table.s_lock(&page(1)).unwrap();
    table.x_lock(&page(1)).unwrap();

    let waiter = {
        let table = Arc::clone(&table);
        thread::spawn(move || table.s_lock(&page(1)))
    };

    thread::sleep(SHORT_WAIT);
    assert!(
        !waiter.is_finished(),
        "s_lock should wait for the exclusive lock"
    );
    table.unlock(&page(1)).unwrap();
    waiter.join().unwrap().unwrap();
}

#[test]
fn exclusive_lock_waits_until_the_other_shared_locks_are_released() {
    let table = Arc::new(LockTable::with_max_wait(LONG_WAIT));
    table.s_lock(&page(1)).unwrap(); // held by another transaction
    table.s_lock(&page(1)).unwrap(); // held by the transaction that wants the x-lock

    let waiter = {
        let table = Arc::clone(&table);
        thread::spawn(move || table.x_lock(&page(1)))
    };

    thread::sleep(SHORT_WAIT);
    assert!(
        !waiter.is_finished(),
        "x_lock should wait for the other shared lock"
    );
    table.unlock(&page(1)).unwrap();
    waiter.join().unwrap().unwrap();
}

#[test]
fn unlocking_a_page_that_is_not_locked_is_an_error() {
    let table = LockTable::with_max_wait(SHORT_WAIT);

    let err = table.unlock(&page(1)).unwrap_err();

    assert!(matches!(
        err.downcast_ref::<LockTableError>(),
        Some(LockTableError::NotLocked { .. })
    ));
}
