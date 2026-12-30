use std::{sync::Arc, time::Duration};

use rimple::{
    file::PageId,
    tx::concurrency::{
        lock_table::{LockTable, LockTableError},
        manager::ConcurrencyManager,
    },
};

const SHORT_WAIT: Duration = Duration::from_millis(50);

fn page(block: u64) -> PageId {
    PageId::new("testfile".into(), block)
}

/// Creates the concurrency managers of `N` transactions sharing one lock table.
fn transactions<const N: usize>() -> [ConcurrencyManager; N] {
    let lock_table = Arc::new(LockTable::with_max_wait(SHORT_WAIT));
    std::array::from_fn(|_| ConcurrencyManager::new(Arc::clone(&lock_table)))
}

fn is_lock_abort(err: &anyhow::Error) -> bool {
    matches!(
        err.downcast_ref::<LockTableError>(),
        Some(LockTableError::LockAbort { .. })
    )
}

#[test]
fn shared_locks_of_different_transactions_coexist() {
    let [mut a, mut b] = transactions();

    a.s_lock(&page(1)).unwrap();
    b.s_lock(&page(1)).unwrap();
}

#[test]
fn x_lock_upgrades_a_shared_lock_the_transaction_holds() {
    let [mut a, mut b] = transactions();
    a.s_lock(&page(1)).unwrap();

    a.x_lock(&page(1)).unwrap();

    assert!(is_lock_abort(&b.s_lock(&page(1)).unwrap_err()));
}

#[test]
fn locking_a_page_again_does_not_take_another_lock() {
    let [mut a, mut b] = transactions();
    a.s_lock(&page(1)).unwrap();
    a.s_lock(&page(1)).unwrap();

    a.release().unwrap();

    // A second shared lock in the table would still be held now.
    b.x_lock(&page(1)).unwrap();
}

#[test]
fn shared_lock_after_exclusive_lock_keeps_the_exclusive_lock() {
    let [mut a, mut b] = transactions();
    a.x_lock(&page(1)).unwrap();

    a.s_lock(&page(1)).unwrap();

    assert!(is_lock_abort(&b.s_lock(&page(1)).unwrap_err()));
}

#[test]
fn x_lock_fails_while_another_transaction_holds_a_shared_lock() {
    let [mut a, mut b] = transactions();
    a.s_lock(&page(1)).unwrap();
    b.s_lock(&page(1)).unwrap();

    assert!(is_lock_abort(&a.x_lock(&page(1)).unwrap_err()));
}

#[test]
fn a_failed_upgrade_keeps_the_shared_lock_until_release() {
    let [mut a, mut b, mut c] = transactions();
    a.s_lock(&page(1)).unwrap();
    b.s_lock(&page(1)).unwrap();
    a.x_lock(&page(1)).unwrap_err();

    b.release().unwrap();
    assert!(
        is_lock_abort(&c.x_lock(&page(1)).unwrap_err()),
        "`a` still holds a shared lock"
    );

    a.release().unwrap();
    c.x_lock(&page(1)).unwrap();
}

#[test]
fn release_frees_all_locks_of_the_transaction() {
    let [mut a, mut b] = transactions();
    a.s_lock(&page(1)).unwrap();
    a.x_lock(&page(2)).unwrap();

    a.release().unwrap();

    b.x_lock(&page(1)).unwrap();
    b.x_lock(&page(2)).unwrap();
}

#[test]
fn release_without_locks_does_nothing() {
    let [mut a] = transactions();
    a.release().unwrap();
    a.s_lock(&page(1)).unwrap();
    a.release().unwrap();
    a.release().unwrap();
}
