use std::{collections::HashMap, sync::Arc, time::Duration};

use proptest::{collection::vec, prelude::*};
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

// --- properties ---------------------------------------------------------------

const TRANSACTIONS: usize = 3;
const PAGES: u64 = 3;

#[derive(Debug, Clone, Copy)]
enum Op {
    SLock(usize, u64),
    XLock(usize, u64),
    Release(usize),
}

fn any_op() -> impl Strategy<Value = Op> {
    prop_oneof![
        3 => (0..TRANSACTIONS, 0..PAGES).prop_map(|(tx, block)| Op::SLock(tx, block)),
        3 => (0..TRANSACTIONS, 0..PAGES).prop_map(|(tx, block)| Op::XLock(tx, block)),
        1 => (0..TRANSACTIONS).prop_map(Op::Release),
    ]
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Shared,
    Exclusive,
}

/// The locks each transaction should hold.
#[derive(Default)]
struct Model {
    held: [HashMap<u64, Mode>; TRANSACTIONS],
}

impl Model {
    /// The locks other transactions hold on the page.
    fn others(&self, tx: usize, block: u64) -> impl Iterator<Item = Mode> + '_ {
        self.held
            .iter()
            .enumerate()
            .filter(move |(other, _)| *other != tx)
            .filter_map(move |(_, locks)| locks.get(&block).copied())
    }

    /// Applies `s_lock` and returns whether it should succeed.
    fn s_lock(&mut self, tx: usize, block: u64) -> bool {
        if self.held[tx].contains_key(&block) {
            return true;
        }
        if self.others(tx, block).any(|mode| mode == Mode::Exclusive) {
            return false;
        }
        self.held[tx].insert(block, Mode::Shared);
        true
    }

    /// Applies `x_lock` and returns whether it should succeed. If only the
    /// shared lock it takes first is granted, the transaction keeps it.
    fn x_lock(&mut self, tx: usize, block: u64) -> bool {
        if self.held[tx].get(&block) == Some(&Mode::Exclusive) {
            return true;
        }
        if !self.s_lock(tx, block) || self.others(tx, block).next().is_some() {
            return false;
        }
        self.held[tx].insert(block, Mode::Exclusive);
        true
    }

    fn release(&mut self, tx: usize) {
        self.held[tx].clear();
    }
}

proptest! {
    #[test]
    fn lock_requests_succeed_exactly_when_no_other_transaction_conflicts(
        ops in vec(any_op(), 0..40),
    ) {
        // Without waiting, a conflicting request fails at once.
        let lock_table = Arc::new(LockTable::with_max_wait(Duration::ZERO));
        let mut txs: [ConcurrencyManager; TRANSACTIONS] =
            std::array::from_fn(|_| ConcurrencyManager::new(Arc::clone(&lock_table)));
        let mut model = Model::default();

        for op in ops {
            let (result, expected) = match op {
                Op::SLock(tx, block) => (txs[tx].s_lock(&page(block)), model.s_lock(tx, block)),
                Op::XLock(tx, block) => (txs[tx].x_lock(&page(block)), model.x_lock(tx, block)),
                Op::Release(tx) => {
                    model.release(tx);
                    (txs[tx].release(), true)
                }
            };
            match result {
                Ok(()) => prop_assert!(expected, "{op:?} should have failed"),
                Err(err) => prop_assert!(!expected && is_lock_abort(&err), "{op:?} failed: {err}"),
            }
        }

        for tx in &mut txs {
            tx.release().unwrap();
        }
        let mut other = ConcurrencyManager::new(lock_table);
        for block in 0..PAGES {
            other.x_lock(&page(block)).unwrap();
        }
    }
}
