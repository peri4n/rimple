use std::sync::Arc;

use proptest::{collection::vec, prelude::*, sample::Index};
use rimple::file::{FileManager, Page};
use rimple::log::{
    Lsn,
    manager::{LogError, LogManager},
};
use tempfile::TempDir;

fn temp_log_manager(page_size: usize) -> (LogManager, TempDir) {
    let tmp = tempfile::tempdir().expect("Failed to create temp dir");
    let fm = FileManager::new(&tmp, page_size).expect("Failed to create FileManager");
    let lm = LogManager::new(Arc::new(fm), tmp.path().join("logfile"))
        .expect("Failed to create LogManager");
    (lm, tmp)
}

/// Bytes a string occupies in a page: 4-byte length prefix plus the UTF-8 bytes.
fn max_length(s: &str) -> usize {
    std::mem::size_of::<i32>() + s.len()
}

fn mk_record(s: &str, i: i32) -> Vec<u8> {
    let npos = max_length(s);
    let mut page = Page::with_size(npos + std::mem::size_of::<i32>());
    page.set_string(0, s).unwrap();
    page.set_i32(npos, i).unwrap();
    page.content().to_vec()
}

fn parse_entry(bytes: &[u8]) -> (String, i32) {
    let page = Page::with_bytes(bytes);
    let s = page.get_string(0).unwrap();
    let i = page.get_i32(max_length(&s)).unwrap();
    (s, i)
}

#[test]
fn empty_log_iterates_nothing() {
    let (log, _tmp) = temp_log_manager(4096);
    let items: Vec<_> = log.records().unwrap().collect();
    assert!(items.is_empty());
}

#[test]
fn iter_sees_records_that_were_not_flushed() {
    let (lm, _tmp) = temp_log_manager(4096);
    for i in 1..=3 {
        lm.append(&mk_record("rec", i)).unwrap();
    }

    let got: Vec<_> = lm.records().unwrap().map(|e| parse_entry(&e)).collect();

    let exp: Vec<_> = (1..=3).rev().map(|i| ("rec".to_string(), i)).collect();
    assert_eq!(got, exp);
}

#[test]
fn iter_sees_unflushed_records_on_the_newest_of_several_pages() {
    let (lm, _tmp) = temp_log_manager(128);
    // 6 records fit into a 128 byte page, so 8 records leave 2 unflushed on page 2.
    for i in 1..=8 {
        lm.append(&mk_record(&format!("rec{i:03}"), i)).unwrap();
    }

    let got: Vec<_> = lm.records().unwrap().map(|e| parse_entry(&e).1).collect();

    assert_eq!(got, (1..=8).rev().collect::<Vec<_>>());
}

#[test]
fn iter_makes_unflushed_records_durable() {
    let (lm, tmp) = temp_log_manager(4096);
    lm.append(&mk_record("rec", 1)).unwrap();
    let _ = lm.records().unwrap();

    let reopened = LogManager::new(
        Arc::new(FileManager::new(tmp.path(), 4096).unwrap()),
        tmp.path().join("logfile"),
    )
    .unwrap();
    let got: Vec<_> = reopened
        .records()
        .unwrap()
        .map(|e| parse_entry(&e))
        .collect();
    assert_eq!(got, vec![("rec".to_string(), 1)]);
}

#[test]
fn append_and_iter_single_page() {
    let (lm, _tmp) = temp_log_manager(4096);
    let mut last_lsn = Lsn::new(0);
    for i in 1..=5 {
        last_lsn = lm
            .append(&mk_record(&format!("rec{:03}", i), 1000 + i))
            .unwrap();
        assert_eq!(last_lsn, Lsn::new(u64::try_from(i).unwrap()));
    }
    lm.flush(last_lsn).unwrap();

    let got: Vec<_> = lm.records().unwrap().map(|e| parse_entry(&e)).collect();

    let exp: Vec<_> = (1..=5)
        .rev()
        .map(|i| (format!("rec{:03}", i), 1000 + i))
        .collect();
    assert_eq!(got, exp);
}

#[test]
fn append_across_pages_iterates_newest_page_first() {
    let (lm, _tmp) = temp_log_manager(128);

    // Each record ~18 bytes in page; 6 fit in 128 -> force 2 pages with 12 records
    let mut last_lsn = Lsn::new(0);
    for i in 1..=12 {
        last_lsn = lm
            .append(&mk_record(&format!("rec{:03}", i), 2000 + i))
            .unwrap();
    }
    lm.flush(last_lsn).unwrap();

    let got: Vec<_> = lm.records().unwrap().map(|e| parse_entry(&e).0).collect();

    // Expect reverse chronological: 12..7 then 6..1
    let mut exp: Vec<String> = (7..=12).rev().map(|i| format!("rec{:03}", i)).collect();
    exp.extend((1..=6).rev().map(|i| format!("rec{:03}", i)));
    assert_eq!(got, exp);
}

#[test]
fn concurrent_appends_get_unique_lsns_and_are_all_stored() {
    const THREADS: i32 = 4;
    const PER_THREAD: i32 = 25;

    let (lm, _tmp) = temp_log_manager(256);
    let lm = Arc::new(lm);

    let handles: Vec<_> = (0..THREADS)
        .map(|t| {
            let lm = Arc::clone(&lm);
            std::thread::spawn(move || {
                (0..PER_THREAD)
                    .map(|i| lm.append(&mk_record(&format!("t{t}"), i)).unwrap())
                    .collect::<Vec<_>>()
            })
        })
        .collect();

    let mut lsns: Vec<Lsn> = handles
        .into_iter()
        .flat_map(|h| h.join().unwrap())
        .collect();
    lsns.sort_unstable();
    let total = u64::try_from(THREADS * PER_THREAD).unwrap();
    assert_eq!(lsns, (1..=total).map(Lsn::new).collect::<Vec<_>>());

    lm.flush(Lsn::new(total)).unwrap();
    let mut got: Vec<_> = lm.records().unwrap().map(|e| parse_entry(&e)).collect();
    got.sort();
    let mut exp: Vec<_> = (0..THREADS)
        .flat_map(|t| (0..PER_THREAD).map(move |i| (format!("t{t}"), i)))
        .collect();
    exp.sort();
    assert_eq!(got, exp);
}

#[test]
fn flush_persists_records_across_reopen() {
    let (lm, tmp) = temp_log_manager(4096);
    let mut last_lsn = Lsn::new(0);
    for i in 1..=3 {
        last_lsn = lm
            .append(&mk_record(&format!("rec{:03}", i), 3000 + i))
            .unwrap();
    }
    lm.flush(last_lsn).unwrap();

    let lm2 = LogManager::new(
        Arc::new(FileManager::new(tmp.path(), 4096).unwrap()),
        tmp.path().join("logfile"),
    )
    .unwrap();
    let got: Vec<_> = lm2.records().unwrap().map(|e| parse_entry(&e)).collect();
    let exp: Vec<_> = (1..=3)
        .rev()
        .map(|i| (format!("rec{:03}", i), 3000 + i))
        .collect();
    assert_eq!(got, exp);
}

#[test]
fn largest_record_that_fits_is_accepted_and_one_byte_more_is_rejected() {
    // 64 bytes minus the boundary and the record's length prefix.
    let max = 64 - 8;
    let (lm, _tmp) = temp_log_manager(64);

    let err = lm.append(&vec![1; max + 1]).unwrap_err();
    assert!(matches!(
        err.downcast_ref::<LogError>(),
        Some(&LogError::RecordTooLarge { size: 57, max: 56 })
    ));
    lm.append(&vec![2; max]).unwrap();

    assert_eq!(
        lm.records().unwrap().collect::<Vec<_>>(),
        vec![vec![2; max]]
    );
}

// --- damaged or incomplete log pages ----------------------------------------

/// Builds a log page that holds the given records, newest last, the way
/// `LogManager` lays them out.
fn log_page_with(page_size: usize, records: &[Vec<u8>]) -> Page {
    let mut page = Page::with_size(page_size);
    let mut boundary = page_size;
    for record in records {
        boundary -= std::mem::size_of::<i32>() + record.len();
        page.set_bytes(boundary, record).unwrap();
    }
    page.set_i32(0, i32::try_from(boundary).unwrap()).unwrap();
    page
}

/// Writes a log with three records ("old", 1..=3) on the first page and
/// returns the log file path.
fn write_old_log(dir: &std::path::Path) -> std::path::PathBuf {
    let path = dir.join("logfile");
    let lm = LogManager::new(Arc::new(FileManager::new(dir, 4096).unwrap()), &path).unwrap();
    for i in 1..=3 {
        lm.append(&mk_record("old", i)).unwrap();
    }
    lm.flush(Lsn::new(3)).unwrap();
    path
}

fn old_records() -> Vec<(String, i32)> {
    (1..=3).rev().map(|i| ("old".to_string(), i)).collect()
}

#[test]
fn zeroed_last_page_is_treated_as_empty() {
    let tmp = tempfile::tempdir().unwrap();
    let path = write_old_log(tmp.path());
    // A crash right after a new log page was allocated leaves it all zeros.
    let fm = Arc::new(FileManager::new(tmp.path(), 4096).unwrap());
    fm.append_page(&path).unwrap();

    let lm = LogManager::new(fm, &path).unwrap();
    let got: Vec<_> = lm.records().unwrap().map(|e| parse_entry(&e)).collect();
    assert_eq!(got, old_records());

    lm.append(&mk_record("new", 4)).unwrap();
    let got: Vec<_> = lm.records().unwrap().map(|e| parse_entry(&e)).collect();
    let mut exp = vec![("new".to_string(), 4)];
    exp.extend(old_records());
    assert_eq!(got, exp);
}

#[test]
fn several_empty_pages_are_skipped_while_iterating() {
    let tmp = tempfile::tempdir().unwrap();
    let path = write_old_log(tmp.path());
    let fm = Arc::new(FileManager::new(tmp.path(), 4096).unwrap());
    fm.append_page(&path).unwrap();
    fm.append_page(&path).unwrap();

    let lm = LogManager::new(fm, &path).unwrap();
    let got: Vec<_> = lm.records().unwrap().map(|e| parse_entry(&e)).collect();
    assert_eq!(got, old_records());
}

#[test]
fn invalid_boundary_on_an_older_page_ends_iteration() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("logfile");
    let fm = Arc::new(FileManager::new(tmp.path(), 4096).unwrap());
    let mut broken = Page::with_size(4096);
    broken.set_i32(0, -1).unwrap();
    fm.write(&rimple::file::PageId::new(path.clone(), 0), &broken)
        .unwrap();
    let valid = log_page_with(4096, &[mk_record("new", 1)]);
    fm.write(&rimple::file::PageId::new(path.clone(), 1), &valid)
        .unwrap();

    let lm = LogManager::new(fm, &path).unwrap();
    let got: Vec<_> = lm.records().unwrap().map(|e| parse_entry(&e)).collect();
    assert_eq!(got, vec![("new".to_string(), 1)]);
}

#[test]
fn invalid_boundary_on_the_current_page_is_an_error() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("logfile");
    let fm = Arc::new(FileManager::new(tmp.path(), 4096).unwrap());
    let mut broken = Page::with_size(4096);
    broken.set_i32(0, 4097).unwrap();
    fm.write(&rimple::file::PageId::new(path.clone(), 0), &broken)
        .unwrap();

    let lm = LogManager::new(fm, &path).unwrap();
    assert!(lm.records().is_err());
    assert!(lm.append(&mk_record("new", 1)).is_err());
}

#[test]
fn record_length_beyond_the_page_ends_iteration() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("logfile");
    let fm = Arc::new(FileManager::new(tmp.path(), 4096).unwrap());
    let mut page = log_page_with(4096, &[mk_record("old", 1), mk_record("new", 2)]);
    // Corrupt the length prefix of the older record.
    let newest = usize::try_from(page.get_i32(0).unwrap()).unwrap();
    let older = newest + std::mem::size_of::<i32>() + mk_record("new", 2).len();
    page.set_i32(older, 100_000).unwrap();
    fm.write(&rimple::file::PageId::new(path.clone(), 0), &page)
        .unwrap();

    let lm = LogManager::new(fm, &path).unwrap();
    let got: Vec<_> = lm.records().unwrap().map(|e| parse_entry(&e)).collect();
    assert_eq!(got, vec![("new".to_string(), 2)]);
}

#[test]
fn iteration_stays_ended_after_a_damaged_page() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("logfile");
    let fm = Arc::new(FileManager::new(tmp.path(), 4096).unwrap());
    let page_id = |block| rimple::file::PageId::new(path.clone(), block);
    fm.write(&page_id(0), &log_page_with(4096, &[mk_record("oldest", 1)]))
        .unwrap();
    let mut broken = Page::with_size(4096);
    broken.set_i32(0, -1).unwrap();
    fm.write(&page_id(1), &broken).unwrap();
    fm.write(&page_id(2), &log_page_with(4096, &[mk_record("newest", 2)]))
        .unwrap();

    let lm = LogManager::new(fm, &path).unwrap();
    let mut records = lm.records().unwrap();

    assert_eq!(
        parse_entry(&records.next().unwrap()),
        ("newest".to_string(), 2)
    );
    // The damaged page ends the iteration; the records before it are not
    // returned on later calls either.
    assert!(records.next().is_none());
    assert!(records.next().is_none());
}

// --- properties ---------------------------------------------------------------

/// Bytes a log page needs besides a record: the boundary and the record's
/// length prefix.
const OVERHEAD: usize = 2 * std::mem::size_of::<i32>();

/// A page size and records that each fit on an empty log page of that size.
fn page_size_and_records(max_records: usize) -> impl Strategy<Value = (usize, Vec<Vec<u8>>)> {
    (OVERHEAD..=128usize).prop_flat_map(move |page_size| {
        let record = vec(any::<u8>(), 0..=page_size - OVERHEAD);
        (Just(page_size), vec(record, 0..=max_records))
    })
}

fn reopen(tmp: &TempDir, page_size: usize) -> LogManager {
    LogManager::new(
        Arc::new(FileManager::new(tmp.path(), page_size).unwrap()),
        tmp.path().join("logfile"),
    )
    .unwrap()
}

fn newest_first(records: &[Vec<u8>]) -> Vec<Vec<u8>> {
    records.iter().rev().cloned().collect()
}

/// Lays out records on log pages the way `LogManager` does: newest last,
/// starting a new page when the next record does not fit.
fn log_file_with(page_size: usize, records: &[Vec<u8>]) -> Vec<u8> {
    let mut pages: Vec<Vec<Vec<u8>>> = vec![vec![]];
    let mut free = page_size - std::mem::size_of::<i32>();
    for record in records {
        let needed = std::mem::size_of::<i32>() + record.len();
        if needed > free {
            pages.push(vec![]);
            free = page_size - std::mem::size_of::<i32>();
        }
        free -= needed;
        pages.last_mut().unwrap().push(record.clone());
    }
    pages
        .iter()
        .flat_map(|records| log_page_with(page_size, records).content().to_vec())
        .collect()
}

proptest! {
    // Every new log page is synced to disk, so keep the number of cases low.
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn records_returns_every_appended_record_newest_first(
        (page_size, records) in page_size_and_records(12),
        reopen_at in any::<Index>(),
    ) {
        let (lm, tmp) = temp_log_manager(page_size);
        let (before, after) = records.split_at(reopen_at.index(records.len() + 1));

        let lsns: Vec<_> = before.iter().map(|record| lm.append(record).unwrap()).collect();
        prop_assert!(lsns.is_sorted_by(|a, b| a < b), "{lsns:?}");
        prop_assert_eq!(lm.records().unwrap().collect::<Vec<_>>(), newest_first(before));
        drop(lm);

        let lm = reopen(&tmp, page_size);
        let lsns: Vec<_> = after.iter().map(|record| lm.append(record).unwrap()).collect();
        prop_assert!(lsns.is_sorted_by(|a, b| a < b), "{lsns:?}");
        prop_assert_eq!(lm.records().unwrap().collect::<Vec<_>>(), newest_first(&records));
    }

    #[test]
    fn records_too_large_for_a_page_are_rejected_without_changing_the_log(
        (page_size, records) in page_size_and_records(4),
        excess in 1usize..=16,
    ) {
        let (lm, _tmp) = temp_log_manager(page_size);
        for record in &records {
            lm.append(record).unwrap();
        }

        let size = page_size - OVERHEAD + excess;
        let err = lm.append(&vec![0xAB; size]).unwrap_err();
        prop_assert!(
            matches!(
                err.downcast_ref::<LogError>(),
                Some(&LogError::RecordTooLarge { size: s, max }) if s == size && max == page_size - OVERHEAD
            ),
            "unexpected {err:?}"
        );

        lm.append(&[]).unwrap();
        let expected = [records.clone(), vec![vec![]]].concat();
        prop_assert_eq!(lm.records().unwrap().collect::<Vec<_>>(), newest_first(&expected));
    }
}

proptest! {
    #[test]
    fn reading_a_damaged_log_never_panics(
        (page_size, records) in page_size_and_records(12),
        damage in vec((any::<Index>(), any::<u8>()), 0..8),
    ) {
        let mut file = log_file_with(page_size, &records);
        for (index, byte) in &damage {
            let position = index.index(file.len());
            file[position] = *byte;
        }
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("logfile"), &file).unwrap();

        if let Ok(records) = reopen(&tmp, page_size).records() {
            // Every record takes at least its 4-byte length prefix.
            let max_records = file.len() / 4;
            prop_assert!(records.take(max_records + 1).count() <= max_records);
        }
    }
}
