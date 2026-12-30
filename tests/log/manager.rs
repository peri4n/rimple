use std::sync::Arc;

use rimple::file::{FileManager, Page};
use rimple::log::manager::LogManager;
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
    page.set_integer(npos, i).unwrap();
    page.content().to_vec()
}

fn parse_entry(bytes: &[u8]) -> (String, i32) {
    let page = Page::with_bytes(bytes);
    let s = page.get_string(0).unwrap();
    let i = page.get_integer(max_length(&s)).unwrap();
    (s, i)
}

#[test]
fn empty_log_iterates_nothing() {
    let (log, _tmp) = temp_log_manager(4096);
    let items: Vec<_> = log.iter().unwrap().collect();
    assert!(items.is_empty());
}

#[test]
fn iter_sees_records_that_were_not_flushed() {
    let (lm, _tmp) = temp_log_manager(4096);
    for i in 1..=3 {
        lm.append(&mk_record("rec", i)).unwrap();
    }

    let got: Vec<_> = lm.iter().unwrap().map(|e| parse_entry(&e)).collect();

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

    let got: Vec<_> = lm.iter().unwrap().map(|e| parse_entry(&e).1).collect();

    assert_eq!(got, (1..=8).rev().collect::<Vec<_>>());
}

#[test]
fn iter_makes_unflushed_records_durable() {
    let (lm, tmp) = temp_log_manager(4096);
    lm.append(&mk_record("rec", 1)).unwrap();
    let _ = lm.iter().unwrap();

    let reopened = LogManager::new(
        Arc::new(FileManager::new(tmp.path(), 4096).unwrap()),
        tmp.path().join("logfile"),
    )
    .unwrap();
    let got: Vec<_> = reopened.iter().unwrap().map(|e| parse_entry(&e)).collect();
    assert_eq!(got, vec![("rec".to_string(), 1)]);
}

#[test]
fn append_and_iter_single_page() {
    let (lm, _tmp) = temp_log_manager(4096);
    let mut last_lsn = 0;
    for i in 1..=5 {
        last_lsn = lm
            .append(&mk_record(&format!("rec{:03}", i), 1000 + i))
            .unwrap();
        assert_eq!(last_lsn, i as usize);
    }
    lm.flush(last_lsn).unwrap();

    let got: Vec<_> = lm
        .iter()
        .unwrap()
        .map(|e| parse_entry(&e))
        .collect();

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
    let mut last_lsn = 0;
    for i in 1..=12 {
        last_lsn = lm
            .append(&mk_record(&format!("rec{:03}", i), 2000 + i))
            .unwrap();
    }
    lm.flush(last_lsn).unwrap();

    let got: Vec<_> = lm
        .iter()
        .unwrap()
        .map(|e| parse_entry(&e).0)
        .collect();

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

    let mut lsns: Vec<usize> = handles
        .into_iter()
        .flat_map(|h| h.join().unwrap())
        .collect();
    lsns.sort_unstable();
    let total = (THREADS * PER_THREAD) as usize;
    assert_eq!(lsns, (1..=total).collect::<Vec<_>>());

    lm.flush(total).unwrap();
    let mut got: Vec<_> = lm.iter().unwrap().map(|e| parse_entry(&e)).collect();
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
    let mut last_lsn = 0;
    for i in 1..=3 {
        last_lsn = lm
            .append(&mk_record(&format!("rec{:03}", i), 3000 + i))
            .unwrap();
    }
    lm.flush(last_lsn).unwrap();

    let lm2 = LogManager::new(Arc::new(FileManager::new(tmp.path(), 4096).unwrap()), tmp.path().join("logfile")).unwrap();
    let got: Vec<_> = lm2
        .iter()
        .unwrap()
        .map(|e| parse_entry(&e))
        .collect();
    let exp: Vec<_> = (1..=3)
        .rev()
        .map(|i| (format!("rec{:03}", i), 3000 + i))
        .collect();
    assert_eq!(got, exp);
}
