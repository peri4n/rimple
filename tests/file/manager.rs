use std::sync::{Arc, Barrier};

use rimple::file::{FileManager, Page, PageId};
use tempfile::TempDir;

fn temp_file_manager(page_size: usize) -> (FileManager, TempDir) {
    let tmp = tempfile::tempdir().expect("Failed to create temp dir");
    (
        FileManager::new(&tmp, page_size).expect("Failed to create FileManager"),
        tmp,
    )
}

#[test]
fn create_a_new_database_directory() {
    // setup
    let (fm, _) = temp_file_manager(4096);

    // test + verify
    assert_eq!(fm.page_size(), 4096);
}

#[test]
fn page_size_must_be_between_one_and_u32_max() {
    // setup
    let tmp = tempfile::tempdir().unwrap();
    let too_large = usize::try_from(u32::MAX).unwrap() + 1;

    // test + verify
    for page_size in [0, too_large] {
        let err = FileManager::new(&tmp, page_size).err().unwrap();
        assert_eq!(
            err.kind(),
            std::io::ErrorKind::InvalidInput,
            "page size {page_size}"
        );
    }
    let largest = usize::try_from(u32::MAX).unwrap();
    assert_eq!(
        FileManager::new(&tmp, largest).unwrap().page_size(),
        largest
    );
}

#[test]
fn temporary_files_are_removed_on_initialization() {
    // setup
    let tmp = tempfile::tempdir().unwrap();
    std::fs::write(tmp.path().join("temp1"), b"scratch").unwrap();
    std::fs::write(tmp.path().join("tempfile.tbl"), b"scratch").unwrap();

    // test
    FileManager::new(&tmp, 4096).unwrap();

    // verify
    assert!(!tmp.path().join("temp1").exists());
    assert!(!tmp.path().join("tempfile.tbl").exists());
}

#[test]
fn other_files_are_kept_on_initialization() {
    // setup: the directory name starts with "temp", the file names do not
    let tmp = tempfile::tempdir().unwrap();
    let db_dir = tmp.path().join("tempdb");
    std::fs::create_dir(&db_dir).unwrap();
    for name in ["simpledb.log", "students.tbl", "not_temp", "TEMP"] {
        std::fs::write(db_dir.join(name), b"data").unwrap();
    }
    std::fs::create_dir(db_dir.join("tempdir")).unwrap();

    // test
    FileManager::new(&db_dir, 4096).unwrap();

    // verify
    for name in [
        "simpledb.log",
        "students.tbl",
        "not_temp",
        "TEMP",
        "tempdir",
    ] {
        assert!(db_dir.join(name).exists(), "{name} should be kept");
    }
}

#[test]
fn writing_a_single_page_and_reading_it_is_consistent() {
    // setup
    let (fm, tmp) = temp_file_manager(4096);
    let mut page = Page::with_size(4096);
    page.set_string(0, "Hello, world!").unwrap();
    page.set_i32(100, 42).unwrap();
    let path = tmp.path().join("pagefile");
    let page_id = PageId::new(path.clone(), 0);

    // verify
    assert!(fm.write(&page_id, &page).is_ok());
    assert_eq!(fm.size(&path).unwrap(), 1);

    // test
    let mut read_page = Page::with_size(4096);
    fm.read(&page_id, &mut read_page).unwrap();

    // verify
    assert_eq!(read_page.get_string(0).unwrap(), "Hello, world!");
    assert_eq!(read_page.get_i32(100).unwrap(), 42);
}

#[test]
fn appending_pages_increases_file_size() {
    // setup
    let (fm, tmp) = temp_file_manager(4096);
    let page = Page::with_size(4096);
    let path = tmp.path().join("appendfile");
    fm.write(&PageId::new(path.clone(), 0), &page).unwrap();
    assert_eq!(fm.size(&path).unwrap(), 1);

    // test
    assert!(fm.append_page(&path).is_ok());

    // verify
    assert_eq!(fm.size(&path).unwrap(), 2);
}

#[test]
fn append_page_with_writes_contents_at_the_next_block() {
    // setup
    let (fm, tmp) = temp_file_manager(512);
    let path = tmp.path().join("appendfile");
    fm.append_page(&path).unwrap();
    let mut page = Page::with_size(512);
    page.set_string(0, "appended").unwrap();

    // test
    let page_id = fm.append_page_with(&path, &page).unwrap();

    // verify
    assert_eq!(page_id, PageId::new(path.clone(), 1));
    assert_eq!(fm.size(&path).unwrap(), 2);
    let mut read_back = Page::with_size(512);
    fm.read(&page_id, &mut read_back).unwrap();
    assert_eq!(read_back.content(), page.content());
}

#[test]
fn append_page_with_rejects_a_page_of_the_wrong_size() {
    // setup
    let (fm, tmp) = temp_file_manager(512);
    let path = tmp.path().join("appendfile");

    // test + verify
    for size in [0, 511, 513] {
        assert!(fm.append_page_with(&path, &Page::with_size(size)).is_err());
    }
    assert_eq!(fm.size(&path).unwrap(), 0);
}

#[test]
fn reading_nonexistent_file_returns_error() {
    // setup
    let (fm, tmp) = temp_file_manager(4096);
    let path = tmp.path().join("nonexistent");
    let page_id = PageId::new(path, 0);
    let mut page = Page::with_size(4096);

    // test + verify
    assert!(fm.read(&page_id, &mut page).is_err());
}

#[test]
fn concurrent_reads_and_writes_on_different_blocks_do_not_interfere() {
    const THREADS: u64 = 8;
    const ROUNDS: u8 = 50;
    const PAGE_SIZE: usize = 512;

    let tmp = tempfile::tempdir().unwrap();
    let fm = Arc::new(FileManager::new(tmp.path(), PAGE_SIZE).unwrap());
    let path = tmp.path().join("shared");
    for block in 0..THREADS {
        fm.write(
            &PageId::new(path.clone(), block),
            &Page::with_size(PAGE_SIZE),
        )
        .unwrap();
    }

    let barrier = Arc::new(Barrier::new(THREADS as usize));
    let handles: Vec<_> = (0..THREADS)
        .map(|block| {
            let fm = Arc::clone(&fm);
            let barrier = Arc::clone(&barrier);
            let page_id = PageId::new(path.clone(), block);
            std::thread::spawn(move || {
                barrier.wait();
                for round in 0..ROUNDS {
                    // Each byte encodes the block and the round, so a page read
                    // from the wrong block or offset is detected.
                    let marker = (block as u8) << 5 | (round % 32);
                    let page = Page::with_bytes(&[marker; PAGE_SIZE]);
                    fm.write(&page_id, &page).unwrap();

                    let mut read_back = Page::with_size(PAGE_SIZE);
                    fm.read(&page_id, &mut read_back).unwrap();
                    assert!(
                        read_back.content().iter().all(|&b| b == marker),
                        "block {block}, round {round}: read data from another block"
                    );
                }
            })
        })
        .collect();

    for handle in handles {
        handle.join().unwrap();
    }

    assert_eq!(
        fm.size(&path).unwrap(),
        THREADS,
        "writes landed beyond the last block"
    );
}
