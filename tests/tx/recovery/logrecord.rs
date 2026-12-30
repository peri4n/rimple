use std::path::PathBuf;

use proptest::prelude::*;
use rimple::{
    file::{PageId, page::PageError},
    tx::{TxNum, recovery::logrecord::LogRecord},
};

/// A 4-byte big-endian signed field.
fn int(value: i32) -> Vec<u8> {
    value.to_be_bytes().to_vec()
}

/// A 4-byte big-endian unsigned field.
fn unsigned(value: u32) -> Vec<u8> {
    value.to_be_bytes().to_vec()
}

/// A 4-byte length followed by the UTF-8 bytes.
fn string(value: &str) -> Vec<u8> {
    [
        unsigned(u32::try_from(value.len()).unwrap()),
        value.as_bytes().to_vec(),
    ]
    .concat()
}

fn page(file: &str, block_no: u64) -> PageId {
    PageId::new(PathBuf::from(file), block_no)
}

fn u32_max_as_usize() -> usize {
    usize::try_from(u32::MAX).unwrap()
}

fn set_i32(page_id: PageId, offset: usize) -> LogRecord {
    LogRecord::SetI32 {
        tx_num: TxNum::new(1),
        page_id,
        offset,
        old_value: 2,
    }
}

#[test]
fn each_record_type_has_the_documented_layout() {
    let cases = [
        (LogRecord::Checkpoint, int(0)),
        (
            LogRecord::Start {
                tx_num: TxNum::new(7),
            },
            [int(1), unsigned(7)].concat(),
        ),
        (
            LogRecord::Commit {
                tx_num: TxNum::new(7),
            },
            [int(2), unsigned(7)].concat(),
        ),
        (
            LogRecord::Rollback {
                tx_num: TxNum::new(u32::MAX),
            },
            [int(3), unsigned(u32::MAX)].concat(),
        ),
        (
            LogRecord::SetI32 {
                tx_num: TxNum::new(7),
                page_id: page("data.tbl", 3),
                offset: 80,
                old_value: -42,
            },
            [
                int(4),
                unsigned(7),
                string("data.tbl"),
                unsigned(3),
                unsigned(80),
                int(-42),
            ]
            .concat(),
        ),
        (
            LogRecord::SetString {
                tx_num: TxNum::new(7),
                page_id: page("data.tbl", 3),
                offset: 80,
                old_value: "héllo".to_string(),
            },
            [
                int(5),
                unsigned(7),
                string("data.tbl"),
                unsigned(3),
                unsigned(80),
                string("héllo"),
            ]
            .concat(),
        ),
    ];

    for (record, bytes) in cases {
        assert_eq!(record.encode().unwrap(), bytes, "encoding {record:?}");
        assert_eq!(
            LogRecord::decode(&bytes).unwrap(),
            record,
            "decoding {record:?}"
        );
    }
}

#[test]
fn checkpoint_with_a_transaction_number_from_older_logs_still_decodes() {
    let bytes = [int(0), int(3)].concat();

    assert_eq!(LogRecord::decode(&bytes).unwrap(), LogRecord::Checkpoint);
}

#[test]
fn unknown_op_code_is_an_error() {
    assert!(LogRecord::decode(&int(6)).is_err());
    assert!(LogRecord::decode(&int(-1)).is_err());
}

#[test]
fn every_truncated_record_is_an_error() {
    let records = [
        LogRecord::Start {
            tx_num: TxNum::new(1),
        },
        set_i32(page("data.tbl", 3), 80),
        LogRecord::SetString {
            tx_num: TxNum::new(1),
            page_id: page("data.tbl", 3),
            offset: 80,
            old_value: "hello".to_string(),
        },
    ];

    for record in records {
        let bytes = record.encode().unwrap();
        for len in 0..bytes.len() {
            assert!(
                LogRecord::decode(&bytes[..len]).is_err(),
                "{record:?} truncated to {len} bytes"
            );
        }
    }
}

#[test]
fn block_numbers_and_offsets_up_to_u32_max_round_trip() {
    let record = set_i32(page("data.tbl", u64::from(u32::MAX)), u32_max_as_usize());

    let bytes = record.encode().unwrap();

    assert_eq!(LogRecord::decode(&bytes).unwrap(), record);
}

#[test]
fn block_number_above_u32_max_cannot_be_encoded() {
    let record = set_i32(page("data.tbl", u64::from(u32::MAX) + 1), 0);

    let err = record.encode().unwrap_err();

    assert!(matches!(
        err.downcast_ref::<PageError>(),
        Some(PageError::ValueTooLarge { .. })
    ));
}

#[test]
fn offset_above_u32_max_cannot_be_encoded() {
    let record = set_i32(page("data.tbl", 0), u32_max_as_usize() + 1);

    let err = record.encode().unwrap_err();

    assert!(matches!(
        err.downcast_ref::<PageError>(),
        Some(PageError::ValueTooLarge { .. })
    ));
}

#[cfg(unix)]
#[test]
fn path_that_is_not_utf8_cannot_be_encoded() {
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

    let path = PathBuf::from(OsStr::from_bytes(b"data\xff.tbl"));
    let record = set_i32(PageId::new(path, 0), 0);

    assert!(record.encode().is_err());
}

fn any_tx_num() -> impl Strategy<Value = TxNum> {
    any::<u32>().prop_map(TxNum::new)
}

fn any_page_id() -> impl Strategy<Value = PageId> {
    (any::<String>(), 0..=u64::from(u32::MAX))
        .prop_map(|(file, block_no)| PageId::new(file.into(), block_no))
}

fn any_offset() -> impl Strategy<Value = usize> {
    0..=u32_max_as_usize()
}

fn any_log_record() -> impl Strategy<Value = LogRecord> {
    prop_oneof![
        Just(LogRecord::Checkpoint),
        any_tx_num().prop_map(|tx_num| LogRecord::Start { tx_num }),
        any_tx_num().prop_map(|tx_num| LogRecord::Commit { tx_num }),
        any_tx_num().prop_map(|tx_num| LogRecord::Rollback { tx_num }),
        (any_tx_num(), any_page_id(), any_offset(), any::<i32>()).prop_map(
            |(tx_num, page_id, offset, old_value)| LogRecord::SetI32 {
                tx_num,
                page_id,
                offset,
                old_value,
            }
        ),
        (any_tx_num(), any_page_id(), any_offset(), any::<String>()).prop_map(
            |(tx_num, page_id, offset, old_value)| LogRecord::SetString {
                tx_num,
                page_id,
                offset,
                old_value,
            }
        ),
    ]
}

proptest! {
    #[test]
    fn decoding_an_encoded_record_returns_the_record(record in any_log_record()) {
        let bytes = record.encode().unwrap();
        prop_assert_eq!(LogRecord::decode(&bytes).unwrap(), record);
    }

    #[test]
    fn decoding_arbitrary_fields_does_not_panic(
        op in 0..6,
        fields in proptest::collection::vec(any::<u8>(), 0..64),
    ) {
        let _ = LogRecord::decode(&[int(op), fields].concat());
    }
}
