use rimple::file::Page;
use rimple::file::page::PageError;

fn page_error(err: anyhow::Error) -> PageError {
    err.downcast::<PageError>()
        .expect("error should be a PageError")
}

// --- construction ---------------------------------------------------------

#[test]
fn with_size_creates_zeroed_page() {
    let page = Page::with_size(16);
    assert_eq!(page.len(), 16);
    assert!(page.content().iter().all(|&b| b == 0));
}

#[test]
fn with_size_zero_creates_empty_page() {
    let page = Page::with_size(0);
    assert_eq!(page.len(), 0);
    assert!(page.content().is_empty());
}

#[test]
fn with_bytes_copies_content() {
    let bytes = vec![1, 2, 3, 4, 5];
    let page = Page::with_bytes(&bytes);
    assert_eq!(page.len(), 5);
    assert_eq!(page.content(), bytes.as_slice());
}

#[test]
fn with_bytes_is_independent_of_source() {
    let mut bytes = vec![1, 2, 3, 4];
    let page = Page::with_bytes(&bytes);
    bytes[0] = 99;
    assert_eq!(page.content(), &[1, 2, 3, 4]);
}

// --- content access -------------------------------------------------------

#[test]
fn content_mut_modifies_page() {
    let mut page = Page::with_size(4);
    page.content_mut()[2] = 0xAB;
    assert_eq!(page.content(), &[0, 0, 0xAB, 0]);
}

// --- integers -------------------------------------------------------------

#[test]
fn integer_roundtrip() {
    let mut page = Page::with_size(16);
    for (offset, value) in [(0, 0), (4, 42), (8, -1), (12, i32::MAX)] {
        page.set_integer(offset, value).unwrap();
        assert_eq!(page.get_integer(offset).unwrap(), value);
    }
}

#[test]
fn integer_extremes_roundtrip() {
    let mut page = Page::with_size(8);
    page.set_integer(0, i32::MIN).unwrap();
    page.set_integer(4, i32::MAX).unwrap();
    assert_eq!(page.get_integer(0).unwrap(), i32::MIN);
    assert_eq!(page.get_integer(4).unwrap(), i32::MAX);
}

#[test]
fn integer_is_stored_big_endian() {
    let mut page = Page::with_size(4);
    page.set_integer(0, 0x0102_0304).unwrap();
    assert_eq!(page.content(), &[0x01, 0x02, 0x03, 0x04]);
}

#[test]
fn get_integer_reads_big_endian() {
    let page = Page::with_bytes(&[0xFF, 0xFF, 0xFF, 0xFE]);
    assert_eq!(page.get_integer(0).unwrap(), -2);
}

#[test]
fn integer_at_unaligned_offset() {
    let mut page = Page::with_size(7);
    page.set_integer(3, 12345).unwrap();
    assert_eq!(page.get_integer(3).unwrap(), 12345);
    assert_eq!(&page.content()[..3], &[0, 0, 0]);
}

#[test]
fn set_integer_does_not_touch_neighbouring_bytes() {
    let mut page = Page::with_bytes(&[0xAA; 8]);
    page.set_integer(2, 0).unwrap();
    assert_eq!(page.content(), &[0xAA, 0xAA, 0, 0, 0, 0, 0xAA, 0xAA]);
}

#[test]
fn integer_at_last_valid_offset() {
    let mut page = Page::with_size(8);
    page.set_integer(4, 7).unwrap();
    assert_eq!(page.get_integer(4).unwrap(), 7);
}

#[test]
fn get_integer_out_of_bounds() {
    let page = Page::with_size(8);
    let err = page.get_integer(5).unwrap_err();
    assert!(matches!(page_error(err), PageError::OutOfBounds));
}

#[test]
fn get_integer_on_too_small_page() {
    let page = Page::with_size(3);
    let err = page.get_integer(0).unwrap_err();
    assert!(matches!(page_error(err), PageError::OutOfBounds));
}

#[test]
fn set_integer_out_of_bounds_leaves_page_unchanged() {
    let mut page = Page::with_size(8);
    let err = page.set_integer(6, 1).unwrap_err();
    assert!(matches!(page_error(err), PageError::OutOfBounds));
    assert!(page.content().iter().all(|&b| b == 0));
}

// --- bytes ----------------------------------------------------------------

#[test]
fn bytes_roundtrip() {
    let mut page = Page::with_size(32);
    page.set_bytes(0, b"hello").unwrap();
    assert_eq!(page.get_bytes(0).unwrap(), b"hello");
}

#[test]
fn bytes_are_length_prefixed() {
    let mut page = Page::with_size(8);
    page.set_bytes(0, &[0xDE, 0xAD]).unwrap();
    assert_eq!(page.content(), &[0, 0, 0, 2, 0xDE, 0xAD, 0, 0]);
}

#[test]
fn empty_bytes_roundtrip() {
    let mut page = Page::with_size(4);
    page.set_bytes(0, &[]).unwrap();
    assert_eq!(page.get_bytes(0).unwrap(), &[] as &[u8]);
}

#[test]
fn bytes_filling_entire_page() {
    let mut page = Page::with_size(10);
    page.set_bytes(0, &[1, 2, 3, 4, 5, 6]).unwrap();
    assert_eq!(page.get_bytes(0).unwrap(), &[1, 2, 3, 4, 5, 6]);
}

#[test]
fn bytes_at_offset() {
    let mut page = Page::with_size(32);
    page.set_bytes(10, b"abc").unwrap();
    assert_eq!(page.get_bytes(10).unwrap(), b"abc");
    assert_eq!(page.get_integer(10).unwrap(), 3);
}

#[test]
fn multiple_byte_values_side_by_side() {
    let mut page = Page::with_size(32);
    page.set_bytes(0, b"foo").unwrap();
    page.set_bytes(7, b"barbaz").unwrap();
    assert_eq!(page.get_bytes(0).unwrap(), b"foo");
    assert_eq!(page.get_bytes(7).unwrap(), b"barbaz");
}

#[test]
fn set_bytes_size_exceeded() {
    let mut page = Page::with_size(8);
    let err = page.set_bytes(0, &[0; 5]).unwrap_err();
    match page_error(err) {
        PageError::SizeExceeded {
            requested,
            available,
        } => {
            assert_eq!(requested, 9);
            assert_eq!(available, 8);
        }
        other => panic!("expected SizeExceeded, got {other:?}"),
    }
}

#[test]
fn set_bytes_size_exceeded_leaves_page_unchanged() {
    let mut page = Page::with_size(8);
    assert!(page.set_bytes(2, &[1; 4]).is_err());
    assert!(page.content().iter().all(|&b| b == 0));
}

#[test]
fn set_bytes_offset_out_of_bounds() {
    let mut page = Page::with_size(8);
    let err = page.set_bytes(6, &[]).unwrap_err();
    assert!(matches!(page_error(err), PageError::OutOfBounds));
}

#[test]
fn get_bytes_offset_out_of_bounds() {
    let page = Page::with_size(8);
    let err = page.get_bytes(5).unwrap_err();
    assert!(matches!(page_error(err), PageError::OutOfBounds));
}

#[test]
fn get_bytes_negative_length_is_invalid() {
    let page = Page::with_bytes(&[0xFF, 0xFF, 0xFF, 0xFF, 0, 0]);
    let err = page.get_bytes(0).unwrap_err();
    assert!(matches!(page_error(err), PageError::InvalidData));
}

#[test]
fn get_bytes_length_exceeding_page_is_invalid() {
    let page = Page::with_bytes(&[0, 0, 0, 10, 1, 2, 3]);
    let err = page.get_bytes(0).unwrap_err();
    assert!(matches!(page_error(err), PageError::InvalidData));
}

#[test]
fn get_bytes_on_zeroed_page_is_empty() {
    let page = Page::with_size(8);
    assert!(page.get_bytes(0).unwrap().is_empty());
}

// --- strings --------------------------------------------------------------

#[test]
fn string_roundtrip() {
    let mut page = Page::with_size(32);
    page.set_string(0, "hello world").unwrap();
    assert_eq!(page.get_string(0).unwrap(), "hello world");
}

#[test]
fn empty_string_roundtrip() {
    let mut page = Page::with_size(4);
    page.set_string(0, "").unwrap();
    assert_eq!(page.get_string(0).unwrap(), "");
}

#[test]
fn unicode_string_roundtrip() {
    let s = "Grüße, 世界 🦀";
    let mut page = Page::with_size(64);
    page.set_string(4, s).unwrap();
    assert_eq!(page.get_string(4).unwrap(), s);
    // Length prefix counts UTF-8 bytes, not chars.
    assert_eq!(page.get_integer(4).unwrap() as usize, s.len());
}

#[test]
fn string_is_stored_as_length_prefixed_utf8() {
    let mut page = Page::with_size(7);
    page.set_string(0, "abc").unwrap();
    assert_eq!(page.content(), &[0, 0, 0, 3, b'a', b'b', b'c']);
}

#[test]
fn string_and_bytes_are_interchangeable() {
    let mut page = Page::with_size(16);
    page.set_string(0, "xyz").unwrap();
    assert_eq!(page.get_bytes(0).unwrap(), b"xyz");

    page.set_bytes(0, b"uvw").unwrap();
    assert_eq!(page.get_string(0).unwrap(), "uvw");
}

#[test]
fn get_string_invalid_utf8() {
    let page = Page::with_bytes(&[0, 0, 0, 2, 0xC3, 0x28]);
    let err = page.get_string(0).unwrap_err();
    assert!(matches!(page_error(err), PageError::InvalidData));
}

#[test]
fn set_string_size_exceeded() {
    let mut page = Page::with_size(6);
    let err = page.set_string(0, "abc").unwrap_err();
    assert!(matches!(
        page_error(err),
        PageError::SizeExceeded {
            requested: 7,
            available: 6
        }
    ));
}

#[test]
fn get_string_out_of_bounds() {
    let page = Page::with_size(4);
    let err = page.get_string(1).unwrap_err();
    assert!(matches!(page_error(err), PageError::OutOfBounds));
}

// --- mixed ----------------------------------------------------------------

#[test]
fn mixed_values_in_one_page() {
    let mut page = Page::with_size(64);
    page.set_integer(0, 7).unwrap();
    page.set_string(4, "name").unwrap();
    page.set_bytes(12, &[9, 8, 7]).unwrap();
    page.set_integer(19, -100).unwrap();

    assert_eq!(page.get_integer(0).unwrap(), 7);
    assert_eq!(page.get_string(4).unwrap(), "name");
    assert_eq!(page.get_bytes(12).unwrap(), &[9, 8, 7]);
    assert_eq!(page.get_integer(19).unwrap(), -100);
}

#[test]
fn overwriting_value() {
    let mut page = Page::with_size(16);
    page.set_string(0, "longer").unwrap();
    page.set_string(0, "ab").unwrap();
    assert_eq!(page.get_string(0).unwrap(), "ab");
}
