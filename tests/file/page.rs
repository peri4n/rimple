use proptest::{collection::vec, prelude::*};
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
        page.set_i32(offset, value).unwrap();
        assert_eq!(page.get_i32(offset).unwrap(), value);
    }
}

#[test]
fn integer_extremes_roundtrip() {
    let mut page = Page::with_size(8);
    page.set_i32(0, i32::MIN).unwrap();
    page.set_i32(4, i32::MAX).unwrap();
    assert_eq!(page.get_i32(0).unwrap(), i32::MIN);
    assert_eq!(page.get_i32(4).unwrap(), i32::MAX);
}

#[test]
fn integer_is_stored_big_endian() {
    let mut page = Page::with_size(4);
    page.set_i32(0, 0x0102_0304).unwrap();
    assert_eq!(page.content(), &[0x01, 0x02, 0x03, 0x04]);
}

#[test]
fn get_i32_reads_big_endian() {
    let page = Page::with_bytes(&[0xFF, 0xFF, 0xFF, 0xFE]);
    assert_eq!(page.get_i32(0).unwrap(), -2);
}

#[test]
fn integer_at_unaligned_offset() {
    let mut page = Page::with_size(7);
    page.set_i32(3, 12345).unwrap();
    assert_eq!(page.get_i32(3).unwrap(), 12345);
    assert_eq!(&page.content()[..3], &[0, 0, 0]);
}

#[test]
fn set_i32_does_not_touch_neighbouring_bytes() {
    let mut page = Page::with_bytes(&[0xAA; 8]);
    page.set_i32(2, 0).unwrap();
    assert_eq!(page.content(), &[0xAA, 0xAA, 0, 0, 0, 0, 0xAA, 0xAA]);
}

#[test]
fn integer_at_last_valid_offset() {
    let mut page = Page::with_size(8);
    page.set_i32(4, 7).unwrap();
    assert_eq!(page.get_i32(4).unwrap(), 7);
}

#[test]
fn get_i32_out_of_bounds() {
    let page = Page::with_size(8);
    let err = page.get_i32(5).unwrap_err();
    assert!(matches!(page_error(err), PageError::OutOfBounds));
}

#[test]
fn offset_near_usize_max_is_out_of_bounds() {
    let mut page = Page::with_size(8);

    let err = page.get_i32(usize::MAX - 1).unwrap_err();
    assert!(matches!(page_error(err), PageError::OutOfBounds));
    let err = page.set_i32(usize::MAX - 1, 0).unwrap_err();
    assert!(matches!(page_error(err), PageError::OutOfBounds));
}

#[test]
fn get_i32_on_too_small_page() {
    let page = Page::with_size(3);
    let err = page.get_i32(0).unwrap_err();
    assert!(matches!(page_error(err), PageError::OutOfBounds));
}

#[test]
fn set_i32_out_of_bounds_leaves_page_unchanged() {
    let mut page = Page::with_size(8);
    let err = page.set_i32(6, 1).unwrap_err();
    assert!(matches!(page_error(err), PageError::OutOfBounds));
    assert!(page.content().iter().all(|&b| b == 0));
}

// --- u32 ------------------------------------------------------------------

#[test]
fn u32_roundtrip() {
    let mut page = Page::with_size(12);
    for (offset, value) in [(0, 0), (4, 42), (8, u32::MAX)] {
        page.set_u32(offset, value).unwrap();
        assert_eq!(page.get_u32(offset).unwrap(), value);
    }
}

#[test]
fn u32_is_stored_big_endian() {
    let mut page = Page::with_size(4);
    page.set_u32(0, 0x8102_0304).unwrap();
    assert_eq!(page.content(), &[0x81, 0x02, 0x03, 0x04]);
}

#[test]
fn u32_is_stored_like_a_usize() {
    let mut page = Page::with_size(4);
    page.set_u32(0, u32::MAX).unwrap();
    assert_eq!(page.get_usize(0).unwrap(), u32_max());
}

#[test]
fn u32_out_of_bounds_leaves_page_unchanged() {
    let mut page = Page::with_size(6);
    let err = page.set_u32(3, 1).unwrap_err();
    assert!(matches!(page_error(err), PageError::OutOfBounds));
    assert!(page.content().iter().all(|&b| b == 0));
    let err = page.get_u32(3).unwrap_err();
    assert!(matches!(page_error(err), PageError::OutOfBounds));
}

// --- usize and offsets ----------------------------------------------------

fn u32_max() -> usize {
    usize::try_from(u32::MAX).unwrap()
}

#[test]
fn usize_roundtrip() {
    let mut page = Page::with_size(12);
    for (offset, value) in [(0, 0), (4, 42), (8, u32_max())] {
        page.set_usize(offset, value).unwrap();
        assert_eq!(page.get_usize(offset).unwrap(), value);
    }
}

#[test]
fn usize_is_stored_like_an_i32() {
    let mut page = Page::with_size(4);
    page.set_usize(0, 0x0102_0304).unwrap();
    assert_eq!(page.content(), &[0x01, 0x02, 0x03, 0x04]);
    assert_eq!(page.get_i32(0).unwrap(), 0x0102_0304);
}

#[test]
fn usize_above_i32_max_roundtrip() {
    let mut page = Page::with_size(4);
    let value = usize::try_from(i32::MAX).unwrap() + 1;
    page.set_usize(0, value).unwrap();
    assert_eq!(page.content(), &[0x80, 0x00, 0x00, 0x00]);
    assert_eq!(page.get_usize(0).unwrap(), value);
}

#[test]
fn set_usize_rejects_values_above_u32_max() {
    let mut page = Page::with_size(4);
    let err = page.set_usize(0, u32_max() + 1).unwrap_err();
    match page_error(err) {
        PageError::ValueTooLarge { value, max } => {
            assert_eq!(value, u32_max() + 1);
            assert_eq!(max, u32_max());
        }
        other => panic!("expected ValueTooLarge, got {other:?}"),
    }
    assert!(page.content().iter().all(|&b| b == 0));
}

#[test]
fn get_usize_reads_all_four_bytes_as_unsigned() {
    let page = Page::with_bytes(&[0xFF, 0xFF, 0xFF, 0xFF]);
    assert_eq!(page.get_usize(0).unwrap(), u32_max());
}

#[test]
fn usize_out_of_bounds() {
    let mut page = Page::with_size(6);
    let err = page.set_usize(3, 1).unwrap_err();
    assert!(matches!(page_error(err), PageError::OutOfBounds));
    let err = page.get_usize(3).unwrap_err();
    assert!(matches!(page_error(err), PageError::OutOfBounds));
}

#[test]
fn offset_roundtrip_up_to_the_page_size() {
    let mut page = Page::with_size(16);
    for value in [0, 4, 16] {
        page.set_offset(0, value).unwrap();
        assert_eq!(page.get_offset(0).unwrap(), value);
    }
}

#[test]
fn set_offset_rejects_positions_past_the_page() {
    let mut page = Page::with_size(16);
    let err = page.set_offset(0, 17).unwrap_err();
    assert!(matches!(
        page_error(err),
        PageError::ValueTooLarge { value: 17, max: 16 }
    ));
    assert!(page.content().iter().all(|&b| b == 0));
}

#[test]
fn get_offset_rejects_positions_past_the_page() {
    let mut page = Page::with_size(16);
    page.set_usize(0, 17).unwrap();
    let err = page.get_offset(0).unwrap_err();
    assert!(matches!(page_error(err), PageError::InvalidData));
}

#[test]
fn get_offset_rejects_values_with_the_high_bit_set() {
    let page = Page::with_bytes(&[0xFF, 0xFF, 0xFF, 0xF0, 0, 0, 0, 0]);
    let err = page.get_offset(0).unwrap_err();
    assert!(matches!(page_error(err), PageError::InvalidData));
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
    assert_eq!(page.get_i32(10).unwrap(), 3);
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
    assert_eq!(page.get_i32(4).unwrap() as usize, s.len());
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
    page.set_i32(0, 7).unwrap();
    page.set_string(4, "name").unwrap();
    page.set_bytes(12, &[9, 8, 7]).unwrap();
    page.set_i32(19, -100).unwrap();

    assert_eq!(page.get_i32(0).unwrap(), 7);
    assert_eq!(page.get_string(4).unwrap(), "name");
    assert_eq!(page.get_bytes(12).unwrap(), &[9, 8, 7]);
    assert_eq!(page.get_i32(19).unwrap(), -100);
}

#[test]
fn overwriting_value() {
    let mut page = Page::with_size(16);
    page.set_string(0, "longer").unwrap();
    page.set_string(0, "ab").unwrap();
    assert_eq!(page.get_string(0).unwrap(), "ab");
}

// --- properties ---------------------------------------------------------------

/// Arbitrary page content with an offset at which `size` bytes fit.
fn content_and_offset(size: usize) -> impl Strategy<Value = (Vec<u8>, usize)> {
    vec(any::<u8>(), size..size + 64).prop_flat_map(move |content| {
        let last = content.len() - size;
        (Just(content), 0..=last)
    })
}

/// Returns `content` with `field` written at `offset`.
fn with_field(content: &[u8], offset: usize, field: &[u8]) -> Vec<u8> {
    let mut expected = content.to_vec();
    expected[offset..offset + field.len()].copy_from_slice(field);
    expected
}

/// Returns whether `result` is `Ok`. Fails on errors other than `OutOfBounds`.
fn in_bounds<T>(result: anyhow::Result<T>) -> bool {
    match result {
        Ok(_) => true,
        Err(err) => {
            let err = page_error(err);
            assert!(matches!(err, PageError::OutOfBounds), "unexpected {err:?}");
            false
        }
    }
}

proptest! {
    #[test]
    fn i32_is_written_big_endian_and_reads_back(
        (content, offset) in content_and_offset(4),
        value in any::<i32>(),
    ) {
        let mut page = Page::with_bytes(&content);
        page.set_i32(offset, value).unwrap();

        prop_assert_eq!(page.content(), with_field(&content, offset, &value.to_be_bytes()));
        prop_assert_eq!(page.get_i32(offset).unwrap(), value);
    }

    #[test]
    fn u32_is_written_big_endian_and_reads_back(
        (content, offset) in content_and_offset(4),
        value in any::<u32>(),
    ) {
        let mut page = Page::with_bytes(&content);
        page.set_u32(offset, value).unwrap();

        prop_assert_eq!(page.content(), with_field(&content, offset, &value.to_be_bytes()));
        prop_assert_eq!(page.get_u32(offset).unwrap(), value);
    }

    #[test]
    fn usize_is_stored_as_u32_and_larger_values_are_rejected(
        (content, offset) in content_and_offset(4),
        value in prop_oneof![any::<u32>().prop_map(|v| usize::try_from(v).unwrap()), any::<usize>()],
    ) {
        let mut page = Page::with_bytes(&content);
        let result = page.set_usize(offset, value);

        if let Ok(stored) = u32::try_from(value) {
            result.unwrap();
            prop_assert_eq!(page.content(), with_field(&content, offset, &stored.to_be_bytes()));
            prop_assert_eq!(page.get_usize(offset).unwrap(), value);
        } else {
            let err = page_error(result.unwrap_err());
            prop_assert!(matches!(err, PageError::ValueTooLarge { .. }), "unexpected {err:?}");
            prop_assert_eq!(page.content(), &content[..]);
        }
    }

    #[test]
    fn bytes_are_written_length_prefixed_and_read_back(
        ((content, offset), bytes) in vec(any::<u8>(), 0..32)
            .prop_flat_map(|bytes| (content_and_offset(4 + bytes.len()), Just(bytes))),
    ) {
        let mut page = Page::with_bytes(&content);
        page.set_bytes(offset, &bytes).unwrap();

        let length = u32::try_from(bytes.len()).unwrap().to_be_bytes();
        let field = [&length[..], &bytes].concat();
        prop_assert_eq!(page.content(), with_field(&content, offset, &field));
        prop_assert_eq!(page.get_bytes(offset).unwrap(), &bytes[..]);
    }

    #[test]
    fn strings_read_back(
        ((content, offset), s) in any::<String>()
            .prop_flat_map(|s| (content_and_offset(4 + s.len()), Just(s))),
    ) {
        let mut page = Page::with_bytes(&content);
        page.set_string(offset, &s).unwrap();

        prop_assert_eq!(page.get_string(offset).unwrap(), s);
    }

    #[test]
    fn get_bytes_returns_the_bytes_the_length_prefix_covers(
        (mut content, offset) in content_and_offset(4),
        length in 0u32..80,
    ) {
        content[offset..offset + 4].copy_from_slice(&length.to_be_bytes());
        let page = Page::with_bytes(&content);
        let start = offset + 4;
        let end = start + usize::try_from(length).unwrap();

        match page.get_bytes(offset) {
            Ok(bytes) => prop_assert_eq!(bytes, &content[start..end]),
            Err(err) => {
                prop_assert!(end > content.len());
                let err = page_error(err);
                prop_assert!(matches!(err, PageError::InvalidData), "unexpected {err:?}");
            }
        }
    }

    #[test]
    fn any_offset_either_fits_or_is_out_of_bounds(
        // proptest draws integers uniformly, so the edges are added explicitly.
        (len, offset) in (0usize..64).prop_flat_map(|len| {
            (Just(len), prop_oneof![0..len + 8, usize::MAX - 8..=usize::MAX, any::<usize>()])
        }),
    ) {
        // The page is zeroed, so every length prefix is 0 and only the
        // 4-byte field itself has to fit.
        let fits = offset.checked_add(4).is_some_and(|end| end <= len);
        let mut page = Page::with_size(len);

        prop_assert_eq!(in_bounds(page.get_i32(offset)), fits);
        prop_assert_eq!(in_bounds(page.get_u32(offset)), fits);
        prop_assert_eq!(in_bounds(page.get_usize(offset)), fits);
        prop_assert_eq!(in_bounds(page.get_offset(offset)), fits);
        prop_assert_eq!(in_bounds(page.get_bytes(offset)), fits);
        prop_assert_eq!(in_bounds(page.get_string(offset)), fits);
        prop_assert_eq!(in_bounds(page.set_i32(offset, 0)), fits);
        prop_assert_eq!(in_bounds(page.set_u32(offset, 0)), fits);
        prop_assert_eq!(in_bounds(page.set_usize(offset, 0)), fits);
        prop_assert_eq!(in_bounds(page.set_offset(offset, 0)), fits);
        prop_assert_eq!(in_bounds(page.set_bytes(offset, &[])), fits);
        prop_assert_eq!(in_bounds(page.set_string(offset, "")), fits);
    }
}
