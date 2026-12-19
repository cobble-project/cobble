use super::*;

#[test]
fn direct_batch_framing_validates_all_entries_before_the_write() {
    let encoded = b"\0\0\0\x01\0\0\0\x02kxy\0\0\0\0\0\0\0\0";
    validate_batch(encoded, 2).unwrap();
    let frames: Vec<_> = DirectBatchEntries::new(encoded, 2).collect();
    assert_eq!(frames, [(b"k".as_slice(), b"xy".as_slice()), (&[], &[])]);
    assert_eq!(frames[0].1.as_ptr(), encoded[9..].as_ptr());
    assert!(validate_batch(encoded, 1).is_err());
    assert!(validate_batch(&encoded[..encoded.len() - 1], 2).is_err());
    assert!(validate_batch(&encoded[..10], 1).is_err());
}

#[test]
fn direct_batch_chunks_borrow_fields_that_do_not_cross_chunks() {
    let mut cursor = DirectChunksCursor::new(vec![b"key-v", b"", b"alue-other"]);
    assert!(matches!(cursor.take(4).unwrap(), Cow::Borrowed(b"key-")));
    assert!(matches!(cursor.take(6).unwrap(), Cow::Owned(value) if value == b"value-"));
    assert!(cursor.ensure_exhausted().is_err());
    assert!(cursor.take(usize::MAX).is_err());
    assert!(matches!(cursor.take(5).unwrap(), Cow::Borrowed(b"other")));
    assert!(matches!(cursor.take(0).unwrap(), Cow::Borrowed(b"")));
    cursor.ensure_exhausted().unwrap();
}

#[test]
fn direct_batch_streaming_result_preserves_missing_and_empty_values() {
    let rows = [
        Some(vec![Some(b"value".as_slice())]),
        None,
        Some(vec![None]),
        Some(vec![Some(b"".as_slice())]),
        Some(vec![Some(b"value".as_slice())]),
    ];
    fn as_bytes<'a>(value: &'a &'static [u8]) -> Option<&'a [u8]> {
        Some(value)
    }
    let mut output = vec![0; streaming_values_encoded_length(&rows, as_bytes).unwrap()];
    write_streaming_values(&rows, &mut output, as_bytes);
    assert_eq!(
        output,
        b"\0\0\0\x05\0\0\0\x05value\xff\xff\xff\xff\xff\xff\xff\xff\0\0\0\0\0\0\0\x05value"
    );
}
