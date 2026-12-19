use super::ScanBatchWriter;

#[test]
fn scan_batch_writes_in_place_and_preserves_all_rows_on_overflow() {
    for capacity in [0, 1, 4, 9, 10, 16, 17, 2048] {
        let mut output = vec![0xff; capacity];
        let mut batch = ScanBatchWriter::new(&mut output);
        batch.row(2).unwrap().copy_from_slice(b"ab");
        batch.row(3).unwrap().copy_from_slice(b"xyz");
        assert_eq!(batch.spill.capacity() == 0, capacity >= 17);
        assert_eq!(batch.finish(2), b"\0\0\0\x02\0\0\0\x02ab\0\0\0\x03xyz");
    }
}

#[test]
fn scan_batch_rejects_oversized_row_before_allocating() {
    let mut batch = ScanBatchWriter::new(&mut []);
    assert!(batch.row(usize::MAX).is_err());
    assert!(batch.row(i32::MAX as usize).is_err());
    assert_eq!(batch.spill.capacity(), 0);
}
