//! Skiplist-indexed memtable implementation with a single preallocated buffer.
//! The buffer stores encoded KV entries (left-to-right) and arena allocations
//! for skiplist nodes (right-to-left).
use bytes::BufMut;

use crate::error::{Error, Result};
use crate::iterator::KvIterator;
use crate::memtable::{Memtable, MemtableReclaimer};
use crate::sst::row_codec::{encode_key_ref_into, encode_value_ref_into};
use crate::r#type::KvValue;
use crate::r#type::{RefKey, RefValue};
use crate::util::unsafe_bytes;
use bytes::Bytes;
use std::cmp::Ordering;
use std::ops::{ControlFlow, Range};

const NULL_OFFSET: u32 = u32::MAX;
const MAX_HEIGHT: usize = 12;
const NODE_ENTRY_OFFSET_POS: usize = 0;
const NODE_KEY_START_POS: usize = 4;
const NODE_KEY_LEN_POS: usize = 8;
const NODE_HEIGHT_POS: usize = 12;
const NODE_KEY_PREFIX_POS: usize = 16;
const NODE_KEY_PREFIX_SIZE: usize = 16;
const U64_PREFIX_SIZE: usize = std::mem::size_of::<u64>();
const NODE_HEADER_SIZE: usize = 32; // entry_offset(u32) + key_start(u32) + key_len(u32) + height(u8) + reserved(3) + key_prefix([u8; 16])

pub(crate) struct SkiplistMemtableIter<'a> {
    mem: &'a SkiplistMemtable,
    next_node: u32,
    current_key: Option<&'a [u8]>,
    current_value: Option<&'a [u8]>,
}

pub(crate) type MemtableKvIterator<'a> = SkiplistMemtableIter<'a>;

pub(crate) struct SkiplistMemtable {
    buffer: Vec<u8>,
    data_end: usize,
    arena_cursor: usize,
    heads: [u32; MAX_HEIGHT],
    max_height: usize,
    next_ordinal: u32,
    reclaimer: Option<MemtableReclaimer>,
}

impl<'a> SkiplistMemtableIter<'a> {
    fn new(mem: &'a SkiplistMemtable) -> Self {
        Self {
            mem,
            next_node: NULL_OFFSET,
            current_key: None,
            current_value: None,
        }
    }
}

impl<'a> KvIterator<'a> for SkiplistMemtableIter<'a> {
    fn seek(&mut self, target: &[u8]) -> Result<()> {
        self.next_node = self.mem.lower_bound_node(target);
        self.current_key = None;
        self.current_value = None;
        Ok(())
    }

    fn seek_to_first(&mut self) -> Result<()> {
        self.next_node = self.mem.heads[0];
        self.current_key = None;
        self.current_value = None;
        Ok(())
    }

    fn next(&mut self) -> Result<bool> {
        if self.next_node == NULL_OFFSET {
            self.current_key = None;
            self.current_value = None;
            return Ok(false);
        }
        let node = self.next_node;
        self.next_node = self.mem.node_next(node, 0).unwrap_or(NULL_OFFSET);
        let Some((key, value)) = self.mem.node_key_value(node) else {
            self.current_key = None;
            self.current_value = None;
            return Ok(false);
        };
        self.current_key = Some(key);
        self.current_value = Some(value);
        Ok(true)
    }

    fn valid(&self) -> bool {
        self.current_key.is_some() && self.current_value.is_some()
    }

    fn key(&self) -> Result<Option<&[u8]>> {
        Ok(self.current_key)
    }

    fn take_key(&mut self) -> Result<Option<Bytes>> {
        Ok(self.current_key.map(unsafe_bytes))
    }

    fn take_value(&mut self) -> Result<Option<KvValue>> {
        Ok(self
            .current_value
            .map(|v| KvValue::encoded(unsafe_bytes(v))))
    }
}

impl SkiplistMemtable {
    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self::with_buffer(vec![0u8; capacity])
    }

    pub(crate) fn with_buffer(buffer: Vec<u8>) -> Self {
        let capacity = buffer.len();
        assert!(
            capacity > NODE_HEADER_SIZE,
            "capacity must be greater than 32"
        );
        Self {
            buffer,
            data_end: 0,
            arena_cursor: capacity,
            heads: [NULL_OFFSET; MAX_HEIGHT],
            max_height: 1,
            next_ordinal: 0,
            reclaimer: None,
        }
    }

    pub(crate) fn with_buffer_and_reclaimer(buffer: Vec<u8>, reclaimer: MemtableReclaimer) -> Self {
        let mut memtable = Self::with_buffer(buffer);
        memtable.reclaimer = Some(reclaimer);
        memtable
    }

    fn entry_size(key_len: usize, value_len: usize) -> usize {
        4 + 4 + key_len + value_len
    }

    fn node_size(height: usize) -> usize {
        NODE_HEADER_SIZE + height * 4
    }

    fn has_space(&self, needed: usize) -> Result<()> {
        if self.data_end + needed > self.arena_cursor {
            return Err(Error::MemtableFull {
                needed,
                remaining: self.arena_cursor.saturating_sub(self.data_end),
            });
        }
        Ok(())
    }

    fn alloc_arena(&mut self, len: usize) -> Result<usize> {
        self.has_space(len)?;
        let start = self.arena_cursor - len;
        self.arena_cursor = start;
        Ok(start)
    }

    fn choose_height(ordinal: u32) -> usize {
        // SplitMix64-style mix on insertion ordinal to avoid key/order correlation.
        let mut bits = (ordinal as u64).wrapping_add(0x9e3779b97f4a7c15);
        bits = (bits ^ (bits >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        bits = (bits ^ (bits >> 27)).wrapping_mul(0x94d049bb133111eb);
        bits ^= bits >> 31;
        let mut height = 1usize;
        while height < MAX_HEIGHT && (bits & 0x3) == 0 {
            height += 1;
            bits >>= 2;
        }
        height
    }

    fn read_u32_le(&self, offset: usize) -> Option<u32> {
        let end = offset.checked_add(4)?;
        if end > self.buffer.len() {
            return None;
        }
        Some(u32::from_le_bytes(
            self.buffer[offset..end].try_into().ok()?,
        ))
    }

    fn write_u32_le(&mut self, offset: usize, value: u32) -> Result<()> {
        let end = offset
            .checked_add(4)
            .ok_or_else(|| Error::InvalidState("offset overflow".to_string()))?;
        if end > self.buffer.len() {
            return Err(Error::InvalidState("offset out of range".to_string()));
        }
        self.buffer[offset..end].copy_from_slice(&value.to_le_bytes());
        Ok(())
    }

    fn node_offset(node: u32) -> usize {
        node as usize
    }

    fn node_height(&self, node: u32) -> Option<usize> {
        let off = Self::node_offset(node);
        let height_pos = off.checked_add(NODE_HEIGHT_POS)?;
        let header_end = off.checked_add(NODE_HEADER_SIZE)?;
        if header_end > self.buffer.len() {
            return None;
        }
        Some(self.buffer[height_pos] as usize)
    }

    fn node_entry_offset(&self, node: u32) -> Option<usize> {
        let off = Self::node_offset(node);
        Some(self.read_u32_le(off.checked_add(NODE_ENTRY_OFFSET_POS)?)? as usize)
    }

    fn node_key_start(&self, node: u32) -> Option<usize> {
        let off = Self::node_offset(node);
        Some(self.read_u32_le(off.checked_add(NODE_KEY_START_POS)?)? as usize)
    }

    fn node_key_len(&self, node: u32) -> Option<usize> {
        let off = Self::node_offset(node);
        Some(self.read_u32_le(off.checked_add(NODE_KEY_LEN_POS)?)? as usize)
    }

    fn node_key_prefix(&self, node: u32) -> Option<&[u8]> {
        let off = Self::node_offset(node);
        let start = off.checked_add(NODE_KEY_PREFIX_POS)?;
        let end = start.checked_add(NODE_KEY_PREFIX_SIZE)?;
        if end > self.buffer.len() {
            return None;
        }
        Some(&self.buffer[start..end])
    }

    fn node_next(&self, node: u32, level: usize) -> Option<u32> {
        let height = self.node_height(node)?;
        if level >= height {
            return None;
        }
        let pos = Self::node_offset(node)
            .checked_add(NODE_HEADER_SIZE)?
            .checked_add(level * 4)?;
        self.read_u32_le(pos)
    }

    pub(crate) fn first_node_offset(&self) -> Option<u32> {
        let node = self.heads[0];
        if node == NULL_OFFSET {
            None
        } else {
            Some(node)
        }
    }

    pub(crate) fn lower_bound_node_offset(&self, target: &[u8]) -> Option<u32> {
        let node = self.lower_bound_node(target);
        if node == NULL_OFFSET {
            None
        } else {
            Some(node)
        }
    }

    pub(crate) fn next_node_offset(&self, node: u32) -> Option<u32> {
        let next = self.node_next(node, 0)?;
        if next == NULL_OFFSET {
            None
        } else {
            Some(next)
        }
    }

    pub(crate) fn node_entry(&self, node: u32) -> Option<(&[u8], &[u8])> {
        self.node_key_value(node)
    }

    /// Returns the contiguous key-value payload range and key length for a node.
    pub(crate) fn node_entry_range(&self, node: u32) -> Option<(Range<usize>, usize)> {
        let entry_offset = self.node_entry_offset(node)?;
        let key_start = self.node_key_start(node)?;
        let key_len = self.node_key_len(node)?;
        if entry_offset.checked_add(8)? != key_start {
            return None;
        }
        let value_len = self.read_u32_le(entry_offset.checked_add(4)?)? as usize;
        let value_end = key_start.checked_add(key_len)?.checked_add(value_len)?;
        if value_end > self.data_end {
            return None;
        }
        Some((key_start..value_end, key_len))
    }

    pub(crate) fn entry_bytes(&self, range: &Range<usize>) -> Option<&[u8]> {
        if range.start > range.end || range.end > self.data_end {
            return None;
        }
        Some(&self.buffer[range.clone()])
    }

    fn set_node_next(&mut self, node: u32, level: usize, next: u32) -> Result<()> {
        let height = self
            .node_height(node)
            .ok_or_else(|| Error::InvalidState("invalid node".to_string()))?;
        if level >= height {
            return Err(Error::InvalidState(format!(
                "invalid node level {} for height {}",
                level, height
            )));
        }
        let pos = Self::node_offset(node)
            .checked_add(NODE_HEADER_SIZE)
            .and_then(|v| v.checked_add(level * 4))
            .ok_or_else(|| Error::InvalidState("offset overflow".to_string()))?;
        self.write_u32_le(pos, next)
    }

    fn level_next(&self, node: u32, level: usize) -> u32 {
        if node == NULL_OFFSET {
            self.heads[level]
        } else {
            self.node_next(node, level).unwrap_or(NULL_OFFSET)
        }
    }

    fn node_key(&self, node: u32) -> Option<&[u8]> {
        let key_start = self.node_key_start(node)?;
        let key_len = self.node_key_len(node)?;
        let key_end = key_start.checked_add(key_len)?;
        if key_end > self.data_end {
            return None;
        }
        Some(&self.buffer[key_start..key_end])
    }

    fn node_key_value(&self, node: u32) -> Option<(&[u8], &[u8])> {
        let entry_offset = self.node_entry_offset(node)?;
        let key = self.node_key(node)?;
        let value_len = self.read_u32_le(entry_offset.checked_add(4)?)? as usize;
        let value_start = self
            .node_key_start(node)?
            .checked_add(self.node_key_len(node)?)?;
        let value_end = value_start.checked_add(value_len)?;
        if value_end > self.data_end {
            return None;
        }
        Some((key, &self.buffer[value_start..value_end]))
    }

    fn compare_u64_prefixes(left: &[u8], right: &[u8]) -> Option<Ordering> {
        debug_assert_eq!(left.len(), right.len());
        debug_assert!(left.len() == U64_PREFIX_SIZE || left.len() == NODE_KEY_PREFIX_SIZE);

        let left_first = u64::from_be_bytes(left[..U64_PREFIX_SIZE].try_into().ok()?);
        let right_first = u64::from_be_bytes(right[..U64_PREFIX_SIZE].try_into().ok()?);
        let first_cmp = left_first.cmp(&right_first);
        if first_cmp != Ordering::Equal || left.len() == U64_PREFIX_SIZE {
            return Some(first_cmp);
        }

        let left_second = u64::from_be_bytes(
            left[U64_PREFIX_SIZE..NODE_KEY_PREFIX_SIZE]
                .try_into()
                .ok()?,
        );
        let right_second = u64::from_be_bytes(
            right[U64_PREFIX_SIZE..NODE_KEY_PREFIX_SIZE]
                .try_into()
                .ok()?,
        );
        Some(left_second.cmp(&right_second))
    }

    fn split_ref_key<'a>(
        key: &'a RefKey<'_>,
        prefix: &'a mut [u8; NODE_KEY_PREFIX_SIZE],
    ) -> (&'a [u8], &'a [u8]) {
        let encoded_prefix = key.encoded_prefix();
        let (prefix_start, prefix_end) = prefix.split_at_mut(encoded_prefix.len());
        prefix_start.copy_from_slice(&encoded_prefix);
        let prefix_end_len = prefix_end.len().min(key.data().len());
        let (data_prefix, tail) = key.data().split_at(prefix_end_len);
        prefix_end[..prefix_end_len].copy_from_slice(data_prefix);
        (&prefix[..encoded_prefix.len() + prefix_end_len], tail)
    }

    // The probe carries exactly the bytes used for the cached-prefix comparison. Its
    // remaining bytes are borrowed from either a raw encoded key or the RefKey payload.
    fn compare_node_key(&self, node: u32, prefix: &[u8], tail: &[u8]) -> Option<Ordering> {
        let node_key_len = self.node_key_len(node)?;
        let prefix_len = node_key_len.min(prefix.len());
        let node_prefix = self.node_key_prefix(node)?;
        let prefix_cmp = if prefix_len == U64_PREFIX_SIZE || prefix_len == NODE_KEY_PREFIX_SIZE {
            Self::compare_u64_prefixes(&node_prefix[..prefix_len], &prefix[..prefix_len])?
        } else {
            node_prefix[..prefix_len].cmp(&prefix[..prefix_len])
        };
        if prefix_cmp != Ordering::Equal {
            return Some(prefix_cmp);
        }
        if node_key_len == prefix_len || tail.is_empty() {
            return Some(node_key_len.cmp(&(prefix.len() + tail.len())));
        }
        let node_key = self.node_key(node)?;
        Some(node_key[prefix_len..].cmp(tail))
    }

    fn find_greater_or_equal_node(&self, key: &[u8]) -> u32 {
        let (prefix, tail) = key.split_at(key.len().min(NODE_KEY_PREFIX_SIZE));
        let mut current = NULL_OFFSET;
        let mut last_bigger = NULL_OFFSET;
        for level in (0..self.max_height).rev() {
            loop {
                let next = self.level_next(current, level);
                if next == NULL_OFFSET || next == last_bigger {
                    break;
                }
                match self.compare_node_key(next, prefix, tail) {
                    Some(Ordering::Less) => current = next,
                    Some(Ordering::Equal | Ordering::Greater) | None => {
                        last_bigger = next;
                        break;
                    }
                }
            }
        }
        if last_bigger != NULL_OFFSET {
            last_bigger
        } else {
            self.level_next(current, 0)
        }
    }

    fn find_predecessors_for_key(&self, prefix: &[u8], tail: &[u8]) -> [u32; MAX_HEIGHT] {
        let mut update = [NULL_OFFSET; MAX_HEIGHT];
        let mut current = NULL_OFFSET;
        let mut last_not_after = NULL_OFFSET;
        for level in (0..self.max_height).rev() {
            loop {
                let next = self.level_next(current, level);
                if next == NULL_OFFSET || next == last_not_after {
                    break;
                }
                match self.compare_node_key(next, prefix, tail) {
                    Some(Ordering::Less) => current = next,
                    Some(Ordering::Equal | Ordering::Greater) | None => {
                        last_not_after = next;
                        break;
                    }
                }
            }
            update[level] = current;
        }
        update
    }

    fn lower_bound_node(&self, key: &[u8]) -> u32 {
        self.find_greater_or_equal_node(key)
    }

    fn alloc_node(
        &mut self,
        entry_offset: usize,
        key_start: usize,
        key_len: usize,
        height: usize,
    ) -> Result<u32> {
        let node_size = Self::node_size(height);
        let node_start = self.alloc_arena(node_size)?;
        let node = u32::try_from(node_start)
            .map_err(|_| Error::InvalidState("memtable node offset exceeds u32".to_string()))?;
        let mut key_prefix = [0u8; NODE_KEY_PREFIX_SIZE];
        let prefix_len = key_len.min(NODE_KEY_PREFIX_SIZE);
        key_prefix[..prefix_len].copy_from_slice(&self.buffer[key_start..key_start + prefix_len]);
        let mut slice = &mut self.buffer[node_start..node_start + node_size];
        slice.put_u32_le(
            u32::try_from(entry_offset)
                .map_err(|_| Error::InvalidState("entry offset exceeds u32".to_string()))?,
        );
        slice.put_u32_le(
            u32::try_from(key_start)
                .map_err(|_| Error::InvalidState("key start exceeds u32".to_string()))?,
        );
        slice.put_u32_le(
            u32::try_from(key_len)
                .map_err(|_| Error::InvalidState("key length exceeds u32".to_string()))?,
        );
        slice.put_u8(height as u8);
        slice.put_slice(&[0u8; 3]);
        slice.put_slice(&key_prefix);
        for _ in 0..height {
            slice.put_u32_le(NULL_OFFSET);
        }
        Ok(node)
    }

    fn link_node(&mut self, node: u32, height: usize, update: &[u32; MAX_HEIGHT]) -> Result<()> {
        for (level, pred) in update.iter().copied().enumerate().take(height) {
            let next = if pred == NULL_OFFSET {
                self.heads[level]
            } else {
                self.node_next(pred, level)
                    .ok_or_else(|| Error::InvalidState("invalid predecessor node".to_string()))?
            };
            self.set_node_next(node, level, next)?;
            if pred == NULL_OFFSET {
                self.heads[level] = node;
            } else {
                self.set_node_next(pred, level, node)?;
            }
        }
        self.max_height = self.max_height.max(height);
        Ok(())
    }

    fn write_data(&mut self, key: &[u8], value: &[u8]) -> usize {
        let start = self.data_end;
        let end = start + Self::entry_size(key.len(), value.len());
        let mut slice = &mut self.buffer[start..end];
        slice.put_u32_le(key.len() as u32);
        slice.put_u32_le(value.len() as u32);
        slice.put_slice(key);
        slice.put_slice(value);
        self.data_end = end;
        start
    }

    fn append_ref_with_predecessors(
        &mut self,
        key: &RefKey<'_>,
        value: &RefValue<'_>,
        num_columns: usize,
        update: &[u32; MAX_HEIGHT],
    ) -> Result<()> {
        let key_len = key.encoded_len();
        let value_len = value.encoded_len(num_columns);
        let ordinal = self.next_ordinal;
        let height = Self::choose_height(ordinal);
        let data_len = Self::entry_size(key_len, value_len);
        let node_len = Self::node_size(height);
        self.has_space(data_len + node_len)?;
        let start = self.data_end;
        let end = start + data_len;
        let mut slice = &mut self.buffer[start..end];
        slice.put_u32_le(key_len as u32);
        slice.put_u32_le(value_len as u32);
        encode_key_ref_into(key, &mut slice);
        encode_value_ref_into(value, num_columns, &mut slice);
        self.data_end = end;
        let key_start = start
            .checked_add(8)
            .ok_or_else(|| Error::InvalidState("key start overflow".to_string()))?;
        let node = self.alloc_node(start, key_start, key_len, height)?;
        self.link_node(node, height, update)?;
        self.next_ordinal = self
            .next_ordinal
            .checked_add(1)
            .ok_or_else(|| Error::InvalidState("memtable ordinal overflow".to_string()))?;
        Ok(())
    }
}

impl Memtable for SkiplistMemtable {
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        let ordinal = self.next_ordinal;
        let height = Self::choose_height(ordinal);
        let data_len = Self::entry_size(key.len(), value.len());
        let node_len = Self::node_size(height);
        self.has_space(data_len + node_len)?;
        let (prefix, tail) = key.split_at(key.len().min(NODE_KEY_PREFIX_SIZE));
        let update = self.find_predecessors_for_key(prefix, tail);
        let entry_offset = self.write_data(key, value);
        let key_start = entry_offset
            .checked_add(8)
            .ok_or_else(|| Error::InvalidState("key start overflow".to_string()))?;
        let node = self.alloc_node(entry_offset, key_start, key.len(), height)?;
        self.link_node(node, height, &update)?;
        self.next_ordinal = self
            .next_ordinal
            .checked_add(1)
            .ok_or_else(|| Error::InvalidState("memtable ordinal overflow".to_string()))?;
        Ok(())
    }

    fn put_ref(
        &mut self,
        key: &RefKey<'_>,
        value: &RefValue<'_>,
        num_columns: usize,
    ) -> Result<()> {
        let mut key_prefix = [0; NODE_KEY_PREFIX_SIZE];
        let (prefix, tail) = Self::split_ref_key(key, &mut key_prefix);
        let update = self.find_predecessors_for_key(prefix, tail);
        self.append_ref_with_predecessors(key, value, num_columns, &update)
    }

    fn get(&self, key: &[u8]) -> Option<&[u8]> {
        let node = self.lower_bound_node(key);
        if node == NULL_OFFSET {
            return None;
        }
        let (entry_key, value) = self.node_key_value(node)?;
        if entry_key == key { Some(value) } else { None }
    }

    fn visit_values_until<F>(&self, key: &[u8], mut visitor: F) -> Result<ControlFlow<()>>
    where
        F: FnMut(&[u8]) -> Result<ControlFlow<()>>,
    {
        let mut node = self.lower_bound_node(key);
        while node != NULL_OFFSET {
            let Some((entry_key, value)) = self.node_key_value(node) else {
                break;
            };
            if entry_key == key {
                // Borrow the lookup key and defer the successor read until the visitor continues.
                if visitor(value)?.is_break() {
                    return Ok(ControlFlow::Break(()));
                }
            } else if entry_key > key {
                break;
            }
            node = self.node_next(node, 0).unwrap_or(NULL_OFFSET);
        }
        Ok(ControlFlow::Continue(()))
    }

    fn remaining_capacity(&self) -> usize {
        self.arena_cursor.saturating_sub(self.data_end)
    }

    fn is_empty(&self) -> bool {
        self.data_end == 0
    }

    fn data_offset(&self) -> usize {
        self.data_end
    }

    fn write_data_range(
        &self,
        start_offset: usize,
        end_offset: usize,
        writer: &mut dyn crate::file::SequentialWriteFile,
    ) -> Result<usize> {
        if start_offset > end_offset || end_offset > self.data_end {
            return Err(Error::InvalidState(format!(
                "invalid skiplist memtable data range [{}, {}) with end {}",
                start_offset, end_offset, self.data_end
            )));
        }
        let bytes = &self.buffer[start_offset..end_offset];
        writer.write(bytes)?;
        Ok(bytes.len())
    }

    fn put_ref_or_replace(
        &mut self,
        key: &RefKey<'_>,
        value: &RefValue<'_>,
        num_columns: usize,
        sealed_data_end: usize,
    ) -> Result<()> {
        let key_len = key.encoded_len();
        let mut key_prefix = [0; NODE_KEY_PREFIX_SIZE];
        let (prefix, tail) = Self::split_ref_key(key, &mut key_prefix);
        // The predecessor splice and candidate stay inside this exclusive borrow. Appending a
        // duplicate before the first equal key preserves latest-first ordering.
        let update = self.find_predecessors_for_key(prefix, tail);
        let node = self.level_next(update[0], 0);
        if node != NULL_OFFSET
            && self.node_key(node).and_then(|key| key.strip_prefix(prefix)) == Some(tail)
            && let Some(entry_offset) = self.node_entry_offset(node)
            && entry_offset >= sealed_data_end
            && let Some(stored_value_len) = self.read_u32_le(entry_offset + 4)
            && stored_value_len as usize == value.encoded_len(num_columns)
        {
            let value_start = entry_offset + 8 + key_len;
            let mut value_buf =
                &mut self.buffer[value_start..value_start + stored_value_len as usize];
            encode_value_ref_into(value, num_columns, &mut value_buf);
            return Ok(());
        }
        self.append_ref_with_predecessors(key, value, num_columns, &update)
    }

    fn iter(&self) -> Self::KvIter<'_> {
        MemtableKvIterator::new(self)
    }

    type KvIter<'a>
        = MemtableKvIterator<'a>
    where
        Self: 'a;
}

impl Drop for SkiplistMemtable {
    fn drop(&mut self) {
        if let Some(reclaimer) = &self.reclaimer {
            reclaimer(self.buffer.len() as u64);
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/memtable/skiplist.rs"]
mod tests;
