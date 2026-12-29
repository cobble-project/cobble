use crate::error::{Error, Result};
use crate::merge_operator::MergeOperator;
use crate::schema::{DEFAULT_COLUMN_FAMILY_ID, Schema};
use crate::time::TimeProvider;
use bytes::{Buf, BufMut, Bytes, BytesMut};

/// Size of the physical bucket prefix in every encoded storage key.
pub(crate) const ENCODED_KEY_BUCKET_BYTES: usize = 2;
/// Size of the bucket and column-family prefix in every encoded storage key.
pub(crate) const ENCODED_KEY_PREFIX_BYTES: usize = ENCODED_KEY_BUCKET_BYTES + 1;

/// Encodes a bucket so lexicographic encoded-key order matches numeric bucket order.
///
/// This is part of Cobble's physical key format. Snapshot manifests version 2 reference SSTs
/// written with this big-endian prefix.
#[inline]
pub(crate) fn encode_bucket_prefix(bucket: u16) -> [u8; ENCODED_KEY_BUCKET_BYTES] {
    bucket.to_be_bytes()
}

/// Decodes the bucket prefix from an encoded storage key.
#[inline]
pub(crate) fn decode_bucket_prefix(bytes: &[u8]) -> Option<u16> {
    bytes
        .get(..ENCODED_KEY_BUCKET_BYTES)
        .map(|prefix| u16::from_be_bytes([prefix[0], prefix[1]]))
}

pub(crate) struct Key {
    /// Logical namespace / group identifier.
    /// Used to partition the keyspace (e.g., different logical groups or column families).
    bucket: u16,

    /// Internal column family id.
    column_family: u8,

    /// Raw key bytes.
    /// The caller decides the encoding (prefixes, big-endian integers, varints, etc.).
    data: Bytes,
}

#[derive(Clone, Copy)]
pub(crate) struct RefKey<'a> {
    /// Logical namespace / group identifier.
    bucket: u16,
    /// Internal column family id.
    column_family: u8,
    /// Raw key bytes.
    data: &'a [u8],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum ValueType {
    /// Upsert semantics: insert or overwrite an existing value.
    Put = 0b0000_0001,

    /// Tombstone semantics: marks a key/field as deleted.
    Delete = 0b0001_0001,

    /// Merge semantics: requires a merge operator during reads/compaction.
    Merge = 0b0000_0010,

    /// Upsert semantics where payload references value-log storage.
    PutSeparated = 0b0000_0101,

    /// Merge semantics where payload references value-log storage.
    MergeSeparated = 0b0000_0110,

    /// Lazy merge chain for separated payloads during compaction.
    MergeSeparatedArray = 0b0000_1110,

    /// Lazy merge chain for separated payloads during compaction, which is also a terminal value.
    PutSeparatedArray = 0b0000_1111,
}

const VALUE_TYPE_TERMINAL_BIT: u8 = 0b0000_0001;
const VALUE_TYPE_MERGE_BIT: u8 = 0b0000_0010;
const VALUE_TYPE_SEPARATED_BIT: u8 = 0b0000_0100;
const VALUE_TYPE_ARRAY_BIT: u8 = 0b0000_1000;

// The anti-mask for merge-separated array items rejects Delete and Array variants.
const VALUE_TYPE_MERGE_ARRAY_ITEM_ANTI_MASK: u8 = 0b0001_1000;

#[derive(Clone)]
pub(crate) struct Column {
    /// Write semantics of this column (Put/Delete/Merge).
    pub(crate) value_type: ValueType,

    /// Raw column bytes.
    data: Bytes,
}

#[derive(Clone, Copy)]
pub(crate) struct RefColumn<'a> {
    /// Write semantics of this column (Put/Delete/Merge).
    pub(crate) value_type: ValueType,
    /// Raw column bytes.
    data: &'a [u8],
}

#[derive(Clone)]
pub(crate) struct Value {
    /// A value may consist of multiple logical columns/fields.
    /// Each column is optional and may be absent within a value.
    pub(crate) columns: Vec<Option<Column>>,
    /// Optional expiration timestamp (seconds since epoch).
    pub(crate) expired_at: Option<u32>,
}

pub(crate) struct RefValue<'a> {
    /// A value may consist of multiple logical columns/fields.
    /// Each column is optional and may be absent within a value.
    pub(crate) columns: Vec<Option<RefColumn<'a>>>,
    /// Optional expiration timestamp (seconds since epoch).
    pub(crate) expired_at: Option<u32>,
}

/// Owning row-codec bytes and their physical TTL-header layout.
/// No-TTL SST slices retain their block allocation instead of copying in a zero TTL header.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct EncodedValue {
    bytes: Bytes,
    has_ttl: bool,
}

impl EncodedValue {
    pub(crate) fn new(bytes: Bytes, has_ttl: bool) -> Self {
        Self { bytes, has_ttl }
    }

    pub(crate) fn bytes(&self) -> &Bytes {
        &self.bytes
    }

    pub(crate) fn has_ttl(&self) -> bool {
        self.has_ttl
    }

    pub(crate) fn decode(mut self, num_columns: usize) -> Result<Value> {
        crate::sst::row_codec::decode_value_with_ttl(&mut self.bytes, num_columns, self.has_ttl)
    }

    pub(crate) fn decode_masked(
        mut self,
        num_columns: usize,
        decode_mask: &[u8],
        terminal_mask: Option<&mut [u8]>,
    ) -> Result<Value> {
        crate::sst::row_codec::decode_value_masked_with_ttl(
            &mut self.bytes,
            num_columns,
            decode_mask,
            terminal_mask,
            self.has_ttl,
        )
    }
}

/// Values carried through iterators, retaining encoded bytes until a consumer needs columns.
pub(crate) enum KvValue {
    /// Complete row-codec bytes, including the TTL header when the source format stores one.
    Encoded(EncodedValue),
    /// Structured columns after decoding, schema evolution, or merge evaluation.
    Decoded(Value),
}

impl KvValue {
    /// Memtables and canonical row-codec producers always include a TTL header.
    pub(crate) fn encoded(bytes: Bytes) -> Self {
        Self::Encoded(EncodedValue::new(bytes, true))
    }

    /// Returns true if this is an encoded value.
    #[inline]
    pub(crate) fn is_encoded(&self) -> bool {
        matches!(self, KvValue::Encoded(_))
    }

    /// Takes canonical memtable row-codec bytes without copying.
    /// Panics for decoded values or a source that omits the TTL header.
    #[inline]
    pub(crate) fn unwrap_encoded(self) -> Bytes {
        match self {
            KvValue::Encoded(b) => {
                assert!(b.has_ttl, "expected canonical value with TTL header");
                b.bytes
            }
            KvValue::Decoded(_) => panic!("expected KvValue::Encoded, got Decoded"),
        }
    }

    /// Consumes this KvValue and returns a decoded Value.
    /// If already Decoded, returns the value directly (no copy).
    /// If Encoded, decodes using the row codec format.
    pub(crate) fn into_decoded(self, num_columns: usize) -> Result<Value> {
        match self {
            KvValue::Encoded(b) => b.decode(num_columns),
            KvValue::Decoded(v) => Ok(v),
        }
    }

    /// Returns the expired_at timestamp without consuming the value.
    pub(crate) fn expired_at(&self) -> Result<Option<u32>> {
        match self {
            KvValue::Encoded(b) => {
                use crate::sst::row_codec::value_expired_at;
                if b.has_ttl {
                    value_expired_at(&b.bytes)
                } else {
                    Ok(None)
                }
            }
            KvValue::Decoded(v) => Ok(v.expired_at),
        }
    }

    /// Returns whether all columns are terminal without consuming the value.
    pub(crate) fn is_terminal(&self, num_columns: usize) -> Result<bool> {
        match self {
            KvValue::Encoded(b) => {
                use crate::sst::row_codec::value_is_terminal_with_ttl;
                value_is_terminal_with_ttl(&b.bytes, num_columns, b.has_ttl)
            }
            KvValue::Decoded(v) => Ok(v.is_terminal()),
        }
    }
}

impl Key {
    /// Creates a new `Key`.
    ///
    /// \- `bucket`: logical namespace / group id
    /// \- `data`: raw key bytes
    pub(crate) fn new(bucket: u16, data: impl Into<Bytes>) -> Self {
        Self::new_with_column_family(bucket, 0, data)
    }

    /// Creates a new `Key` in a specific column family.
    pub(crate) fn new_with_column_family(
        bucket: u16,
        column_family: u8,
        data: impl Into<Bytes>,
    ) -> Self {
        Self {
            bucket,
            column_family,
            data: data.into(),
        }
    }

    /// Returns the group identifier.
    pub(crate) fn bucket(&self) -> u16 {
        self.bucket
    }

    /// Returns the internal column family id.
    pub(crate) fn column_family(&self) -> u8 {
        self.column_family
    }

    /// Returns the raw key bytes.
    pub(crate) fn data(&self) -> &Bytes {
        &self.data
    }

    /// Take & return the ownership of the data.
    pub(crate) fn take_data(&mut self) -> Bytes {
        std::mem::take(&mut self.data)
    }
}

pub(crate) fn key_bucket(key: &[u8]) -> Option<u16> {
    if key.len() < ENCODED_KEY_PREFIX_BYTES {
        return None;
    }
    decode_bucket_prefix(key)
}

pub(crate) fn key_column_family(key: &[u8]) -> Option<u8> {
    (key.len() >= ENCODED_KEY_PREFIX_BYTES).then(|| key[ENCODED_KEY_BUCKET_BYTES])
}

impl ValueType {
    #[inline]
    pub(crate) fn encode_tag(self) -> u8 {
        self as u8
    }

    #[inline]
    pub(crate) fn decode_tag(byte: u8) -> Result<Self> {
        match byte {
            x if x == ValueType::Put as u8 => Ok(ValueType::Put),
            x if x == ValueType::Delete as u8 => Ok(ValueType::Delete),
            x if x == ValueType::Merge as u8 => Ok(ValueType::Merge),
            x if x == ValueType::PutSeparated as u8 => Ok(ValueType::PutSeparated),
            x if x == ValueType::MergeSeparated as u8 => Ok(ValueType::MergeSeparated),
            x if x == ValueType::MergeSeparatedArray as u8 => Ok(ValueType::MergeSeparatedArray),
            x if x == ValueType::PutSeparatedArray as u8 => Ok(ValueType::PutSeparatedArray),
            _ => Err(Error::IoError(format!("Invalid ValueType: {}", byte))),
        }
    }

    #[inline]
    pub(crate) fn is_terminal(self) -> bool {
        self.encode_tag() & VALUE_TYPE_TERMINAL_BIT != 0
    }

    #[inline]
    pub(crate) fn is_merge_separated_array_item(self) -> bool {
        self.encode_tag() & VALUE_TYPE_MERGE_ARRAY_ITEM_ANTI_MASK == 0
    }

    #[inline]
    pub(crate) fn uses_separated_storage(self) -> bool {
        self.encode_tag() & VALUE_TYPE_SEPARATED_BIT != 0
    }
}

pub(crate) fn decode_merge_separated_array(data: &[u8]) -> Result<Vec<RefColumn<'_>>> {
    let mut columns = Vec::new();
    let mut buf = data;
    while buf.remaining() > 0 {
        if buf.remaining() < 5 {
            return Err(Error::IoError(format!(
                "MergeSeparatedArray entry header too small: {}",
                buf.remaining()
            )));
        }
        let value_type = ValueType::decode_tag(buf.get_u8())?;
        if !value_type.is_merge_separated_array_item() {
            return Err(Error::IoError(format!(
                "MergeSeparatedArray cannot contain nested type {:?}",
                value_type
            )));
        }
        let data_len = buf.get_u32_le() as usize;
        if buf.remaining() < data_len {
            return Err(Error::IoError(format!(
                "MergeSeparatedArray entry truncated: expected {} bytes, got {}",
                data_len,
                buf.remaining()
            )));
        }
        columns.push(RefColumn::new(value_type, &buf[..data_len]));
        buf = &buf[data_len..];
    }
    Ok(columns)
}

pub(crate) fn encode_merge_separated_array(columns: &[RefColumn<'_>]) -> Result<Vec<u8>> {
    let mut total_size = 0usize;
    for column in columns {
        match column.value_type {
            ValueType::MergeSeparatedArray | ValueType::PutSeparatedArray => {
                total_size = total_size.checked_add(column.data().len()).ok_or_else(|| {
                    Error::IoError("MergeSeparatedArray payload size overflow".to_string())
                })?;
            }
            value_type if value_type.is_merge_separated_array_item() => {
                total_size = total_size
                    .checked_add(1 + 4 + column.data().len())
                    .ok_or_else(|| {
                        Error::IoError("MergeSeparatedArray payload size overflow".to_string())
                    })?;
            }
            value_type => {
                return Err(Error::IoError(format!(
                    "MergeSeparatedArray cannot contain type {:?}",
                    value_type
                )));
            }
        }
    }

    let mut buf = BytesMut::with_capacity(total_size);
    for column in columns {
        match column.value_type {
            ValueType::MergeSeparatedArray | ValueType::PutSeparatedArray => {
                buf.put_slice(column.data())
            }
            value_type if value_type.is_merge_separated_array_item() => {
                buf.put_u8(value_type.encode_tag());
                buf.put_u32_le(column.data().len() as u32);
                buf.put_slice(column.data());
            }
            value_type => {
                return Err(Error::IoError(format!(
                    "MergeSeparatedArray cannot contain type {:?}",
                    value_type
                )));
            }
        }
    }
    Ok(buf.to_vec())
}

impl<'a> RefKey<'a> {
    pub(crate) fn new(bucket: u16, data: &'a [u8]) -> Self {
        Self::new_with_column_family(bucket, 0, data)
    }

    pub(crate) fn new_with_column_family(bucket: u16, column_family: u8, data: &'a [u8]) -> Self {
        Self {
            bucket,
            column_family,
            data,
        }
    }

    pub(crate) fn bucket(&self) -> u16 {
        self.bucket
    }

    pub(crate) fn column_family(&self) -> u8 {
        self.column_family
    }

    pub(crate) fn data(&self) -> &[u8] {
        self.data
    }

    pub(crate) fn encoded_len(&self) -> usize {
        ENCODED_KEY_PREFIX_BYTES + self.data.len()
    }

    pub(crate) fn encoded_prefix(&self) -> [u8; ENCODED_KEY_PREFIX_BYTES] {
        let [hi, lo] = encode_bucket_prefix(self.bucket);
        [hi, lo, self.column_family]
    }
}

impl Column {
    /// Creates a new `Column`.
    ///
    /// \- `value_type`: write semantics (Put/Delete/Merge)
    /// \- `data`: raw column bytes
    pub(crate) fn new(value_type: ValueType, data: impl Into<Bytes>) -> Self {
        Self {
            value_type,
            data: data.into(),
        }
    }

    /// Returns the value type.
    pub(crate) fn value_type(&self) -> &ValueType {
        &self.value_type
    }

    /// Returns the raw column bytes.
    pub(crate) fn data(&self) -> &Bytes {
        &self.data
    }

    fn as_ref_column(&self) -> RefColumn<'_> {
        RefColumn::new(self.value_type, self.data())
    }

    /// Reuse the newer payload without losing an empty Put/Delete's history barrier.
    fn merge_empty_base(&self, mut newer: Column) -> Column {
        if self.value_type.is_terminal() {
            newer.value_type = match newer.value_type {
                ValueType::Merge => ValueType::Put,
                ValueType::MergeSeparated => ValueType::PutSeparated,
                ValueType::MergeSeparatedArray => ValueType::PutSeparatedArray,
                terminal => terminal,
            };
        }
        newer
    }

    /// Merges this column with a newer column, consuming both.
    ///
    /// Merge semantics:
    /// - If `newer` is `Put` or `Delete`, it replaces `self` entirely (moves `newer`).
    /// - If `newer` is `Merge`, the data is concatenated to `self`'s data (reuses `self`'s buffer).
    ///
    /// This API takes ownership to minimize clones for performance.
    pub(crate) fn merge(
        self,
        mut newer: Column,
        merge_operator: &dyn MergeOperator,
        time_provider: Option<&dyn TimeProvider>,
    ) -> Result<Column> {
        match newer.value_type {
            ValueType::Put
            | ValueType::PutSeparated
            | ValueType::Delete
            | ValueType::PutSeparatedArray => Ok(newer),
            ValueType::Merge | ValueType::MergeSeparated | ValueType::MergeSeparatedArray => {
                if self.value_type.uses_separated_storage()
                    || newer.value_type.uses_separated_storage()
                {
                    return Self::merge_as_separated_array(self, newer);
                }
                // only merge/put/delete for self and merge for newer can reach here.
                match self.value_type {
                    ValueType::Delete => {
                        // If the existing column is a tombstone, we treat it as an empty value for merging.
                        newer.value_type = ValueType::Put;
                        Ok(newer)
                    }
                    ValueType::Put | ValueType::Merge => {
                        // Merge operators may override the resulting value type (e.g. Merge->Put
                        // for bounded data structures that have already collapsed historical state).
                        let fallback_value_type = self.value_type;
                        let (merged_value, override_value_type) = merge_operator.merge(
                            Bytes::from(self),
                            Bytes::from(newer),
                            time_provider,
                        )?;
                        Ok(Column::new(
                            Self::resolve_merged_value_type(
                                fallback_value_type,
                                override_value_type,
                            )?,
                            merged_value,
                        ))
                    }
                    _ => unreachable!(),
                }
            }
        }
    }

    /// Applies a contiguous run of merge operands.
    ///
    /// Inline-only runs use the merge operator directly. If the base or any operand uses separated
    /// storage, the complete run is encoded once as a flat separated array.
    fn merge_batch(
        self,
        operands: Vec<Column>,
        merge_operator: &dyn MergeOperator,
        time_provider: Option<&dyn TimeProvider>,
    ) -> Result<Column> {
        debug_assert!(matches!(
            self.value_type,
            ValueType::Put
                | ValueType::Merge
                | ValueType::PutSeparated
                | ValueType::MergeSeparated
                | ValueType::PutSeparatedArray
                | ValueType::MergeSeparatedArray
        ));
        debug_assert!(!self.data.is_empty());
        debug_assert!(operands.iter().all(|operand| matches!(
            operand.value_type,
            ValueType::Merge | ValueType::MergeSeparated | ValueType::MergeSeparatedArray
        )));

        if self.value_type.uses_separated_storage()
            || operands
                .iter()
                .any(|operand| operand.value_type.uses_separated_storage())
        {
            let value_type = if self.value_type.is_terminal() {
                ValueType::PutSeparatedArray
            } else {
                ValueType::MergeSeparatedArray
            };
            let columns: Vec<_> = std::iter::once(&self)
                .chain(operands.iter())
                .map(Column::as_ref_column)
                .collect();
            return Ok(Column::new(
                value_type,
                encode_merge_separated_array(&columns)?,
            ));
        }

        debug_assert!(matches!(self.value_type, ValueType::Put | ValueType::Merge));
        debug_assert!(
            operands
                .iter()
                .all(|operand| operand.value_type == ValueType::Merge)
        );
        let fallback_value_type = self.value_type;
        let operands = operands.into_iter().map(Bytes::from).collect();
        let (merged_value, override_value_type) =
            merge_operator.merge_batch(Bytes::from(self), operands, time_provider)?;
        Ok(Column::new(
            Self::resolve_merged_value_type(fallback_value_type, override_value_type)?,
            merged_value,
        ))
    }

    fn resolve_merged_value_type(
        fallback: ValueType,
        override_type: Option<ValueType>,
    ) -> Result<ValueType> {
        match override_type {
            Some(ValueType::Put) => Ok(ValueType::Put),
            Some(ValueType::Delete) => Ok(ValueType::Delete),
            Some(other) => Err(Error::InvalidState(format!(
                "merge operator returned non-terminal override value type: {:?}",
                other
            ))),
            None => Ok(fallback),
        }
    }

    fn merge_as_separated_array(self, newer: Column) -> Result<Column> {
        let value_type = if self.value_type.is_terminal() {
            ValueType::PutSeparatedArray
        } else {
            ValueType::MergeSeparatedArray
        };
        let older = self.into_merge_separated_array_input()?;
        let refs = [older.as_ref_column(), newer.as_ref_column()];
        let encoded = encode_merge_separated_array(&refs)?;
        Ok(Column::new(value_type, encoded))
    }

    fn into_merge_separated_array_input(self) -> Result<Column> {
        match self.value_type {
            ValueType::MergeSeparatedArray | ValueType::PutSeparatedArray => Ok(self),
            value_type if value_type.is_merge_separated_array_item() => Ok(self),
            value_type => Err(Error::IoError(format!(
                "Cannot encode {:?} into MergeSeparatedArray",
                value_type
            ))),
        }
    }
}

impl<'a> RefColumn<'a> {
    pub(crate) fn new(value_type: ValueType, data: &'a [u8]) -> Self {
        Self { value_type, data }
    }

    pub(crate) fn value_type(&self) -> &ValueType {
        &self.value_type
    }

    pub(crate) fn data(&self) -> &[u8] {
        self.data
    }
}

impl From<Column> for Bytes {
    fn from(value: Column) -> Self {
        value.data
    }
}

impl Value {
    /// Creates a new `Value` from a list of optional columns.
    pub(crate) fn new(columns: Vec<Option<Column>>) -> Self {
        Self::new_with_expired_at(columns, None)
    }

    pub(crate) fn new_with_expired_at(
        columns: Vec<Option<Column>>,
        expired_at: Option<u32>,
    ) -> Self {
        Self {
            columns,
            expired_at,
        }
    }

    /// Returns the optional columns.
    pub(crate) fn columns(&self) -> &[Option<Column>] {
        &self.columns
    }

    /// Returns the expiration timestamp if present.
    pub(crate) fn expired_at(&self) -> Option<u32> {
        self.expired_at
    }

    /// Checks if all columns are terminal (Put or Delete).
    pub(crate) fn is_terminal(&self) -> bool {
        self.columns
            .iter()
            .all(|col| col.as_ref().is_some_and(|c| c.value_type().is_terminal()))
    }

    pub(crate) fn terminal_mask(&self) -> Vec<u8> {
        let mask_size = self.columns.len().div_ceil(8).max(1);
        let mut mask = vec![0u8; mask_size];
        for (idx, col) in self.columns.iter().enumerate() {
            if col
                .as_ref()
                .is_some_and(|column| column.value_type().is_terminal())
            {
                mask[idx / 8] |= 1 << (idx % 8);
            }
        }
        mask
    }

    pub(crate) fn select_columns(mut self, indices: &[usize]) -> Value {
        let mut selected = Vec::with_capacity(indices.len());
        for &idx in indices {
            let column = self.columns.get_mut(idx).and_then(|col_opt| col_opt.take());
            selected.push(column);
        }
        Value::new_with_expired_at(selected, self.expired_at)
    }

    /// Merges this value with a newer value, consuming both.
    ///
    /// Columns at the same position are merged according to their types:
    /// - If the newer column is `None`, keep the older column (moved, not cloned).
    /// - If the newer column exists, merge it with the older column using `Column::merge`.
    ///
    /// The resulting value has the maximum number of columns from both values.
    /// This API takes ownership to minimize clones for performance.
    pub(crate) fn merge(
        self,
        newer: Value,
        schema: &Schema,
        time_provider: Option<&dyn TimeProvider>,
    ) -> Result<Value> {
        self.merge_in_column_family(newer, schema, DEFAULT_COLUMN_FAMILY_ID, time_provider)
    }

    pub(crate) fn merge_in_column_family(
        self,
        newer: Value,
        schema: &Schema,
        column_family_id: u8,
        time_provider: Option<&dyn TimeProvider>,
    ) -> Result<Value> {
        self.merge_with_callback(
            newer,
            schema,
            column_family_id,
            time_provider,
            &mut |_, _| {},
        )
    }

    /// Merges values ordered from oldest to newest, batching each contiguous merge run per column.
    ///
    /// A terminal value starts a new run. Inline-only runs use the merge operator once, while runs
    /// containing separated storage are flattened into one separated array encoding.
    pub(crate) fn merge_all_in_column_family(
        values: impl IntoIterator<Item = Value>,
        schema: &Schema,
        column_family_id: u8,
        time_provider: Option<&dyn TimeProvider>,
    ) -> Result<Value> {
        Self::try_merge_all_in_column_family(
            values.into_iter().map(Ok),
            schema,
            column_family_id,
            time_provider,
        )
    }

    /// Merges a fallible stream of values ordered from oldest to newest.
    ///
    /// Deduplication retains encoded values until this point. Accepting a fallible iterator lets
    /// decoding feed the batch merge directly, avoiding a second `Vec<Value>` containing the same
    /// chain and stopping immediately at the first malformed value.
    pub(crate) fn try_merge_all_in_column_family(
        values: impl IntoIterator<Item = Result<Value>>,
        schema: &Schema,
        column_family_id: u8,
        time_provider: Option<&dyn TimeProvider>,
    ) -> Result<Value> {
        let mut values = values.into_iter();
        let (lower, upper) = values.size_hint();
        let exact_value_count = (upper == Some(lower)).then_some(lower);
        let first = values
            .next()
            .expect("merge_all requires at least one value")?;
        let first_column_count = first.columns.len();
        let single_column_operand_capacity = if first_column_count == 1 {
            exact_value_count.unwrap_or_default().saturating_sub(1)
        } else {
            0
        };
        let mut merged_columns = first.columns;
        let mut pending_operands = (0..first_column_count)
            .map(|_| Vec::with_capacity(single_column_operand_capacity))
            .collect::<Vec<Vec<Column>>>();
        let mut latest_expired_at = first.expired_at;

        for value in values {
            let value = value?;
            latest_expired_at = value.expired_at;
            if merged_columns.len() < value.columns.len() {
                merged_columns.resize_with(value.columns.len(), || None);
                pending_operands.resize_with(value.columns.len(), Vec::new);
            }

            for (column_idx, newer) in value.columns.into_iter().enumerate() {
                let Some(newer) = newer else {
                    continue;
                };
                if newer.value_type.is_terminal() {
                    merged_columns[column_idx] = Some(newer);
                    pending_operands[column_idx].clear();
                    continue;
                }

                match merged_columns[column_idx].as_ref() {
                    None => merged_columns[column_idx] = Some(newer),
                    Some(existing) if existing.data().is_empty() => {
                        merged_columns[column_idx] = Some(existing.merge_empty_base(newer));
                        pending_operands[column_idx].clear();
                    }
                    Some(_) => pending_operands[column_idx].push(newer),
                }
            }
        }

        for column_idx in 0..merged_columns.len() {
            Self::flush_pending_merges(
                &mut merged_columns[column_idx],
                &mut pending_operands[column_idx],
                schema.operator_in_family(column_family_id, column_idx),
                time_provider,
            )?;
        }
        Ok(Value::new_with_expired_at(
            merged_columns,
            latest_expired_at,
        ))
    }

    fn flush_pending_merges(
        existing: &mut Option<Column>,
        operands: &mut Vec<Column>,
        merge_operator: &dyn MergeOperator,
        time_provider: Option<&dyn TimeProvider>,
    ) -> Result<()> {
        if operands.is_empty() {
            return Ok(());
        }
        let older = existing.take().expect("merge operands require a base");
        *existing =
            Some(older.merge_batch(std::mem::take(operands), merge_operator, time_provider)?);
        Ok(())
    }

    pub(crate) fn merge_with_callback<F>(
        self,
        newer: Value,
        schema: &Schema,
        column_family_id: u8,
        time_provider: Option<&dyn TimeProvider>,
        on_merge: &mut F,
    ) -> Result<Value>
    where
        F: FnMut(Option<&Column>, Option<&Column>) + ?Sized,
    {
        let max_cols = self.columns.len().max(newer.columns.len());
        let mut merged_columns = Vec::with_capacity(max_cols);

        let mut older_iter = self.columns.into_iter();
        let mut newer_iter = newer.columns.into_iter();

        for column_idx in 0..max_cols {
            let older_col = older_iter.next().flatten();
            let newer_col = newer_iter.next().flatten();

            let merged = match (older_col, newer_col) {
                (Some(old), Some(new)) => {
                    on_merge(Some(&old), Some(&new));
                    if old.data().is_empty() {
                        Some(old.merge_empty_base(new))
                    } else {
                        Some(old.merge(
                            new,
                            schema.operator_in_family(column_family_id, column_idx),
                            time_provider,
                        )?)
                    }
                }
                (Some(old), None) => {
                    on_merge(Some(&old), None);
                    Some(old)
                }
                (None, Some(new)) => {
                    on_merge(None, Some(&new));
                    Some(new)
                }
                (None, None) => None,
            };
            merged_columns.push(merged);
        }

        // Prefer expiration from the newer value
        let merged_expired_at = newer.expired_at;

        Ok(Value::new_with_expired_at(
            merged_columns,
            merged_expired_at,
        ))
    }
}

impl<'a> RefValue<'a> {
    pub(crate) fn new(columns: Vec<Option<RefColumn<'a>>>) -> Self {
        Self::new_with_expired_at(columns, None)
    }

    pub(crate) fn new_with_expired_at(
        columns: Vec<Option<RefColumn<'a>>>,
        expired_at: Option<u32>,
    ) -> Self {
        Self {
            columns,
            expired_at,
        }
    }

    pub(crate) fn columns(&self) -> &[Option<RefColumn<'a>>] {
        &self.columns
    }

    pub(crate) fn expired_at(&self) -> Option<u32> {
        self.expired_at
    }

    pub(crate) fn encoded_len(&self, num_columns: usize) -> usize {
        let bmp_size = if num_columns <= 1 {
            0
        } else {
            num_columns.div_ceil(8)
        };
        let present_count = self
            .columns
            .iter()
            .take(num_columns)
            .filter(|c| c.is_some())
            .count();
        let mut size = 4 + bmp_size;
        for col in self.columns.iter().take(num_columns).flatten() {
            size += 1 + 4 + col.data().len();
        }
        if present_count > 0 {
            size -= 4;
        }
        size
    }
}

#[cfg(test)]
#[path = "../tests/unit/type.rs"]
mod tests;
