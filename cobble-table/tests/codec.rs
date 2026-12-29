use bytes::Bytes;
use cobble_table::{
    BucketHash, DataField, ExtensionType, KeyCodec, LogicalType, TimestampKind, Value, ValueCodec,
};
use serde_json::Value as JsonValue;

#[test]
fn codec_contract_vectors_round_trip_and_reject_invalid_input() {
    let fixture: JsonValue = serde_json::from_str(include_str!(
        "../../spec/table/fixtures/cobble_table_v1_codec.json"
    ))
    .unwrap();
    let check_key = |types: &[LogicalType], values: &[Value], expected: &str| {
        let key = KeyCodec::encode_row(types, values).unwrap();
        assert_eq!(hex(&key), expected);
        assert_eq!(KeyCodec::decode_row(types, &key).unwrap(), values);
        assert!(KeyCodec::decode_row(types, &key[..key.len() - 1]).is_err());
        key
    };
    let key = check_key(
        &key_types(),
        &key_values(),
        fixture["key_hex"].as_str().unwrap(),
    );
    check_key(
        &[LogicalType::uint32(), LogicalType::uint64()],
        &[
            Value::UInt32(0x0123_4567),
            Value::UInt64(0x89ab_cdef_0123_4567),
        ],
        "0123456789abcdef01234567",
    );
    assert!(KeyCodec::encode_row(&[LogicalType::int32()], &[Value::Null]).is_err());
    assert!(
        KeyCodec::encode_row(&[LogicalType::int32()], &[Value::Int32(-1)]).unwrap()
            < KeyCodec::encode_row(&[LogicalType::int32()], &[Value::Int32(0)]).unwrap()
    );

    let value_type = value_type();
    let value = value();
    let encoded = ValueCodec::encode(&value_type, &value).unwrap();
    assert_eq!(hex(&encoded), fixture["value_hex"].as_str().unwrap());
    assert_eq!(
        ValueCodec::encoded_size(&value_type, &value).unwrap(),
        encoded.len()
    );
    assert_eq!(ValueCodec::decode(&value_type, &encoded).unwrap(), value);
    let ordered_values = vec![
        (LogicalType::int8(), Value::Int8(-1), Value::Int8(1)),
        (LogicalType::int16(), Value::Int16(-2), Value::Int16(2)),
        (LogicalType::int32(), Value::Int32(-3), Value::Int32(3)),
        (LogicalType::int64(), Value::Int64(-4), Value::Int64(4)),
        (
            LogicalType::uint32(),
            Value::UInt32(i32::MAX as u32),
            Value::UInt32(u32::MAX),
        ),
        (
            LogicalType::uint64(),
            Value::UInt64(i64::MAX as u64),
            Value::UInt64(u64::MAX),
        ),
        (
            LogicalType::decimal(20, 2),
            Value::Decimal {
                precision: 20,
                scale: 2,
                unscaled: -42,
            },
            Value::Decimal {
                precision: 20,
                scale: 2,
                unscaled: 42,
            },
        ),
        (LogicalType::date(), Value::Date(-1), Value::Date(1)),
        (
            LogicalType::time(6),
            Value::Time(123_000_000),
            Value::Time(124_000_000),
        ),
        (
            LogicalType::timestamp(3, TimestampKind::WithoutTimeZone),
            Value::Timestamp {
                precision: 3,
                timestamp_kind: TimestampKind::WithoutTimeZone,
                seconds: -3,
                nanos: 123_000_000,
            },
            Value::Timestamp {
                precision: 3,
                timestamp_kind: TimestampKind::WithoutTimeZone,
                seconds: -2,
                nanos: 123_000_000,
            },
        ),
    ];
    for (logical_type, lower, upper) in ordered_values {
        let [lower, upper] = [lower, upper].map(|value| {
            let bytes = ValueCodec::encode(&logical_type, &value).unwrap();
            assert_eq!(
                KeyCodec::encode_scalar(&logical_type, &value).unwrap(),
                bytes
            );
            assert_eq!(
                ValueCodec::encoded_size(&logical_type, &value).unwrap(),
                bytes.len()
            );
            assert_eq!(ValueCodec::decode(&logical_type, &bytes).unwrap(), value);
            bytes
        });
        assert!(lower < upper);
    }
    let owned = Bytes::from(encoded.clone());
    let decoded = ValueCodec::decode_bytes(&value_type, owned.clone()).unwrap();
    assert_eq!(decoded, value);
    let Value::Struct(fields) = decoded else {
        unreachable!()
    };
    let Value::Binary(binary) = &fields[12] else {
        unreachable!()
    };
    assert!(binary.as_ptr() >= owned.as_ptr() && binary.as_ptr() < owned.as_ptr_range().end);
    assert!(ValueCodec::decode(&LogicalType::boolean(), &[2]).is_err());
    assert!(
        ValueCodec::decode(
            &LogicalType::list(LogicalType::int32()),
            &[255, 255, 255, 255]
        )
        .is_err()
    );
    let mut output = vec![7];
    assert!(
        ValueCodec::encode_into(
            &LogicalType::int32(),
            &Value::String("bad".to_string()),
            &mut output
        )
        .is_err()
    );
    assert_eq!(output, vec![7]);
    assert!(
        KeyCodec::encode_row_into(&[LogicalType::int32()], &[Value::Null], &mut output).is_err()
    );
    assert_eq!(output, vec![7]);

    let bucket_hash = BucketHash::new(fixture["bucket_count"].as_u64().unwrap() as u32).unwrap();
    assert_eq!(
        bucket_hash.bucket(&key[..fixture["bucket_prefix_length"].as_u64().unwrap() as usize]),
        fixture["bucket"].as_u64().unwrap() as u16
    );
    assert!(BucketHash::new(0).is_err());
    assert!(BucketHash::new(65_537).is_err());
    assert_eq!(BucketHash::new(1).unwrap().bucket(&key), 0);
    assert_eq!(BucketHash::new(65_536).unwrap().bucket(&[0xc5]), 65_508);

    let all_bytes = (u8::MIN..=u8::MAX).collect::<Vec<_>>();
    for binary in [&[][..], &[0][..], &[0, 0x7f, 0x80, 0xff][..], &all_bytes] {
        let encoded = KeyCodec::encode_scalar(
            &LogicalType::binary(),
            &Value::Binary(Bytes::copy_from_slice(binary)),
        )
        .unwrap();
        for count in [1, 16, 17, 32_768, 65_536] {
            let bucket_hash = BucketHash::new(count).unwrap();
            assert_eq!(
                bucket_hash.binary_key_bucket(binary),
                bucket_hash.bucket(&encoded),
                "binary={binary:?}, bucket_count={count}"
            );
        }
    }
}

#[test]
fn value_serde_json_transport_contract() {
    let original = value();
    let encoded = serde_json::to_string(&original).unwrap();
    let decoded: Value = serde_json::from_str(&encoded).unwrap();
    assert_eq!(decoded, original);

    let json: JsonValue = serde_json::from_str(&encoded).unwrap();
    assert_eq!(json["Struct"][7]["Decimal"]["unscaled"], "-42");

    for bits in [0, 0x8000_0000, 0x7f80_0000, 0xff80_0000, 0x7fc0_1234] {
        let encoded = serde_json::to_string(&Value::Float32(f32::from_bits(bits))).unwrap();
        let decoded: Value = serde_json::from_str(&encoded).unwrap();
        let Value::Float32(value) = decoded else {
            panic!("expected float32");
        };
        assert_eq!(value.to_bits(), bits);
        assert_eq!(
            serde_json::from_str::<JsonValue>(&encoded).unwrap()["Float32"],
            bits
        );
    }

    for bits in [
        0,
        0x8000_0000_0000_0000,
        0x7ff0_0000_0000_0000,
        0xfff0_0000_0000_0000,
        0x7ff8_0000_0000_1234,
    ] {
        let encoded = serde_json::to_string(&Value::Float64(f64::from_bits(bits))).unwrap();
        let decoded: Value = serde_json::from_str(&encoded).unwrap();
        let Value::Float64(value) = decoded else {
            panic!("expected float64");
        };
        assert_eq!(value.to_bits(), bits);
        assert_eq!(
            serde_json::from_str::<JsonValue>(&encoded).unwrap()["Float64"],
            bits
        );
    }

    let decimal_cases = [
        i128::MIN,
        -9_007_199_254_740_993,
        9_007_199_254_740_993,
        i128::MAX,
    ]
    .into_iter()
    .map(|unscaled| {
        (
            Value::Decimal {
                precision: 38,
                scale: 0,
                unscaled,
            },
            serde_json::json!({"Decimal": {"precision": 38, "scale": 0, "unscaled": unscaled.to_string()}}),
        )
    });
    for (original, expected) in decimal_cases.chain([
        (
            Value::UInt32(u32::MAX),
            serde_json::json!({"UInt32": u32::MAX}),
        ),
        (
            Value::UInt64(u64::MAX),
            serde_json::json!({"UInt64": u64::MAX}),
        ),
    ]) {
        let encoded = serde_json::to_string(&original).unwrap();
        let decoded: Value = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, original);
        let json: JsonValue = serde_json::from_str(&encoded).unwrap();
        assert_eq!(json, expected);
    }
    for (ty, kind) in [
        (LogicalType::uint32(), "uint32"),
        (LogicalType::uint64(), "uint64"),
    ] {
        let json = serde_json::json!({"kind": kind, "nullable": false});
        assert_eq!(serde_json::to_value(&ty).unwrap(), json);
        assert_eq!(serde_json::from_value::<LogicalType>(json).unwrap(), ty);
    }
}

fn key_types() -> Vec<LogicalType> {
    vec![
        LogicalType::boolean(),
        LogicalType::int8(),
        LogicalType::int16(),
        LogicalType::int32(),
        LogicalType::int64(),
        LogicalType::decimal(20, 2),
        LogicalType::date(),
        LogicalType::time(6),
        LogicalType::timestamp(3, TimestampKind::WithoutTimeZone),
        LogicalType::string(),
        LogicalType::binary(),
    ]
}

fn key_values() -> Vec<Value> {
    vec![
        Value::Boolean(false),
        Value::Int8(-1),
        Value::Int16(0),
        Value::Int32(1),
        Value::Int64(-2),
        Value::Decimal {
            precision: 20,
            scale: 2,
            unscaled: -42,
        },
        Value::Date(-1),
        Value::Time(123_000_000),
        Value::Timestamp {
            precision: 3,
            timestamp_kind: TimestampKind::WithoutTimeZone,
            seconds: -3,
            nanos: 123_000_000,
        },
        Value::String("x\0é".to_string()),
        Value::Binary(Bytes::from_static(&[0, 0xff])),
    ]
}

fn value_type() -> LogicalType {
    LogicalType::struct_type(vec![
        DataField::new(1, "bool", LogicalType::boolean()).unwrap(),
        DataField::new(2, "i8", LogicalType::int8()).unwrap(),
        DataField::new(3, "i16", LogicalType::int16()).unwrap(),
        DataField::new(4, "i32", LogicalType::int32()).unwrap(),
        DataField::new(5, "i64", LogicalType::int64()).unwrap(),
        DataField::new(6, "f32", LogicalType::float32()).unwrap(),
        DataField::new(7, "f64", LogicalType::float64()).unwrap(),
        DataField::new(8, "decimal", LogicalType::decimal(20, 2)).unwrap(),
        DataField::new(9, "date", LogicalType::date()).unwrap(),
        DataField::new(10, "time", LogicalType::time(6)).unwrap(),
        DataField::new(
            11,
            "timestamp",
            LogicalType::timestamp(3, TimestampKind::WithLocalTimeZone),
        )
        .unwrap(),
        DataField::new(12, "string", LogicalType::string()).unwrap(),
        DataField::new(13, "binary", LogicalType::binary()).unwrap(),
        DataField::new(
            14,
            "list",
            LogicalType::list(LogicalType::binary().nullable()),
        )
        .unwrap(),
        DataField::new(
            15,
            "map",
            LogicalType::map(LogicalType::string(), LogicalType::int32().nullable()),
        )
        .unwrap(),
        DataField::new(
            16,
            "nested",
            LogicalType::struct_type(vec![
                DataField::new(17, "n", LogicalType::string().nullable()).unwrap(),
            ]),
        )
        .unwrap(),
        DataField::new(
            18,
            "extension",
            LogicalType::extension(
                ExtensionType::new("test.extension", JsonValue::Null, LogicalType::int16())
                    .unwrap(),
            ),
        )
        .unwrap(),
    ])
}

fn value() -> Value {
    Value::Struct(vec![
        Value::Boolean(true),
        Value::Int8(-1),
        Value::Int16(-2),
        Value::Int32(-3),
        Value::Int64(-4),
        Value::Float32(1.5),
        Value::Float64(-2.5),
        Value::Decimal {
            precision: 20,
            scale: 2,
            unscaled: -42,
        },
        Value::Date(-1),
        Value::Time(123_000_000),
        Value::Timestamp {
            precision: 3,
            timestamp_kind: TimestampKind::WithLocalTimeZone,
            seconds: -3,
            nanos: 123_000_000,
        },
        Value::String("hi é".to_string()),
        Value::Binary(Bytes::from_static(&[0, 0xff])),
        Value::List(vec![Value::Binary(Bytes::from_static(b"a")), Value::Null]),
        Value::Map(vec![(Value::String("k".to_string()), Value::Null)]),
        Value::Struct(vec![Value::String("nested".to_string())]),
        Value::Extension {
            type_id: "test.extension".to_string(),
            value: Box::new(Value::Int16(7)),
        },
    ])
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
