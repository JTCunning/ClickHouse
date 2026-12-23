use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, DictionaryArray, Float64Array, Int64Array,
    LargeBinaryArray, LargeStringArray, StringArray, StructArray, UInt16Array, UInt32Array,
    UInt8Array,
};
use arrow_array::ffi::{to_ffi, FFI_ArrowArray, FFI_ArrowSchema};
use arrow_array::types::{Int16Type, Int32Type, Int8Type, UInt16Type, UInt32Type, UInt8Type};
use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamDecoder;
use arrow_ipc::MessageHeader;
use arrow_schema::{DataType, Field, Fields, Schema};
use base64::Engine as _;

pub const PAYLOAD_RESOURCE_ATTRS: i32 = 1;
pub const PAYLOAD_SCOPE_ATTRS: i32 = 2;
pub const PAYLOAD_UNIVARIATE_METRICS: i32 = 10;
pub const PAYLOAD_NUMBER_DATA_POINTS: i32 = 11;
pub const PAYLOAD_SUMMARY_DATA_POINTS: i32 = 12;
pub const PAYLOAD_HISTOGRAM_DATA_POINTS: i32 = 13;
pub const PAYLOAD_EXP_HISTOGRAM_DATA_POINTS: i32 = 14;
pub const PAYLOAD_NUMBER_DP_ATTRS: i32 = 15;
pub const PAYLOAD_SUMMARY_DP_ATTRS: i32 = 16;
pub const PAYLOAD_HISTOGRAM_DP_ATTRS: i32 = 17;
pub const PAYLOAD_EXP_HISTOGRAM_DP_ATTRS: i32 = 18;
pub const PAYLOAD_NUMBER_DP_EXEMPLARS: i32 = 19;
pub const PAYLOAD_HISTOGRAM_DP_EXEMPLARS: i32 = 20;
pub const PAYLOAD_EXP_HISTOGRAM_DP_EXEMPLARS: i32 = 21;
pub const PAYLOAD_NUMBER_DP_EXEMPLAR_ATTRS: i32 = 22;
pub const PAYLOAD_HISTOGRAM_DP_EXEMPLAR_ATTRS: i32 = 23;
pub const PAYLOAD_EXP_HISTOGRAM_DP_EXEMPLAR_ATTRS: i32 = 24;
pub const PAYLOAD_METRIC_ATTRS: i32 = 26;

const MAX_CBOR_DEPTH: usize = 32;

#[derive(Clone, PartialEq, prost::Message)]
pub struct BatchArrowRecords {
    #[prost(int64, tag = "1")]
    pub batch_id: i64,
    #[prost(message, repeated, tag = "2")]
    pub arrow_payloads: Vec<ArrowPayload>,
    #[prost(bytes = "vec", tag = "3")]
    pub headers: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ArrowPayload {
    #[prost(string, tag = "1")]
    pub schema_id: String,
    #[prost(int32, tag = "2")]
    pub r#type: i32,
    #[prost(bytes = "vec", tag = "3")]
    pub record: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct BatchStatus {
    #[prost(int64, tag = "1")]
    pub batch_id: i64,
    #[prost(int32, tag = "2")]
    pub status_code: i32,
    #[prost(string, tag = "3")]
    pub status_message: String,
}

pub struct ExportedPayload {
    pub payload_type: i32,
    pub array: FFI_ArrowArray,
    pub schema: FFI_ArrowSchema,
    pub dict_generations: Vec<u64>,
}

pub struct DecodedBatch {
    pub payloads: Vec<ExportedPayload>,
    pub dropped_exemplars: u64,
}

fn is_exemplar_data(ptype: i32) -> bool {
    matches!(
        ptype,
        PAYLOAD_NUMBER_DP_EXEMPLARS
            | PAYLOAD_HISTOGRAM_DP_EXEMPLARS
            | PAYLOAD_EXP_HISTOGRAM_DP_EXEMPLARS
    )
}

fn is_exemplar_attrs(ptype: i32) -> bool {
    matches!(
        ptype,
        PAYLOAD_NUMBER_DP_EXEMPLAR_ATTRS
            | PAYLOAD_HISTOGRAM_DP_EXEMPLAR_ATTRS
            | PAYLOAD_EXP_HISTOGRAM_DP_EXEMPLAR_ATTRS
    )
}

fn is_attrs_payload(ptype: i32) -> bool {
    matches!(
        ptype,
        PAYLOAD_RESOURCE_ATTRS
            | PAYLOAD_SCOPE_ATTRS
            | PAYLOAD_METRIC_ATTRS
            | PAYLOAD_NUMBER_DP_ATTRS
            | PAYLOAD_SUMMARY_DP_ATTRS
            | PAYLOAD_HISTOGRAM_DP_ATTRS
            | PAYLOAD_EXP_HISTOGRAM_DP_ATTRS
    )
}

fn walk_ipc_messages<F>(record: &[u8], mut visitor: F) -> Result<(), String>
where
    F: FnMut(arrow_ipc::Message<'_>) -> Result<(), String>,
{
    let mut pos = 0usize;
    while pos + 4 <= record.len() {
        let mut len_word = u32::from_le_bytes(record[pos..pos + 4].try_into().unwrap());
        pos += 4;
        if len_word == 0xFFFF_FFFF {
            if pos + 4 > record.len() {
                return Err("Truncated Arrow IPC continuation length".to_string());
            }
            len_word = u32::from_le_bytes(record[pos..pos + 4].try_into().unwrap());
            pos += 4;
        }
        if len_word == 0 {
            break;
        }
        let meta_len = len_word as usize;
        if pos + meta_len > record.len() {
            return Err("Truncated Arrow IPC metadata".to_string());
        }
        let msg = arrow_ipc::root_as_message(&record[pos..pos + meta_len])
            .map_err(|e| format!("Corrupted Arrow IPC message metadata: {e}"))?;
        pos += meta_len;
        let body_len = msg.bodyLength();
        if body_len < 0 || pos + (body_len as usize) > record.len() {
            return Err("Arrow IPC body length exceeds payload".to_string());
        }
        visitor(msg)?;
        pos += body_len as usize;
    }
    Ok(())
}

fn count_exemplar_rows(record: &[u8]) -> Result<u64, String> {
    let mut total = 0u64;
    walk_ipc_messages(record, |msg| {
        if msg.header_type() == MessageHeader::RecordBatch {
            if let Some(rb) = msg.header_as_record_batch() {
                if rb.length() > 0 {
                    total = total.saturating_add(rb.length() as u64);
                }
            }
        }
        Ok(())
    })?;
    Ok(total)
}

fn is_plain_field(field: &Field) -> bool {
    field
        .metadata()
        .get("encoding")
        .map(|v| v == "plain")
        .unwrap_or(false)
}

fn extract_u16_value(arr: &dyn Array, row: usize) -> Result<Option<u16>, String> {
    if arr.is_null(row) {
        return Ok(None);
    }
    if let Some(a) = arr.as_any().downcast_ref::<UInt16Array>() {
        return Ok(Some(a.value(row)));
    }
    if let Some(a) = arr.as_any().downcast_ref::<DictionaryArray<UInt8Type>>() {
        let vals = a
            .values()
            .as_any()
            .downcast_ref::<UInt16Array>()
            .ok_or("Expected UInt16 dictionary values")?;
        let idx = a.keys().value(row) as usize;
        return Ok(if vals.is_null(idx) { None } else { Some(vals.value(idx)) });
    }
    if let Some(a) = arr.as_any().downcast_ref::<DictionaryArray<UInt16Type>>() {
        let vals = a
            .values()
            .as_any()
            .downcast_ref::<UInt16Array>()
            .ok_or("Expected UInt16 dictionary values")?;
        let idx = a.keys().value(row) as usize;
        return Ok(if vals.is_null(idx) { None } else { Some(vals.value(idx)) });
    }
    if let Some(a) = arr.as_any().downcast_ref::<DictionaryArray<Int32Type>>() {
        let vals = a
            .values()
            .as_any()
            .downcast_ref::<UInt16Array>()
            .ok_or("Expected UInt16 dictionary values")?;
        let idx = a.keys().value(row) as usize;
        return Ok(if vals.is_null(idx) { None } else { Some(vals.value(idx)) });
    }
    Err(format!("Unsupported UInt16 ID array type {:?}", arr.data_type()))
}

fn extract_u32_value(arr: &dyn Array, row: usize) -> Result<Option<u32>, String> {
    if arr.is_null(row) {
        return Ok(None);
    }
    if let Some(a) = arr.as_any().downcast_ref::<UInt32Array>() {
        return Ok(Some(a.value(row)));
    }
    if let Some(a) = arr.as_any().downcast_ref::<UInt16Array>() {
        return Ok(Some(u32::from(a.value(row))));
    }
    if let Some(a) = arr.as_any().downcast_ref::<DictionaryArray<UInt8Type>>() {
        let idx = a.keys().value(row) as usize;
        return extract_u32_value(a.values().as_ref(), idx);
    }
    if let Some(a) = arr.as_any().downcast_ref::<DictionaryArray<UInt16Type>>() {
        let idx = a.keys().value(row) as usize;
        return extract_u32_value(a.values().as_ref(), idx);
    }
    if let Some(a) = arr.as_any().downcast_ref::<DictionaryArray<Int32Type>>() {
        let idx = a.keys().value(row) as usize;
        return extract_u32_value(a.values().as_ref(), idx);
    }
    Err(format!("Unsupported UInt32 ID array type {:?}", arr.data_type()))
}

fn extract_u8_value(arr: &dyn Array, row: usize) -> Result<u8, String> {
    if arr.is_null(row) {
        return Ok(0);
    }
    if let Some(a) = arr.as_any().downcast_ref::<UInt8Array>() {
        return Ok(a.value(row));
    }
    if let Some(a) = arr.as_any().downcast_ref::<DictionaryArray<UInt8Type>>() {
        let idx = a.keys().value(row) as usize;
        return extract_u8_value(a.values().as_ref(), idx);
    }
    Err(format!("Unsupported UInt8 array type {:?}", arr.data_type()))
}

fn extract_str_value<'a>(arr: &'a dyn Array, row: usize) -> Option<&'a str> {
    if arr.is_null(row) {
        return None;
    }
    if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
        return Some(a.value(row));
    }
    if let Some(a) = arr.as_any().downcast_ref::<LargeStringArray>() {
        return Some(a.value(row));
    }
    if let Some(a) = arr.as_any().downcast_ref::<BinaryArray>() {
        return std::str::from_utf8(a.value(row)).ok();
    }
    if let Some(a) = arr.as_any().downcast_ref::<DictionaryArray<UInt8Type>>() {
        return extract_str_value(a.values().as_ref(), a.keys().value(row) as usize);
    }
    if let Some(a) = arr.as_any().downcast_ref::<DictionaryArray<UInt16Type>>() {
        return extract_str_value(a.values().as_ref(), a.keys().value(row) as usize);
    }
    if let Some(a) = arr.as_any().downcast_ref::<DictionaryArray<UInt32Type>>() {
        return extract_str_value(a.values().as_ref(), a.keys().value(row) as usize);
    }
    if let Some(a) = arr.as_any().downcast_ref::<DictionaryArray<Int8Type>>() {
        let k = a.keys().value(row);
        return if k >= 0 { extract_str_value(a.values().as_ref(), k as usize) } else { None };
    }
    if let Some(a) = arr.as_any().downcast_ref::<DictionaryArray<Int16Type>>() {
        let k = a.keys().value(row);
        return if k >= 0 { extract_str_value(a.values().as_ref(), k as usize) } else { None };
    }
    if let Some(a) = arr.as_any().downcast_ref::<DictionaryArray<Int32Type>>() {
        let k = a.keys().value(row);
        return if k >= 0 { extract_str_value(a.values().as_ref(), k as usize) } else { None };
    }
    None
}

fn extract_bytes_value<'a>(arr: &'a dyn Array, row: usize) -> Option<&'a [u8]> {
    if arr.is_null(row) {
        return None;
    }
    if let Some(a) = arr.as_any().downcast_ref::<BinaryArray>() {
        return Some(a.value(row));
    }
    if let Some(a) = arr.as_any().downcast_ref::<LargeBinaryArray>() {
        return Some(a.value(row));
    }
    if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
        return Some(a.value(row).as_bytes());
    }
    if let Some(a) = arr.as_any().downcast_ref::<LargeStringArray>() {
        return Some(a.value(row).as_bytes());
    }
    if let Some(a) = arr.as_any().downcast_ref::<DictionaryArray<UInt8Type>>() {
        return extract_bytes_value(a.values().as_ref(), a.keys().value(row) as usize);
    }
    if let Some(a) = arr.as_any().downcast_ref::<DictionaryArray<UInt16Type>>() {
        return extract_bytes_value(a.values().as_ref(), a.keys().value(row) as usize);
    }
    if let Some(a) = arr.as_any().downcast_ref::<DictionaryArray<Int32Type>>() {
        let k = a.keys().value(row);
        return if k >= 0 { extract_bytes_value(a.values().as_ref(), k as usize) } else { None };
    }
    None
}

fn extract_i64_value(arr: &dyn Array, row: usize) -> Option<i64> {
    if arr.is_null(row) {
        return None;
    }
    if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
        return Some(a.value(row));
    }
    if let Some(a) = arr.as_any().downcast_ref::<DictionaryArray<UInt8Type>>() {
        return extract_i64_value(a.values().as_ref(), a.keys().value(row) as usize);
    }
    if let Some(a) = arr.as_any().downcast_ref::<DictionaryArray<UInt16Type>>() {
        return extract_i64_value(a.values().as_ref(), a.keys().value(row) as usize);
    }
    if let Some(a) = arr.as_any().downcast_ref::<DictionaryArray<Int32Type>>() {
        let k = a.keys().value(row);
        return if k >= 0 { extract_i64_value(a.values().as_ref(), k as usize) } else { None };
    }
    None
}

fn extract_f64_value(arr: &dyn Array, row: usize) -> Option<f64> {
    if arr.is_null(row) {
        return None;
    }
    if let Some(a) = arr.as_any().downcast_ref::<Float64Array>() {
        return Some(a.value(row));
    }
    None
}

fn extract_bool_value(arr: &dyn Array, row: usize) -> Option<bool> {
    if arr.is_null(row) {
        return None;
    }
    arr.as_any().downcast_ref::<BooleanArray>().map(|a| a.value(row))
}

fn decode_delta_u16(arr: &dyn Array, is_plain: bool) -> Result<ArrayRef, String> {
    let n = arr.len();
    let mut out: Vec<Option<u16>> = Vec::with_capacity(n);
    let mut acc = 0u16;
    for r in 0..n {
        match extract_u16_value(arr, r)? {
            None => out.push(None),
            Some(v) => {
                if is_plain {
                    out.push(Some(v));
                } else {
                    acc = acc.wrapping_add(v);
                    out.push(Some(acc));
                }
            }
        }
    }
    Ok(Arc::new(UInt16Array::from(out)))
}

fn decode_delta_u32(arr: &dyn Array, is_plain: bool) -> Result<ArrayRef, String> {
    let n = arr.len();
    let mut out: Vec<Option<u32>> = Vec::with_capacity(n);
    let mut acc = 0u32;
    for r in 0..n {
        match extract_u32_value(arr, r)? {
            None => out.push(None),
            Some(v) => {
                if is_plain {
                    out.push(Some(v));
                } else {
                    acc = acc.wrapping_add(v);
                    out.push(Some(acc));
                }
            }
        }
    }
    Ok(Arc::new(UInt32Array::from(out)))
}

fn cbor_value_to_json(val: &ciborium::Value, depth: usize) -> Result<serde_json::Value, String> {
    if depth > MAX_CBOR_DEPTH {
        return Err(format!("CBOR nesting depth exceeds {MAX_CBOR_DEPTH}"));
    }
    Ok(match val {
        ciborium::Value::Null => serde_json::Value::Null,
        ciborium::Value::Bool(b) => serde_json::Value::Bool(*b),
        ciborium::Value::Integer(i) => {
            let n: i128 = (*i).into();
            if let Ok(v) = i64::try_from(n) {
                serde_json::Value::Number(v.into())
            } else if let Ok(v) = u64::try_from(n) {
                serde_json::Value::Number(v.into())
            } else {
                serde_json::Value::String(n.to_string())
            }
        }
        ciborium::Value::Float(f) => serde_json::Number::from_f64(*f)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        ciborium::Value::Text(s) => serde_json::Value::String(s.clone()),
        ciborium::Value::Bytes(b) => {
            serde_json::Value::String(base64::engine::general_purpose::STANDARD.encode(b))
        }
        ciborium::Value::Array(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                out.push(cbor_value_to_json(item, depth + 1)?);
            }
            serde_json::Value::Array(out)
        }
        ciborium::Value::Map(entries) => {
            let mut map = serde_json::Map::with_capacity(entries.len());
            for (k, v) in entries {
                let key = match k {
                    ciborium::Value::Text(s) => s.clone(),
                    other => {
                        let kj = cbor_value_to_json(other, depth + 1)?;
                        serde_json::to_string(&kj).map_err(|e| e.to_string())?
                    }
                };
                map.insert(key, cbor_value_to_json(v, depth + 1)?);
            }
            serde_json::Value::Object(map)
        }
        ciborium::Value::Tag(_, inner) => cbor_value_to_json(inner, depth + 1)?,
        _ => serde_json::Value::Null,
    })
}

fn decode_cbor_to_json(bytes: &[u8]) -> Result<String, String> {
    if bytes.is_empty() {
        return Ok(String::new());
    }
    let val: ciborium::Value =
        ciborium::from_reader(bytes).map_err(|e| format!("Invalid CBOR attribute payload: {e}"))?;
    let json = cbor_value_to_json(&val, 0)?;
    serde_json::to_string(&json).map_err(|e| e.to_string())
}

fn normalize_metrics_batch(rb: RecordBatch) -> Result<RecordBatch, String> {
    let schema = rb.schema();
    let mut new_fields: Vec<Arc<Field>> = Vec::with_capacity(schema.fields().len());
    let mut new_cols: Vec<ArrayRef> = Vec::with_capacity(rb.num_columns());

    for (idx, field) in schema.fields().iter().enumerate() {
        let col = rb.column(idx);
        if field.name() == "id" {
            let decoded = decode_delta_u16(col.as_ref(), is_plain_field(field))?;
            new_fields.push(Arc::new(Field::new("id", DataType::UInt16, field.is_nullable())));
            new_cols.push(decoded);
        } else if field.name() == "resource" || field.name() == "scope" {
            if let Some(st) = col.as_any().downcast_ref::<StructArray>() {
                let mut child_fields: Vec<Arc<Field>> = Vec::with_capacity(st.num_columns());
                let mut child_cols: Vec<ArrayRef> = Vec::with_capacity(st.num_columns());
                if let DataType::Struct(sfields) = field.data_type() {
                    for (ci, cf) in sfields.iter().enumerate() {
                        if cf.name() == "id" {
                            let decoded = decode_delta_u16(st.column(ci).as_ref(), is_plain_field(cf))?;
                            child_fields.push(Arc::new(Field::new("id", DataType::UInt16, cf.is_nullable())));
                            child_cols.push(decoded);
                        } else {
                            child_fields.push(cf.clone());
                            child_cols.push(st.column(ci).clone());
                        }
                    }
                }
                let new_st = StructArray::try_new(Fields::from(child_fields.clone()), child_cols, st.nulls().cloned())
                    .map_err(|e| format!("Failed rebuilding {} struct: {e}", field.name()))?;
                new_fields.push(Arc::new(Field::new(
                    field.name(),
                    DataType::Struct(Fields::from(child_fields)),
                    field.is_nullable(),
                )));
                new_cols.push(Arc::new(new_st));
            } else {
                new_fields.push(field.clone());
                new_cols.push(col.clone());
            }
        } else {
            new_fields.push(field.clone());
            new_cols.push(col.clone());
        }
    }

    RecordBatch::try_new(Arc::new(Schema::new(new_fields)), new_cols)
        .map_err(|e| format!("Failed rebuilding metrics RecordBatch: {e}"))
}

fn normalize_datapoints_batch(rb: RecordBatch) -> Result<RecordBatch, String> {
    let schema = rb.schema();
    let mut new_fields: Vec<Arc<Field>> = Vec::with_capacity(schema.fields().len());
    let mut new_cols: Vec<ArrayRef> = Vec::with_capacity(rb.num_columns());

    for (idx, field) in schema.fields().iter().enumerate() {
        let col = rb.column(idx);
        if field.name() == "id" {
            let decoded = decode_delta_u32(col.as_ref(), is_plain_field(field))?;
            new_fields.push(Arc::new(Field::new("id", DataType::UInt32, field.is_nullable())));
            new_cols.push(decoded);
        } else if field.name() == "parent_id" {
            let decoded = decode_delta_u16(col.as_ref(), is_plain_field(field))?;
            new_fields.push(Arc::new(Field::new("parent_id", DataType::UInt16, field.is_nullable())));
            new_cols.push(decoded);
        } else {
            new_fields.push(field.clone());
            new_cols.push(col.clone());
        }
    }

    RecordBatch::try_new(Arc::new(Schema::new(new_fields)), new_cols)
        .map_err(|e| format!("Failed rebuilding datapoints RecordBatch: {e}"))
}

fn normalize_attrs_batch(rb: RecordBatch) -> Result<RecordBatch, String> {
    let schema = rb.schema();
    let n = rb.num_rows();
    let parent_idx = schema.index_of("parent_id").ok();
    let key_col = schema.index_of("key").ok().map(|i| rb.column(i).as_ref());
    let type_col = schema.index_of("type").ok().map(|i| rb.column(i).as_ref());
    let str_col = schema.index_of("str").ok().map(|i| rb.column(i).as_ref());
    let int_col = schema.index_of("int").ok().map(|i| rb.column(i).as_ref());
    let dbl_col = schema.index_of("double").ok().map(|i| rb.column(i).as_ref());
    let bool_col = schema.index_of("bool").ok().map(|i| rb.column(i).as_ref());
    let bytes_col = schema.index_of("bytes").ok().map(|i| rb.column(i).as_ref());
    let ser_col = schema.index_of("ser").ok().map(|i| rb.column(i).as_ref());

    let decoded_parents: Option<ArrayRef> = if let Some(pidx) = parent_idx {
        let pfield = schema.field(pidx);
        let pcol = rb.column(pidx).as_ref();
        let is_plain = is_plain_field(pfield);
        let is_u16 = matches!(pfield.data_type(), DataType::UInt16)
            || matches!(pfield.data_type(), DataType::Dictionary(_, v) if matches!(v.as_ref(), DataType::UInt16));

        let mut out: Vec<u32> = Vec::with_capacity(n);
        let mut prev = 0u32;
        for r in 0..n {
            let raw = extract_u32_value(pcol, r)?.unwrap_or(0);
            let same_as_prev = if is_plain || r == 0 {
                false
            } else {
                let t_cur = type_col.map(|c| extract_u8_value(c, r).unwrap_or(0)).unwrap_or(0);
                let t_prev = type_col.map(|c| extract_u8_value(c, r - 1).unwrap_or(0)).unwrap_or(0);
                if t_cur != t_prev || t_cur == 0 || t_cur == 5 || t_cur == 6 {
                    false
                } else {
                    let k_same = key_col
                        .map(|c| extract_str_value(c, r) == extract_str_value(c, r - 1))
                        .unwrap_or(false);
                    if !k_same {
                        false
                    } else {
                        match t_cur {
                            1 => str_col
                                .map(|c| {
                                    let a = extract_str_value(c, r);
                                    let b = extract_str_value(c, r - 1);
                                    a.is_some() && a == b
                                })
                                .unwrap_or(false),
                            2 => int_col
                                .map(|c| {
                                    let a = extract_i64_value(c, r);
                                    let b = extract_i64_value(c, r - 1);
                                    a.is_some() && a == b
                                })
                                .unwrap_or(false),
                            3 => dbl_col
                                .map(|c| {
                                    match (extract_f64_value(c, r), extract_f64_value(c, r - 1)) {
                                        (Some(a), Some(b)) => a.to_bits() == b.to_bits(),
                                        _ => false,
                                    }
                                })
                                .unwrap_or(false),
                            4 => bool_col
                                .map(|c| {
                                    let a = extract_bool_value(c, r);
                                    let b = extract_bool_value(c, r - 1);
                                    a.is_some() && a == b
                                })
                                .unwrap_or(false),
                            7 => bytes_col
                                .map(|c| {
                                    let a = extract_bytes_value(c, r);
                                    let b = extract_bytes_value(c, r - 1);
                                    a.is_some() && a == b
                                })
                                .unwrap_or(false),
                            _ => false,
                        }
                    }
                }
            };
            if same_as_prev {
                prev = if is_u16 {
                    u32::from((prev as u16).wrapping_add(raw as u16))
                } else {
                    prev.wrapping_add(raw)
                };
            } else {
                prev = raw;
            }
            out.push(prev);
        }
        Some(Arc::new(UInt32Array::from(out)))
    } else {
        None
    };

    let cbor_json_col: Option<ArrayRef> = if let Some(scol) = ser_col {
        let mut jsons: Vec<Option<String>> = Vec::with_capacity(n);
        for r in 0..n {
            let t = type_col.map(|c| extract_u8_value(c, r).unwrap_or(0)).unwrap_or(0);
            if t == 5 || t == 6 {
                if let Some(raw) = extract_bytes_value(scol, r) {
                    jsons.push(Some(decode_cbor_to_json(raw)?));
                } else {
                    jsons.push(None);
                }
            } else {
                jsons.push(None);
            }
        }
        Some(Arc::new(StringArray::from(jsons)))
    } else {
        None
    };

    let mut new_fields: Vec<Arc<Field>> = Vec::with_capacity(schema.fields().len() + 1);
    let mut new_cols: Vec<ArrayRef> = Vec::with_capacity(rb.num_columns() + 1);
    for (idx, field) in schema.fields().iter().enumerate() {
        if Some(idx) == parent_idx {
            if let Some(ref dp) = decoded_parents {
                new_fields.push(Arc::new(Field::new("parent_id", DataType::UInt32, false)));
                new_cols.push(dp.clone());
                continue;
            }
        }
        new_fields.push(field.clone());
        new_cols.push(rb.column(idx).clone());
    }
    if let Some(cj) = cbor_json_col {
        new_fields.push(Arc::new(Field::new("cbor_json", DataType::Utf8, true)));
        new_cols.push(cj);
    }

    RecordBatch::try_new(Arc::new(Schema::new(new_fields)), new_cols)
        .map_err(|e| format!("Failed rebuilding attrs RecordBatch: {e}"))
}

struct PayloadState {
    schema_id: String,
    decoder: StreamDecoder,
    field_dict_ids: HashMap<String, i64>,
    dict_generations: HashMap<i64, u64>,
}

impl PayloadState {
    fn new(schema_id: String) -> Self {
        Self {
            schema_id,
            decoder: StreamDecoder::new().with_require_alignment(false),
            field_dict_ids: HashMap::new(),
            dict_generations: HashMap::new(),
        }
    }
}

pub struct OtapStreamDecoder {
    states: HashMap<i32, PayloadState>,
    max_stream_memory_bytes: usize,
    next_dict_gen: u64,
}

impl OtapStreamDecoder {
    pub fn new(max_stream_memory_bytes: usize) -> Self {
        Self {
            states: HashMap::new(),
            max_stream_memory_bytes,
            next_dict_gen: 1,
        }
    }

    fn scan_schema_and_dict_generations(
        state: &mut PayloadState,
        next_dict_gen: &mut u64,
        record: &[u8],
    ) -> Result<(), String> {
        walk_ipc_messages(record, |msg| {
            match msg.header_type() {
                MessageHeader::Schema => {
                    state.field_dict_ids.clear();
                    state.dict_generations.clear();
                    if let Some(schema) = msg.header_as_schema() {
                        if let Some(fields) = schema.fields() {
                            for f in fields.iter() {
                                if let (Some(name), Some(dict)) = (f.name(), f.dictionary()) {
                                    state.field_dict_ids.insert(name.to_string(), dict.id());
                                }
                            }
                        }
                    }
                }
                MessageHeader::DictionaryBatch => {
                    if let Some(db) = msg.header_as_dictionary_batch() {
                        if !db.isDelta() {
                            *next_dict_gen += 1;
                            state.dict_generations.insert(db.id(), *next_dict_gen);
                        } else {
                            state.dict_generations.entry(db.id()).or_insert_with(|| {
                                *next_dict_gen += 1;
                                *next_dict_gen
                            });
                        }
                    }
                }
                _ => {}
            }
            Ok(())
        })
    }

    pub fn decode_batch(&mut self, batch: BatchArrowRecords) -> Result<DecodedBatch, String> {
        let mut exported = Vec::with_capacity(batch.arrow_payloads.len());
        let mut dropped_exemplars = 0u64;
        let mut batch_mem = 0usize;

        for payload in batch.arrow_payloads {
            let ptype = payload.r#type;
            if is_exemplar_attrs(ptype) {
                continue;
            }
            if is_exemplar_data(ptype) {
                dropped_exemplars = dropped_exemplars.saturating_add(count_exemplar_rows(&payload.record)?);
                continue;
            }

            let supported = ptype == PAYLOAD_UNIVARIATE_METRICS
                || ptype == PAYLOAD_NUMBER_DATA_POINTS
                || ptype == PAYLOAD_SUMMARY_DATA_POINTS
                || ptype == PAYLOAD_HISTOGRAM_DATA_POINTS
                || ptype == PAYLOAD_EXP_HISTOGRAM_DATA_POINTS
                || is_attrs_payload(ptype);
            if !supported {
                return Err(format!("Unsupported OTAP metrics payload type {ptype}"));
            }

            let state = self
                .states
                .entry(ptype)
                .or_insert_with(|| PayloadState::new(payload.schema_id.clone()));
            if state.schema_id != payload.schema_id {
                *state = PayloadState::new(payload.schema_id.clone());
            }

            Self::scan_schema_and_dict_generations(state, &mut self.next_dict_gen, &payload.record)?;

            let mut buf = Buffer::from_vec(payload.record);
            while let Some(rb) = state
                .decoder
                .decode(&mut buf)
                .map_err(|e| format!("Arrow IPC decode failed for payload {ptype}: {e}"))?
            {
                let rb = if ptype == PAYLOAD_UNIVARIATE_METRICS {
                    normalize_metrics_batch(rb)?
                } else if is_attrs_payload(ptype) {
                    normalize_attrs_batch(rb)?
                } else {
                    normalize_datapoints_batch(rb)?
                };

                batch_mem = batch_mem.saturating_add(rb.get_array_memory_size());
                if batch_mem > self.max_stream_memory_bytes {
                    return Err(format!(
                        "OTAP decoded batch memory {} exceeds stream limit {}",
                        batch_mem, self.max_stream_memory_bytes
                    ));
                }

                let dict_generations: Vec<u64> = rb
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| {
                        state
                            .field_dict_ids
                            .get(f.name())
                            .and_then(|id| state.dict_generations.get(id).copied())
                            .unwrap_or(0)
                    })
                    .collect();

                let struct_array = StructArray::from(rb);
                let (array, schema) = to_ffi(&struct_array.into_data())
                    .map_err(|e| format!("Arrow C Data FFI export failed: {e}"))?;

                exported.push(ExportedPayload {
                    payload_type: ptype,
                    array,
                    schema,
                    dict_generations,
                });
            }
        }

        Ok(DecodedBatch {
            payloads: exported,
            dropped_exemplars,
        })
    }
}
