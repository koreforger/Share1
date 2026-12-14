use super::*;
use sha2::{Digest, Sha256};
pub(super) fn versions(d: &Dataset) -> Vec<u32> {
    let mut versions = d
        .compatible_schemas
        .iter()
        .map(|s| s.schema_version)
        .collect::<Vec<_>>();
    versions.push(d.schema_version);
    versions.sort_unstable();
    versions
}
pub(super) fn for_version(c: &Contract, d: &Dataset, version: u32) -> serde_json::Value {
    let mut old = d.clone();
    old.schema_version = version;
    old.compatible_schemas.clear();
    dataset(c, &old)
}
pub(super) fn decoders(c: &Contract, d: &Dataset) -> Vec<(u32, String, bool)> {
    versions(d)
        .into_iter()
        .map(|version| {
            let mut old = d.clone();
            old.schema_version = version;
            old.compatible_schemas.clear();
            (
                version,
                dataset(c, &old)["layout_fingerprint"]
                    .as_str()
                    .unwrap()
                    .into(),
                legacy_without_fingerprint(c, &old),
            )
        })
        .collect()
}

fn record(c: &Contract, name: &str) -> serde_json::Value {
    let record = c.records.iter().find(|r| r.name == name).unwrap();
    let mut offset = 0;
    let fields=record.fields.iter().map(|field|{
        let width=field_type(&field.ty).unwrap().1;
        let result=serde_json::json!({"name":field.name,"type":field.ty,"encoding":field_encoding(&field.ty),"nullable":field.nullable,"offset":offset,"payload_offset":offset+usize::from(field.nullable),"payload_bytes":width,"encoded_bytes":field_size(field),"null_marker":if field.nullable {serde_json::json!({"encoding":"tag_u8_zero_payload_v1","null":0,"present":1,"null_payload":"all_zero"})}else{serde_json::Value::Null}});
        offset+=field_size(field);result
    }).collect::<Vec<_>>();
    serde_json::json!({"name":name,"encoded_bytes":offset,"fields":fields})
}
pub(super) fn dataset(c: &Contract, d: &Dataset) -> serde_json::Value {
    let (kind, key_encoding, value_encoding, key_stride, value_stride) = layout(c, d);
    let key = record(c, &d.key);
    let value = d.value.as_ref().map(|name| record(c, name));
    let mut result = serde_json::json!({"dataset_id":d.id,"schema_version":d.schema_version,"snapshot_format":3,"endianness":"little","header_bytes":128,"snapshot_kind":kind,"key_encoding":key_encoding,"value_encoding":value_encoding,"key_stride":key_stride,"value_stride":value_stride,"key":key,"value":value,"key_ordering":if d.kind=="spatial_set"{"canonical_lat_lon_accuracy_v1"}else{"signed_numeric_i64"},"key_normalization":if d.kind=="spatial_set"{"geo_zero_antimeridian_pole_v1"}else{"none"},"snapshot_key_padding_bytes":if d.kind=="spatial_set"{7}else{0},"derived_value_region":if d.kind=="spatial_set"{Some("unit_xyz_kd_v1")}else{None},"supported_decoder_versions":[d.schema_version],"unknown_schema":"schema_mismatch"});
    if d.kind == "guid_set" {
        result["key_ordering"] = serde_json::json!("uuid_rfc_bytes_lexicographic");
        result["key_normalization"] = serde_json::json!("uuid_rfc_network_bytes_v1");
    }
    if d.kind == "string_set" {
        result["key_ordering"] = serde_json::json!("unsigned_utf8_bytes_lexicographic");
        result["key_normalization"] =
            serde_json::json!("trim_unicode_white_space_v1_case_sensitive_no_normalization");
        result["string_index"] = serde_json::json!({"entry_bytes":16,"absolute_offset_u64_le":0,"byte_length_u32_le":8,"reserved_zero_u32":12,"pool":"contiguous_value_region","min_utf8_bytes":1,"max_utf8_bytes":512,"whitespace_codepoints":[9,10,11,12,13,32,133,160,5760,8192,8193,8194,8195,8196,8197,8198,8199,8200,8201,8202,8232,8233,8239,8287,12288]});
        result["key"]["fields"][0]["payload_bytes"] = serde_json::Value::Null;
        result["key"]["fields"][0]["encoded_bytes"] = serde_json::Value::Null;
        result["key"]["encoded_bytes"] = serde_json::Value::Null;
    }
    let mut layout_identity = result.clone();
    result["supported_decoder_versions"] = serde_json::json!(versions(d));
    result["decoder_min_version"] = serde_json::json!(versions(d)[0]);
    result["decoder_max_version"] = serde_json::json!(d.schema_version);
    layout_identity
        .as_object_mut()
        .unwrap()
        .remove("supported_decoder_versions");
    layout_identity
        .as_object_mut()
        .unwrap()
        .remove("unknown_schema");
    let digest = Sha256::digest(layout_identity.to_string().as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    result.as_object_mut().unwrap().insert(
        "layout_fingerprint".into(),
        serde_json::Value::String(digest),
    );
    result
}
pub(super) fn legacy_without_fingerprint(c: &Contract, d: &Dataset) -> bool {
    let baseline: Contract =
        serde_json::from_str(include_str!("legacy-v3.json")).expect("frozen legacy contract");
    baseline
        .datasets
        .iter()
        .find(|old| old.id == d.id)
        .is_some_and(|old| {
            dataset(&baseline, old)["layout_fingerprint"] == dataset(c, d)["layout_fingerprint"]
        })
}
pub(super) fn metadata(c: &Contract) -> String {
    serde_json::json!({"metadata_version":1,"contract_version":c.contract_version,"datasets":c.datasets.iter().map(|d|dataset(c,d)).collect::<Vec<_>>()}).to_string()
}
#[allow(dead_code)]
pub fn generate_metadata(source: &str) -> Result<String, String> {
    generate(source)?;
    let c: Contract = serde_json::from_str(source).map_err(|e| e.to_string())?;
    Ok(metadata(&c))
}
