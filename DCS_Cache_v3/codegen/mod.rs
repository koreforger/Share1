use serde::Deserialize;
use std::collections::HashSet;
use std::fmt::Write;

#[path = "csharp.rs"]
mod csharp;
mod records;
mod schema;
#[allow(unused_imports)]
pub use schema::generate_metadata;
mod sql_admin;
#[allow(unused_imports)]
pub use csharp::generate_csharp;
#[allow(unused_imports)]
pub use sql_admin::generate_sql_registration;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Contract {
    contract_version: u32,
    datasets: Vec<Dataset>,
    records: Vec<Record>,
    operations: Vec<Operation>,
}
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Dataset {
    id: u32,
    name: String,
    schema_version: u32,
    kind: String,
    key: String,
    value: Option<String>,
    #[serde(default)]
    compatible_schemas: Vec<CompatibleSchema>,
}
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct CompatibleSchema {
    schema_version: u32,
    layout_fingerprint: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    name: String,
    fields: Vec<Field>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Field {
    name: String,
    #[serde(rename = "type")]
    ty: String,
    #[serde(default)]
    nullable: bool,
    encoding: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Operation {
    name: String,
    wire_name: String,
    dataset_id: u32,
    fields: Vec<Field>,
}

fn identifier(s: &str) -> Result<(), String> {
    const KEYWORDS: &[&str] = &[
        "as",
        "break",
        "const",
        "continue",
        "crate",
        "else",
        "enum",
        "extern",
        "false",
        "fn",
        "for",
        "if",
        "impl",
        "in",
        "let",
        "loop",
        "match",
        "mod",
        "move",
        "mut",
        "pub",
        "ref",
        "return",
        "self",
        "Self",
        "static",
        "struct",
        "super",
        "trait",
        "true",
        "type",
        "unsafe",
        "use",
        "where",
        "while",
        "async",
        "await",
        "dyn",
        "abstract",
        "become",
        "box",
        "do",
        "final",
        "macro",
        "override",
        "priv",
        "typeof",
        "unsized",
        "virtual",
        "yield",
        "try",
        "gen",
        "_",
        "LookupOperation",
        "DatasetDescriptor",
        "FieldDescriptor",
        "SCHEMA_METADATA_JSON",
        "LookupActionDescriptor",
        "FixedRecord",
        "DATASETS",
        "DATASET_COUNT",
        "dataset",
        "dataset_index",
        "OperationKey",
        "FixedValue",
    ];
    if s.is_empty()
        || s.len() > 128
        || s.starts_with("__Dcs")
        || s.starts_with("__dcs")
        || !s
            .bytes()
            .enumerate()
            .all(|(i, c)| c.is_ascii_alphabetic() || c == b'_' || (i > 0 && c.is_ascii_digit()))
        || KEYWORDS.contains(&s)
    {
        return Err(format!("invalid or reserved Rust identifier: {s}"));
    }
    Ok(())
}
fn field_type(ty: &str) -> Result<(&'static str, usize), String> {
    match ty {
        "i64" => Ok(("i64", 8)),
        "i32" => Ok(("i32", 4)),
        "u32" => Ok(("u32", 4)),
        "f64" => Ok(("f64", 8)),
        "bool" => Ok(("bool", 1)),
        "uuid" => Ok(("uuid::Uuid", 16)),
        "string" => Ok(("String", 16)),
        _ => Err(format!("unsupported fixed field type: {ty}")),
    }
}
fn validate_fields(fields: &[Field]) -> Result<(), String> {
    let mut names = HashSet::new();
    if fields.is_empty() || fields.len() > 256 {
        return Err("records/operations must have1..256 fields".into());
    }
    for field in fields {
        identifier(&field.name)?;
        if !names.insert(&field.name) {
            return Err(format!("duplicate field: {}", field.name));
        }
        field_type(&field.ty)?;
        if field
            .encoding
            .as_deref()
            .is_some_and(|encoding| encoding != field_encoding(&field.ty))
        {
            return Err("field encoding does not match its declared type".into());
        }
    }
    Ok(())
}
fn field_encoding(ty: &str) -> &'static str {
    match ty {
        "i64" => "i64_le",
        "i32" => "i32_le",
        "u32" => "u32_le",
        "f64" => "ieee754_binary64_le",
        "bool" => "u8_0_1",
        "uuid" => "uuid_rfc_network_bytes_v1",
        "string" => "utf8_trim_white_space_v1",
        _ => "unsupported",
    }
}
fn field_size(field: &Field) -> usize {
    field_type(&field.ty).unwrap().1 + usize::from(field.nullable)
}

fn layout(c: &Contract, d: &Dataset) -> (u8, u8, u8, usize, usize) {
    match d.kind.as_str() {
        "int64_set" => (1, 1, 0, 8, 0),
        "guid_set" => (1, 2, 0, 16, 0),
        "string_set" => (3, 3, 2, 16, 0),
        "spatial_set" => (4, 4, 3, 24, 24),
        "fixed_map" => {
            let value = c
                .records
                .iter()
                .find(|r| Some(&r.name) == d.value.as_ref())
                .unwrap();
            (2, 1, 1, 8, value.fields.iter().map(field_size).sum())
        }
        _ => unreachable!(),
    }
}

fn opcode(op: &Operation) -> Result<u8, String> {
    if op.name.ends_with("Exists") {
        Ok(1)
    } else if op.name.ends_with("Fetch") {
        Ok(2)
    } else if op.name.ends_with("IsCloseTo") {
        Ok(3)
    } else {
        Err("operation must declare a supported Exists, Fetch or IsCloseTo action".into())
    }
}

fn sql_name(name: &str) -> String {
    name.split('_')
        .filter(|part| !part.is_empty())
        .map(|part| {
            let mut chars = part.chars();
            chars
                .next()
                .map(|first| first.to_ascii_uppercase().to_string() + chars.as_str())
                .unwrap_or_default()
        })
        .collect()
}
fn source_query(c: &Contract, d: &Dataset) -> String {
    let key = c.records.iter().find(|r| r.name == d.key).unwrap();
    let columns = key
        .fields
        .iter()
        .chain(d.value.as_ref().into_iter().flat_map(|name| {
            c.records
                .iter()
                .find(|r| &r.name == name)
                .unwrap()
                .fields
                .iter()
        }))
        .map(|f| format!("[{}]", sql_name(&f.name)))
        .collect::<Vec<_>>()
        .join(",");
    format!("SELECT {columns} FROM [dcs].[{}]", sql_name(&d.name))
}

fn record_size(record: &Record) -> usize {
    record.fields.iter().map(field_size).sum()
}
fn wrap_value(record: &Record, expression: &str) -> String {
    if record_size(record) > 128 {
        format!("Box::new({expression})")
    } else {
        expression.into()
    }
}
fn max_json_value(c: &Contract, d: &Dataset) -> usize {
    d.value
        .as_ref()
        .map(|name| {
            2 + c
                .records
                .iter()
                .find(|r| &r.name == name)
                .unwrap()
                .fields
                .iter()
                .map(|f| {
                    f.name.len()
                        + 4
                        + match f.ty.as_str() {
                            "bool" => 5,
                            "uuid" => 38,
                            "i64" => 20,
                            "i32" => 11,
                            "u32" => 10,
                            _ => 64,
                        }
                })
                .sum::<usize>()
        })
        .unwrap_or(0)
}
fn generate_values(c: &Contract, out: &mut String) -> Result<(), String> {
    let values: Vec<_> = c
        .records
        .iter()
        .filter(|r| c.datasets.iter().any(|d| d.value.as_ref() == Some(&r.name)))
        .collect();
    if values.is_empty() {
        out.push_str("#[derive(Debug,Clone)] pub enum FixedValue {}\nimpl serde::Serialize for FixedValue { fn serialize<S:serde::Serializer>(&self,_serializer:S)->Result<S::Ok,S::Error> { match *self {} } }\nimpl FixedValue { pub fn encoded_size(&self)->usize {match *self {}} pub fn encode(&self)->Vec<u8> {match *self {}} pub fn write_to(&self,_bytes:&mut Vec<u8>) {match *self {}} pub fn validate(&self)->Result<(),String> {match *self {}} }\npub fn value_matches(_dataset:u32,value:&FixedValue)->bool {match *value {}}\npub fn decode_fixed_value(_dataset:u32,_bytes:&[u8])->Result<FixedValue,String> {Err(\"dataset has no value decoder\".into())}\npub fn parse_fixed_value(_dataset:u32,_value:serde_json::Value)->Result<FixedValue,String> {Err(\"dataset has no value decoder\".into())}\npub fn decode_source_row<'de,D:serde::Deserializer<'de>>(_dataset:u32,_deserializer:D)->Result<(i64,FixedValue),D::Error> {Err(serde::de::Error::custom(\"dataset has no source decoder\"))}\n");
        return Ok(());
    }
    out.push_str(
        "#[derive(Debug,Clone,serde::Serialize)]\n#[serde(untagged)]\npub enum FixedValue {\n",
    );
    for record in &values {
        let ty = if record_size(record) > 128 {
            format!("Box<{}>", record.name)
        } else {
            record.name.clone()
        };
        writeln!(out, "{}({ty}),", record.name).unwrap();
    }
    out.push_str("}\nimpl FixedValue { pub fn encoded_size(&self)->usize { match self {\n");
    for record in &values {
        writeln!(out, "Self::{}(_)=>{}::SIZE,", record.name, record.name).unwrap();
    }
    if values.is_empty() {
        out.push_str("_=>unreachable!(),\n");
    }
    out.push_str("} } pub fn encode(&self)->Vec<u8> { let mut bytes=Vec::with_capacity(self.encoded_size()); self.write_to(&mut bytes); bytes } pub fn write_to(&self,bytes:&mut Vec<u8>) { match self {\n");
    for record in &values {
        writeln!(out, "Self::{}(value)=>value.write_to(bytes),", record.name).unwrap();
    }
    if values.is_empty() {
        out.push_str("_ => unreachable!(),\n");
    }
    out.push_str("} } pub fn validate(&self)->Result<(),String> { match self {\n");
    for record in &values {
        writeln!(out, "Self::{}(value)=>{{", record.name).unwrap();
        let floats: Vec<_> = record.fields.iter().filter(|f| f.ty == "f64").collect();
        if floats.is_empty() {
            out.push_str("let _=value;\n");
        }
        for field in floats {
            writeln!(
                out,
                "if {} {{ return Err(\"nonfinite value field\".into()); }}",
                if field.nullable {
                    format!("value.{}.is_some_and(|v|!v.is_finite())", field.name)
                } else {
                    format!("!value.{}.is_finite()", field.name)
                }
            )
            .unwrap();
        }
        out.push_str("Ok(()) },\n");
    }
    if values.is_empty() {
        out.push_str("_ => unreachable!(),\n");
    }
    out.push_str("} } }\npub fn value_matches(dataset:u32,value:&FixedValue)->bool { ");
    let patterns = c
        .datasets
        .iter()
        .filter_map(|d| {
            d.value
                .as_ref()
                .map(|name| format!("({},FixedValue::{}(_))", d.id, name))
        })
        .collect::<Vec<_>>();
    if patterns.is_empty() {
        out.push_str("let _=(dataset,value); false");
    } else {
        write!(out, "matches!((dataset,value),{})", patterns.join(" | ")).unwrap();
    }
    out.push_str(" }\npub fn decode_fixed_value(dataset:u32,bytes:&[u8])->Result<FixedValue,String> { let value=match dataset {\n");
    for d in c.datasets.iter().filter(|d| d.value.is_some()) {
        let name = d.value.as_ref().unwrap();
        let record = c.records.iter().find(|r| &r.name == name).unwrap();
        writeln!(
            out,
            "{}=>FixedValue::{}({}),",
            d.id,
            name,
            wrap_value(record, &format!("{name}::decode(bytes)?"))
        )
        .unwrap();
    }
    out.push_str("_=>return Err(\"dataset has no value decoder\".into()) }; value.validate()?; Ok(value) }\npub fn parse_fixed_value(dataset:u32,value:serde_json::Value)->Result<FixedValue,String> { let value=match dataset {\n");
    for d in c.datasets.iter().filter(|d| d.value.is_some()) {
        let name = d.value.as_ref().unwrap();
        let record = c.records.iter().find(|r| &r.name == name).unwrap();
        writeln!(out,"{}=>FixedValue::{}({}),",d.id,name,wrap_value(record,&format!("serde_json::from_value::<{name}>(value).map_err(|_|\"invalid dataset value record\")?"))).unwrap();
    }
    out.push_str("_=>return Err(\"dataset has no value decoder\".into()) }; value.validate()?; Ok(value) }\npub fn decode_source_row<'de,D:serde::Deserializer<'de>>(dataset:u32,deserializer:D)->Result<(i64,FixedValue),D::Error> { match dataset {\n");
    for d in c.datasets.iter().filter(|d| d.value.is_some()) {
        let key = c.records.iter().find(|r| r.name == d.key).unwrap();
        if key.fields.iter().any(|f| f.nullable) {
            return Err("nullable keys are not supported".into());
        }
        let name = d.value.as_ref().unwrap();
        let record = c.records.iter().find(|r| &r.name == name).unwrap();
        writeln!(out,"{}=>{{ #[derive(serde::Deserialize)] #[serde(deny_unknown_fields)] struct __DcsSourceRow{} {{ #[serde(rename={:?})] key:i64,value:{} }} let row:__DcsSourceRow{}=serde::Deserialize::deserialize(deserializer)?; Ok((row.key,FixedValue::{}({}))) }},",d.id,d.id,key.fields[0].name,name,d.id,name,wrap_value(record,"row.value")).unwrap();
    }
    out.push_str("_=>Err(serde::de::Error::custom(\"dataset has no source decoder\")) } }\n");
    Ok(())
}

pub fn generate(source: &str) -> Result<String, String> {
    let c: Contract = serde_json::from_str(source).map_err(|e| e.to_string())?;
    if c.contract_version != 1 {
        return Err("unsupported contract version".into());
    }
    let mut types = HashSet::new();
    for r in &c.records {
        identifier(&r.name)?;
        if [
            "Vec",
            "Box",
            "String",
            "Result",
            "Option",
            "Some",
            "None",
            "Ok",
            "Err",
            "uuid",
            "serde",
            "serde_json",
        ]
        .contains(&r.name.as_str())
        {
            return Err("record name shadows a generated dependency".into());
        }
        if !types.insert(r.name.as_str()) {
            return Err("duplicate record name".into());
        }
        validate_fields(&r.fields)?;
    }
    let mut ids = HashSet::new();
    let mut dataset_names = HashSet::new();
    for d in &c.datasets {
        identifier(&d.name)?;
        if d.id == 0
            || d.id > i32::MAX as u32
            || !(1..=65535).contains(&d.schema_version)
            || !ids.insert(d.id)
            || !dataset_names.insert(&d.name)
        {
            return Err("invalid/duplicate dataset identity".into());
        }
        let mut versions = HashSet::new();
        if d.compatible_schemas.len() > 15 {
            return Err("too many compatible schema decoders".into());
        }
        for decoder in &d.compatible_schemas {
            if decoder.schema_version == 0
                || decoder.schema_version >= d.schema_version
                || !versions.insert(decoder.schema_version)
            {
                return Err(
                    "historical layout fingerprint does not match the declared compatible decoder"
                        .into(),
                );
            }
        }
        if !types.contains(d.key.as_str())
            || d.value
                .as_ref()
                .is_some_and(|v| !types.contains(v.as_str()))
        {
            return Err("unknown record reference".into());
        }
        if !matches!(
            d.kind.as_str(),
            "int64_set" | "guid_set" | "string_set" | "spatial_set" | "fixed_map"
        ) || (d.kind == "fixed_map") != d.value.is_some()
        {
            return Err("invalid dataset kind/value combination".into());
        }
        let key = c.records.iter().find(|r| r.name == d.key).unwrap();
        let supported_key = if d.kind == "spatial_set" {
            key.fields.len() == 3
                && key
                    .fields
                    .iter()
                    .zip([
                        ("latitude", "f64"),
                        ("longitude", "f64"),
                        ("accurate", "bool"),
                    ])
                    .all(|(f, (name, ty))| f.name == name && f.ty == ty)
        } else if d.kind == "guid_set" {
            key.fields.len() == 1 && key.fields[0].ty == "uuid"
        } else if d.kind == "string_set" {
            key.fields.len() == 1 && key.fields[0].ty == "string"
        } else {
            key.fields.len() == 1 && key.fields[0].ty == "i64"
        };
        if !supported_key || key.fields.iter().any(|f| f.nullable) {
            return Err("unsupported dataset key layout".into());
        }
        if d.kind == "fixed_map" && key.fields[0].name == "value" {
            return Err("map source key field cannot use the reserved value member".into());
        }
        if d.value.as_ref().is_some_and(|name| {
            c.records
                .iter()
                .find(|r| &r.name == name)
                .unwrap()
                .fields
                .iter()
                .any(|f| f.ty == "string")
        }) {
            return Err("variable strings are supported only as string_set keys".into());
        }
    }
    for d in &c.datasets {
        for decoder in &d.compatible_schemas {
            if schema::for_version(&c, d, decoder.schema_version)["layout_fingerprint"].as_str()
                != Some(decoder.layout_fingerprint.as_str())
            {
                return Err(
                    "historical layout fingerprint does not match the declared compatible decoder"
                        .into(),
                );
            }
        }
    }
    let mut ops = HashSet::new();
    let mut wires = HashSet::new();
    let mut actions = HashSet::new();
    for op in &c.operations {
        identifier(&op.name)?;
        identifier(&op.wire_name)?;
        validate_fields(&op.fields)?;
        if op.fields.iter().any(|f| f.nullable) {
            return Err("nullable operation keys are not supported".into());
        }
        if !ids.contains(&op.dataset_id) || !ops.insert(&op.name) || !wires.insert(&op.wire_name) {
            return Err("invalid/duplicate operation".into());
        }
        let action = opcode(op)?;
        let d = c.datasets.iter().find(|d| d.id == op.dataset_id).unwrap();
        let key = c.records.iter().find(|r| r.name == d.key).unwrap();
        if !actions.insert((d.id, action)) {
            return Err("duplicate dataset action/opcode".into());
        }
        let valid = if action == 3 {
            d.kind == "spatial_set"
                && op.fields.len() == 3
                && op
                    .fields
                    .iter()
                    .zip(["latitude", "longitude", "distance_metres"])
                    .all(|(f, name)| f.name == name && f.ty == "f64")
        } else {
            (action != 2 || d.kind == "fixed_map")
                && op.fields.len() == key.fields.len()
                && op
                    .fields
                    .iter()
                    .zip(&key.fields)
                    .all(|(a, b)| a.name == b.name && a.ty == b.ty)
        };
        if !valid {
            return Err("operation fields/action do not match the dataset key/layout".into());
        }
    }
    if c.datasets.is_empty() || c.datasets.len() > 32 || c.operations.is_empty() {
        return Err("contract must define1..32 datasets and operations".into());
    }
    csharp::validate_names(&c)?;
    let mut out = String::from("// Generated from contracts/datasets.json. Do not edit.\n");
    out.push_str("pub trait FixedRecord: Sized { const SIZE: usize; fn write_to(&self, bytes: &mut Vec<u8>); fn encode(&self) -> Vec<u8> { let mut bytes=Vec::with_capacity(Self::SIZE); self.write_to(&mut bytes); bytes } fn decode(bytes: &[u8]) -> Result<Self, String>; }\n");
    writeln!(
        out,
        "pub const SCHEMA_METADATA_JSON:&str={:?};",
        schema::metadata(&c)
    )
    .unwrap();
    out.push_str("#[derive(Debug,serde::Serialize)] pub struct FieldDescriptor {pub name:&'static str,#[serde(rename=\"type\")] pub field_type:&'static str,pub encoding:&'static str,pub nullable:bool,pub offset:usize,pub encoded_bytes:usize}\n#[derive(Debug,serde::Serialize)] pub struct LookupActionDescriptor {pub action:&'static str,pub wire_name:&'static str}\n#[derive(Debug,serde::Serialize)] pub struct SchemaDecoder {pub schema_version:u32,pub layout_fingerprint:&'static str,pub allow_legacy_without_fingerprint:bool}\n");
    out.push_str("#[derive(Debug, serde::Serialize)] pub struct DatasetDescriptor { pub id: u32, pub name: &'static str, pub schema_version: u32, pub kind: &'static str, pub key_type: &'static str, pub value_type: Option<&'static str>, pub key_fields:&'static[FieldDescriptor],pub value_fields:&'static[FieldDescriptor],pub operations:&'static[LookupActionDescriptor],pub snapshot_kind: u8, pub key_encoding: u8, pub value_encoding: u8, pub key_stride: u32, pub value_stride: u32, pub max_json_value_bytes: usize,pub layout_fingerprint:&'static str,pub allow_legacy_without_fingerprint:bool,pub decoders:&'static[SchemaDecoder], #[serde(skip_serializing)] pub source_query: &'static str }\n");
    writeln!(
        out,
        "pub const DATASET_COUNT: usize = {};",
        c.datasets.len()
    )
    .unwrap();
    out.push_str("pub const DATASETS: &[DatasetDescriptor] = &[\n");
    for d in &c.datasets {
        let (kind, key_encoding, value_encoding, key_stride, value_stride) = layout(&c, d);
        let schema = schema::dataset(&c, d);
        let fingerprint = schema["layout_fingerprint"].as_str().unwrap();
        let legacy = schema::legacy_without_fingerprint(&c, d);
        let fields = |name: &str| {
            let record = c.records.iter().find(|r| r.name == name).unwrap();
            let mut offset = 0;
            format!(
                "&[{}]",
                record
                    .fields
                    .iter()
                    .map(|f| {let result=format!("FieldDescriptor{{name:{:?},field_type:{:?},encoding:{:?},nullable:{},offset:{offset},encoded_bytes:{}}}", f.name, f.ty,field_encoding(&f.ty),f.nullable,field_size(f));offset+=field_size(f);result})
                    .collect::<Vec<_>>()
                    .join(",")
            )
        };
        let key_fields = fields(&d.key);
        let value_fields = d
            .value
            .as_ref()
            .map(|name| fields(name))
            .unwrap_or_else(|| "&[]".into());
        let operations = format!(
            "&[{}]",
            c.operations
                .iter()
                .filter(|op| op.dataset_id == d.id)
                .map(|op| format!(
                    "LookupActionDescriptor{{action:{:?},wire_name:{:?}}}",
                    match opcode(op).unwrap() {
                        1 => "exists",
                        2 => "fetch",
                        3 => "close",
                        _ => unreachable!(),
                    },
                    op.wire_name
                ))
                .collect::<Vec<_>>()
                .join(",")
        );
        let decoders=schema::decoders(&c,d).into_iter().map(|(version,hash,legacy)|format!("SchemaDecoder{{schema_version:{version},layout_fingerprint:{hash:?},allow_legacy_without_fingerprint:{legacy}}}")).collect::<Vec<_>>().join(",");
        writeln!(out, "DatasetDescriptor {{ id: {}, name: {:?}, schema_version: {}, kind: {:?}, key_type: {:?}, value_type: {:?}, key_fields:{key_fields},value_fields:{value_fields},operations:{operations},snapshot_kind: {kind}, key_encoding: {key_encoding}, value_encoding: {value_encoding}, key_stride: {key_stride}, value_stride: {value_stride},layout_fingerprint:{fingerprint:?},allow_legacy_without_fingerprint:{legacy},decoders:&[{decoders}], max_json_value_bytes: {}, source_query: {:?} }},", d.id, d.name, d.schema_version, d.kind, d.key, d.value, max_json_value(&c,d), source_query(&c,d)).unwrap();
    }
    out.push_str("];\n");
    out.push_str("pub fn dataset_index(id: u32) -> Option<usize> { match id {\n");
    for (index, d) in c.datasets.iter().enumerate() {
        writeln!(out, "{} => Some({index}),", d.id).unwrap();
    }
    out.push_str("_ => None } }\npub fn dataset(id: u32) -> Option<&'static DatasetDescriptor> { dataset_index(id).map(|index| &DATASETS[index]) }\n");
    out.push_str("pub fn decoder(id:u32,version:u32)->Option<&'static SchemaDecoder>{dataset(id)?.decoders.iter().find(|d|d.schema_version==version)}\n");
    if c.records.iter().flat_map(|r| &r.fields).any(|f| f.nullable) {
        out.push_str("fn __dcs_required_nullable<'de,D:serde::Deserializer<'de>,T:serde::Deserialize<'de>>(d:D)->Result<Option<T>,D::Error>{serde::Deserialize::deserialize(d)}\n");
    }
    for record in &c.records {
        records::rust_record(record, &mut out)?;
    }
    generate_values(&c, &mut out)?;
    out.push_str("#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]\n#[serde(tag = \"operation\", deny_unknown_fields)]\npub enum LookupOperation {\n");
    for op in &c.operations {
        writeln!(out, "#[serde(rename = {:?})] {} {{", op.wire_name, op.name).unwrap();
        for f in &op.fields {
            if f.ty == "string" {
                out.push_str("#[serde(deserialize_with=\"crate::string_key::deserialize\")]\n");
            }
            writeln!(out, "{}: {},", f.name, field_type(&f.ty)?.0).unwrap();
        }
        out.push_str("},\n");
    }
    out.push_str("}\nimpl LookupOperation { pub fn dataset_id(&self) -> u32 { match self {\n");
    for op in &c.operations {
        writeln!(out, "Self::{} {{ .. }} => {},", op.name, op.dataset_id).unwrap();
    }
    out.push_str("} }\npub fn returns_value(&self)->bool { match self {\n");
    for op in &c.operations {
        writeln!(out, "Self::{}{{..}}=>{},", op.name, opcode(op)? == 2).unwrap();
    }
    out.push_str("} }\npub fn key(&self) -> OperationKey<'_> { match self {\n");
    for op in &c.operations {
        let d = c.datasets.iter().find(|d| d.id == op.dataset_id).unwrap();
        let fields = op
            .fields
            .iter()
            .map(|f| f.name.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        let expression = if opcode(op)? == 3 {
            "OperationKey::Radius { latitude: *latitude, longitude: *longitude, distance_metres: *distance_metres }".to_owned()
        } else if d.kind == "spatial_set" {
            "OperationKey::Geo { latitude: *latitude, longitude: *longitude, accurate: *accurate }"
                .to_owned()
        } else if d.kind == "guid_set" {
            format!("OperationKey::Guid {{value:*{}}}", op.fields[0].name)
        } else if d.kind == "string_set" {
            format!("OperationKey::String {{value:{}}}", op.fields[0].name)
        } else {
            format!(
                "OperationKey::Int64 {{ value: *{}, fetch: {} }}",
                op.fields[0].name,
                opcode(op)? == 2
            )
        };
        writeln!(out, "Self::{} {{ {fields} }} => {expression},", op.name).unwrap();
    }
    out.push_str("} }\npub fn decode_binary(dataset: u32, opcode: u8, bytes: &[u8]) -> Option<Self> { match (dataset, opcode) {\n");
    for op in &c.operations {
        let action = opcode(op)?;
        if op.fields[0].ty == "string" {
            writeln!(out,"({}, {action})=>Some(Self::{}{{{}:crate::string_key::normalized(std::str::from_utf8(bytes).ok()?).ok()?.to_owned()}}),",op.dataset_id,op.name,op.fields[0].name).unwrap();
            continue;
        }
        let size: usize = op.fields.iter().map(|f| field_type(&f.ty).unwrap().1).sum();
        writeln!(
            out,
            "({}, {action}) if bytes.len() == {size} => Some(Self::{} {{",
            op.dataset_id, op.name
        )
        .unwrap();
        let mut offset = 0;
        for f in &op.fields {
            let (ty, len) = field_type(&f.ty)?;
            let end = offset + len;
            let expression = match f.ty.as_str() {
                "bool" => {
                    format!("match bytes[{offset}] {{ 0 => false, 1 => true, _ => return None }}")
                }
                "uuid" => {
                    format!("uuid::Uuid::from_bytes(bytes[{offset}..{end}].try_into().ok()?)")
                }
                _ => format!("{ty}::from_le_bytes(bytes[{offset}..{end}].try_into().ok()?)"),
            };
            writeln!(out, "{}: {expression},", f.name).unwrap();
            offset = end;
        }
        out.push_str("}),\n");
    }
    out.push_str("_ => None } } }\n#[derive(Debug, Clone, Copy)] pub enum OperationKey<'a> { Int64 { value: i64, fetch: bool },Guid {value:uuid::Uuid},String {value:&'a str}, Geo { latitude: f64, longitude: f64, accurate: bool }, Radius { latitude: f64, longitude: f64, distance_metres: f64 } }\n");
    Ok(out)
}

#[allow(dead_code)] // Also compiled by contract-gen, which emits language contracts.
pub fn generate_sql(source: &str) -> Result<String, String> {
    generate(source)?;
    let c: Contract = serde_json::from_str(source).map_err(|e| e.to_string())?;
    let mut out = String::from(
        "// Generated mutation normalization; no SQL coercion before idempotency fingerprint.\npub(super) fn normalize_mutation(dataset:u32,action:&str,payload:&serde_json::Value)->Result<serde_json::Value,String> {\nif !payload.is_object() {return Err(\"mutation payload must be an object\".into());}\nif !matches!(action,\"create\"|\"update\"|\"delete\"|\"reload\"|\"reset\") {return Err(\"invalid mutation action\".into());}\nif crate::contracts::dataset(dataset).is_none() {return Err(\"unregistered mutation dataset\".into());}\nif matches!(action,\"reload\"|\"reset\") {return Ok(payload.clone());}\nmatch dataset {\n",
    );
    for d in &c.datasets {
        let key = c.records.iter().find(|r| r.name == d.key).unwrap();
        writeln!(out, "{}=>{{", d.id).unwrap();
        if d.value.is_none() {
            out.push_str(
                "if action==\"update\" {return Err(\"set does not support update\".into());}\n",
            );
        }
        out.push_str("let mut key_object=serde_json::Map::new();\n");
        for f in &key.fields {
            writeln!(out,"key_object.insert({0:?}.into(),payload.get({0:?}).ok_or(\"missing mutation key\")?.clone());",f.name).unwrap();
        }
        writeln!(out,"let key:crate::contracts::{}=serde_json::from_value(serde_json::Value::Object(key_object)).map_err(|_|\"invalid mutation key\")?;",key.name).unwrap();
        if d.kind == "spatial_set" {
            out.push_str("crate::store::validate_coordinates(key.latitude,key.longitude)?;let key=crate::store::canonical(crate::store::SpatialKey{latitude:key.latitude,longitude:key.longitude,accurate:key.accurate});let result=serde_json::json!({\"latitude\":key.latitude,\"longitude\":key.longitude,\"accurate\":key.accurate});\n");
        } else {
            writeln!(
                out,
                "let {}result=serde_json::to_value(key).map_err(|_|\"invalid mutation key\")?;",
                if d.value.is_some() { "mut " } else { "" }
            )
            .unwrap();
        }
        if d.value.is_some() {
            out.push_str("if action!=\"delete\" {let value=crate::contracts::parse_fixed_value(dataset,payload.get(\"value\").ok_or(\"missing mutation value\")?.clone()).map_err(|_|\"invalid mutation value\")?;value.validate()?;result.as_object_mut().unwrap().insert(\"value\".into(),serde_json::to_value(value).map_err(|_|\"invalid mutation value\")?);}\n");
        }
        out.push_str("if payload.as_object().unwrap().len()!=result.as_object().unwrap().len() {return Err(\"unexpected mutation fields\".into());}Ok(result) },\n");
    }
    out.push_str("_=>Err(\"unregistered mutation dataset\".into()) } }\n");
    out.push_str(
        "// Generated SQL row bindings. Do not edit.\npub(super) fn validate_source_columns(dataset:u32,columns:&[tiberius::Column])->Result<(),String> { match dataset {\n",
    );
    for d in &c.datasets {
        let key = c.records.iter().find(|r| r.name == d.key).unwrap();
        let fields = key
            .fields
            .iter()
            .chain(d.value.as_ref().into_iter().flat_map(|name| {
                c.records
                    .iter()
                    .find(|r| &r.name == name)
                    .unwrap()
                    .fields
                    .iter()
            }))
            .collect::<Vec<_>>();
        writeln!(out,"{}=>{{ if columns.len()!={} {{return Err(\"SQL source column count does not match contract\".into());}}",d.id,fields.len()).unwrap();
        for (index, field) in fields.iter().enumerate() {
            let expected = match field.ty.as_str() {
                "i64" | "u32" => "tiberius::ColumnType::Int8",
                "i32" => "tiberius::ColumnType::Int4",
                "f64" => "tiberius::ColumnType::Float8",
                "bool" => "tiberius::ColumnType::Bit | tiberius::ColumnType::Bitn",
                "uuid" => "tiberius::ColumnType::Guid",
                "string" => "tiberius::ColumnType::BigVarBin",
                _ => unreachable!(),
            };
            writeln!(out,"if !matches!(columns[{index}].column_type(),{expected}) {{return Err(\"SQL source column type does not match contract\".into());}}").unwrap();
        }
        out.push_str("Ok(()) },\n");
    }
    out.push_str("_=>Err(\"unregistered SQL source dataset\".into()) } }\n");
    if c.datasets.iter().all(|d| d.value.is_none()) {
        out.push_str("pub(super) fn decode_map_row(_dataset:u32,_row:&tiberius::Row)->Result<(i64,crate::contracts::FixedValue),String> {Err(\"dataset has no SQL value binding\".into())}\n");
        return Ok(out);
    }
    out.push_str("pub(super) fn decode_map_row(dataset:u32,row:&tiberius::Row)->Result<(i64,crate::contracts::FixedValue),String> { let value=match dataset {\n");
    for d in c.datasets.iter().filter(|d| d.value.is_some()) {
        let record = c
            .records
            .iter()
            .find(|r| Some(&r.name) == d.value.as_ref())
            .unwrap();
        writeln!(
            out,
            "{}=>crate::contracts::FixedValue::{}({}crate::contracts::{} {{",
            d.id,
            record.name,
            if record_size(record) > 128 {
                "Box::new("
            } else {
                ""
            },
            record.name
        )
        .unwrap();
        for (index, field) in record.fields.iter().enumerate() {
            let ordinal = index + 1;
            let expression = if field.nullable && field.ty == "u32" {
                format!(
                    "super::column::<i64,_>(row,{ordinal})?.map(u32::try_from).transpose().map_err(|_|\"SQL unsigned value outside contract range\")?"
                )
            } else if field.nullable {
                format!(
                    "super::column::<{},_>(row,{ordinal})?",
                    field_type(&field.ty)?.0
                )
            } else if field.ty == "u32" {
                format!(
                    "u32::try_from(super::required::<i64,_>(row,{ordinal})?).map_err(|_|\"SQL unsigned value outside contract range\")?"
                )
            } else {
                format!(
                    "super::required::<{},_>(row,{ordinal})?",
                    field_type(&field.ty)?.0
                )
            };
            writeln!(out, "{}:{expression},", field.name).unwrap();
        }
        out.push_str(if record_size(record) > 128 {
            "})),\n"
        } else {
            "}),\n"
        });
    }
    out.push_str("_=>return Err(\"dataset has no SQL value binding\".into()) }; value.validate()?; Ok((super::required::<i64,_>(row,0)?,value)) }\n");
    Ok(out)
}
