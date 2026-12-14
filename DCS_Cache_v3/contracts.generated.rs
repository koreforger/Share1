// Generated from contracts/datasets.json. Do not edit.
pub trait FixedRecord: Sized { const SIZE: usize; fn write_to(&self, bytes: &mut Vec<u8>); fn encode(&self) -> Vec<u8> { let mut bytes=Vec::with_capacity(Self::SIZE); self.write_to(&mut bytes); bytes } fn decode(bytes: &[u8]) -> Result<Self, String>; }
pub const SCHEMA_METADATA_JSON:&str="{\"contract_version\":1,\"datasets\":[{\"dataset_id\":1,\"decoder_max_version\":1,\"decoder_min_version\":1,\"derived_value_region\":null,\"endianness\":\"little\",\"header_bytes\":128,\"key\":{\"encoded_bytes\":8,\"fields\":[{\"encoded_bytes\":8,\"encoding\":\"i64_le\",\"name\":\"account_number\",\"null_marker\":null,\"nullable\":false,\"offset\":0,\"payload_bytes\":8,\"payload_offset\":0,\"type\":\"i64\"}],\"name\":\"WealthClientsKey\"},\"key_encoding\":1,\"key_normalization\":\"none\",\"key_ordering\":\"signed_numeric_i64\",\"key_stride\":8,\"layout_fingerprint\":\"093031fdd22c1c24b05df077981dde61bd6ea691623b6d47fc6015d2345dd130\",\"schema_version\":1,\"snapshot_format\":3,\"snapshot_key_padding_bytes\":0,\"snapshot_kind\":1,\"supported_decoder_versions\":[1],\"unknown_schema\":\"schema_mismatch\",\"value\":null,\"value_encoding\":0,\"value_stride\":0},{\"dataset_id\":2,\"decoder_max_version\":1,\"decoder_min_version\":1,\"derived_value_region\":\"unit_xyz_kd_v1\",\"endianness\":\"little\",\"header_bytes\":128,\"key\":{\"encoded_bytes\":17,\"fields\":[{\"encoded_bytes\":8,\"encoding\":\"ieee754_binary64_le\",\"name\":\"latitude\",\"null_marker\":null,\"nullable\":false,\"offset\":0,\"payload_bytes\":8,\"payload_offset\":0,\"type\":\"f64\"},{\"encoded_bytes\":8,\"encoding\":\"ieee754_binary64_le\",\"name\":\"longitude\",\"null_marker\":null,\"nullable\":false,\"offset\":8,\"payload_bytes\":8,\"payload_offset\":8,\"type\":\"f64\"},{\"encoded_bytes\":1,\"encoding\":\"u8_0_1\",\"name\":\"accurate\",\"null_marker\":null,\"nullable\":false,\"offset\":16,\"payload_bytes\":1,\"payload_offset\":16,\"type\":\"bool\"}],\"name\":\"GeoLocationKey\"},\"key_encoding\":4,\"key_normalization\":\"geo_zero_antimeridian_pole_v1\",\"key_ordering\":\"canonical_lat_lon_accuracy_v1\",\"key_stride\":24,\"layout_fingerprint\":\"aba7ff6315bc63d3c054644b5da67b3d125e2bcffeded499d54001686d7bfe4a\",\"schema_version\":1,\"snapshot_format\":3,\"snapshot_key_padding_bytes\":7,\"snapshot_kind\":4,\"supported_decoder_versions\":[1],\"unknown_schema\":\"schema_mismatch\",\"value\":null,\"value_encoding\":3,\"value_stride\":24},{\"dataset_id\":3,\"decoder_max_version\":1,\"decoder_min_version\":1,\"derived_value_region\":null,\"endianness\":\"little\",\"header_bytes\":128,\"key\":{\"encoded_bytes\":8,\"fields\":[{\"encoded_bytes\":8,\"encoding\":\"i64_le\",\"name\":\"account_number\",\"null_marker\":null,\"nullable\":false,\"offset\":0,\"payload_bytes\":8,\"payload_offset\":0,\"type\":\"i64\"}],\"name\":\"WealthClientsKey\"},\"key_encoding\":1,\"key_normalization\":\"none\",\"key_ordering\":\"signed_numeric_i64\",\"key_stride\":8,\"layout_fingerprint\":\"28fe269ccfe8171ce6e24cec730894965780186ba5886ef1e4c0fa07dee64cda\",\"schema_version\":1,\"snapshot_format\":3,\"snapshot_key_padding_bytes\":0,\"snapshot_kind\":2,\"supported_decoder_versions\":[1],\"unknown_schema\":\"schema_mismatch\",\"value\":{\"encoded_bytes\":36,\"fields\":[{\"encoded_bytes\":4,\"encoding\":\"i32_le\",\"name\":\"profile\",\"null_marker\":null,\"nullable\":false,\"offset\":0,\"payload_bytes\":4,\"payload_offset\":0,\"type\":\"i32\"},{\"encoded_bytes\":8,\"encoding\":\"i64_le\",\"name\":\"nid\",\"null_marker\":null,\"nullable\":false,\"offset\":4,\"payload_bytes\":8,\"payload_offset\":4,\"type\":\"i64\"},{\"encoded_bytes\":4,\"encoding\":\"i32_le\",\"name\":\"exception_code\",\"null_marker\":null,\"nullable\":false,\"offset\":12,\"payload_bytes\":4,\"payload_offset\":12,\"type\":\"i32\"},{\"encoded_bytes\":4,\"encoding\":\"i32_le\",\"name\":\"payments_in_window\",\"null_marker\":null,\"nullable\":false,\"offset\":16,\"payload_bytes\":4,\"payload_offset\":16,\"type\":\"i32\"},{\"encoded_bytes\":16,\"encoding\":\"uuid_rfc_network_bytes_v1\",\"name\":\"session_guid\",\"null_marker\":null,\"nullable\":false,\"offset\":20,\"payload_bytes\":16,\"payload_offset\":20,\"type\":\"uuid\"}],\"name\":\"PaymentFrequencyValue\"},\"value_encoding\":1,\"value_stride\":36}],\"metadata_version\":1}";
#[derive(Debug,serde::Serialize)] pub struct FieldDescriptor {pub name:&'static str,#[serde(rename="type")] pub field_type:&'static str,pub encoding:&'static str,pub nullable:bool,pub offset:usize,pub encoded_bytes:usize}
#[derive(Debug,serde::Serialize)] pub struct LookupActionDescriptor {pub action:&'static str,pub wire_name:&'static str}
#[derive(Debug,serde::Serialize)] pub struct SchemaDecoder {pub schema_version:u32,pub layout_fingerprint:&'static str,pub allow_legacy_without_fingerprint:bool}
#[derive(Debug, serde::Serialize)] pub struct DatasetDescriptor { pub id: u32, pub name: &'static str, pub schema_version: u32, pub kind: &'static str, pub key_type: &'static str, pub value_type: Option<&'static str>, pub key_fields:&'static[FieldDescriptor],pub value_fields:&'static[FieldDescriptor],pub operations:&'static[LookupActionDescriptor],pub snapshot_kind: u8, pub key_encoding: u8, pub value_encoding: u8, pub key_stride: u32, pub value_stride: u32, pub max_json_value_bytes: usize,pub layout_fingerprint:&'static str,pub allow_legacy_without_fingerprint:bool,pub decoders:&'static[SchemaDecoder], #[serde(skip_serializing)] pub source_query: &'static str }
pub const DATASET_COUNT: usize = 3;
pub const DATASETS: &[DatasetDescriptor] = &[
DatasetDescriptor { id: 1, name: "wealth_clients", schema_version: 1, kind: "int64_set", key_type: "WealthClientsKey", value_type: None, key_fields:&[FieldDescriptor{name:"account_number",field_type:"i64",encoding:"i64_le",nullable:false,offset:0,encoded_bytes:8}],value_fields:&[],operations:&[LookupActionDescriptor{action:"exists",wire_name:"wealth_clients_exists"}],snapshot_kind: 1, key_encoding: 1, value_encoding: 0, key_stride: 8, value_stride: 0,layout_fingerprint:"093031fdd22c1c24b05df077981dde61bd6ea691623b6d47fc6015d2345dd130",allow_legacy_without_fingerprint:true,decoders:&[SchemaDecoder{schema_version:1,layout_fingerprint:"093031fdd22c1c24b05df077981dde61bd6ea691623b6d47fc6015d2345dd130",allow_legacy_without_fingerprint:true}], max_json_value_bytes: 0, source_query: "SELECT [AccountNumber] FROM [dcs].[WealthClients]" },
DatasetDescriptor { id: 2, name: "geo_locations", schema_version: 1, kind: "spatial_set", key_type: "GeoLocationKey", value_type: None, key_fields:&[FieldDescriptor{name:"latitude",field_type:"f64",encoding:"ieee754_binary64_le",nullable:false,offset:0,encoded_bytes:8},FieldDescriptor{name:"longitude",field_type:"f64",encoding:"ieee754_binary64_le",nullable:false,offset:8,encoded_bytes:8},FieldDescriptor{name:"accurate",field_type:"bool",encoding:"u8_0_1",nullable:false,offset:16,encoded_bytes:1}],value_fields:&[],operations:&[LookupActionDescriptor{action:"exists",wire_name:"geo_locations_exists"},LookupActionDescriptor{action:"close",wire_name:"geo_locations_is_close_to"}],snapshot_kind: 4, key_encoding: 4, value_encoding: 3, key_stride: 24, value_stride: 24,layout_fingerprint:"aba7ff6315bc63d3c054644b5da67b3d125e2bcffeded499d54001686d7bfe4a",allow_legacy_without_fingerprint:true,decoders:&[SchemaDecoder{schema_version:1,layout_fingerprint:"aba7ff6315bc63d3c054644b5da67b3d125e2bcffeded499d54001686d7bfe4a",allow_legacy_without_fingerprint:true}], max_json_value_bytes: 0, source_query: "SELECT [Latitude],[Longitude],[Accurate] FROM [dcs].[GeoLocations]" },
DatasetDescriptor { id: 3, name: "payment_frequency", schema_version: 1, kind: "fixed_map", key_type: "WealthClientsKey", value_type: Some("PaymentFrequencyValue"), key_fields:&[FieldDescriptor{name:"account_number",field_type:"i64",encoding:"i64_le",nullable:false,offset:0,encoded_bytes:8}],value_fields:&[FieldDescriptor{name:"profile",field_type:"i32",encoding:"i32_le",nullable:false,offset:0,encoded_bytes:4},FieldDescriptor{name:"nid",field_type:"i64",encoding:"i64_le",nullable:false,offset:4,encoded_bytes:8},FieldDescriptor{name:"exception_code",field_type:"i32",encoding:"i32_le",nullable:false,offset:12,encoded_bytes:4},FieldDescriptor{name:"payments_in_window",field_type:"i32",encoding:"i32_le",nullable:false,offset:16,encoded_bytes:4},FieldDescriptor{name:"session_guid",field_type:"uuid",encoding:"uuid_rfc_network_bytes_v1",nullable:false,offset:20,encoded_bytes:16}],operations:&[LookupActionDescriptor{action:"exists",wire_name:"payment_frequency_exists"},LookupActionDescriptor{action:"fetch",wire_name:"payment_frequency_fetch"}],snapshot_kind: 2, key_encoding: 1, value_encoding: 1, key_stride: 8, value_stride: 36,layout_fingerprint:"28fe269ccfe8171ce6e24cec730894965780186ba5886ef1e4c0fa07dee64cda",allow_legacy_without_fingerprint:true,decoders:&[SchemaDecoder{schema_version:1,layout_fingerprint:"28fe269ccfe8171ce6e24cec730894965780186ba5886ef1e4c0fa07dee64cda",allow_legacy_without_fingerprint:true}], max_json_value_bytes: 167, source_query: "SELECT [AccountNumber],[Profile],[Nid],[ExceptionCode],[PaymentsInWindow],[SessionGuid] FROM [dcs].[PaymentFrequency]" },
];
pub fn dataset_index(id: u32) -> Option<usize> { match id {
1 => Some(0),
2 => Some(1),
3 => Some(2),
_ => None } }
pub fn dataset(id: u32) -> Option<&'static DatasetDescriptor> { dataset_index(id).map(|index| &DATASETS[index]) }
pub fn decoder(id:u32,version:u32)->Option<&'static SchemaDecoder>{dataset(id)?.decoders.iter().find(|d|d.schema_version==version)}
#[derive(Debug,Clone,PartialEq,serde::Serialize,serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WealthClientsKey {
pub account_number:i64,
}
impl FixedRecord for WealthClientsKey { const SIZE:usize=8; fn write_to(&self,bytes:&mut Vec<u8>) {
bytes.extend_from_slice(&self.account_number.to_le_bytes());
} fn decode(bytes:&[u8])->Result<Self,String>{if bytes.len()!=Self::SIZE{return Err("invalid encoded record length".into());}Ok(Self{
account_number:i64::from_le_bytes(bytes[0..8].try_into().unwrap()),
})}}
#[derive(Debug,Clone,PartialEq,serde::Serialize,serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GeoLocationKey {
pub latitude:f64,
pub longitude:f64,
pub accurate:bool,
}
impl FixedRecord for GeoLocationKey { const SIZE:usize=17; fn write_to(&self,bytes:&mut Vec<u8>) {
bytes.extend_from_slice(&self.latitude.to_le_bytes());
bytes.extend_from_slice(&self.longitude.to_le_bytes());
bytes.push(u8::from(self.accurate));
} fn decode(bytes:&[u8])->Result<Self,String>{if bytes.len()!=Self::SIZE{return Err("invalid encoded record length".into());}Ok(Self{
latitude:f64::from_le_bytes(bytes[0..8].try_into().unwrap()),
longitude:f64::from_le_bytes(bytes[8..16].try_into().unwrap()),
accurate:match bytes[16]{0=>false,1=>true,_=>return Err("invalid boolean".into())},
})}}
#[derive(Debug,Clone,PartialEq,serde::Serialize,serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PaymentFrequencyValue {
pub profile:i32,
pub nid:i64,
pub exception_code:i32,
pub payments_in_window:i32,
pub session_guid:uuid::Uuid,
}
impl FixedRecord for PaymentFrequencyValue { const SIZE:usize=36; fn write_to(&self,bytes:&mut Vec<u8>) {
bytes.extend_from_slice(&self.profile.to_le_bytes());
bytes.extend_from_slice(&self.nid.to_le_bytes());
bytes.extend_from_slice(&self.exception_code.to_le_bytes());
bytes.extend_from_slice(&self.payments_in_window.to_le_bytes());
bytes.extend_from_slice(self.session_guid.as_bytes());
} fn decode(bytes:&[u8])->Result<Self,String>{if bytes.len()!=Self::SIZE{return Err("invalid encoded record length".into());}Ok(Self{
profile:i32::from_le_bytes(bytes[0..4].try_into().unwrap()),
nid:i64::from_le_bytes(bytes[4..12].try_into().unwrap()),
exception_code:i32::from_le_bytes(bytes[12..16].try_into().unwrap()),
payments_in_window:i32::from_le_bytes(bytes[16..20].try_into().unwrap()),
session_guid:uuid::Uuid::from_bytes(bytes[20..36].try_into().unwrap()),
})}}
#[derive(Debug,Clone,serde::Serialize)]
#[serde(untagged)]
pub enum FixedValue {
PaymentFrequencyValue(PaymentFrequencyValue),
}
impl FixedValue { pub fn encoded_size(&self)->usize { match self {
Self::PaymentFrequencyValue(_)=>PaymentFrequencyValue::SIZE,
} } pub fn encode(&self)->Vec<u8> { let mut bytes=Vec::with_capacity(self.encoded_size()); self.write_to(&mut bytes); bytes } pub fn write_to(&self,bytes:&mut Vec<u8>) { match self {
Self::PaymentFrequencyValue(value)=>value.write_to(bytes),
} } pub fn validate(&self)->Result<(),String> { match self {
Self::PaymentFrequencyValue(value)=>{
let _=value;
Ok(()) },
} } }
pub fn value_matches(dataset:u32,value:&FixedValue)->bool { matches!((dataset,value),(3,FixedValue::PaymentFrequencyValue(_))) }
pub fn decode_fixed_value(dataset:u32,bytes:&[u8])->Result<FixedValue,String> { let value=match dataset {
3=>FixedValue::PaymentFrequencyValue(PaymentFrequencyValue::decode(bytes)?),
_=>return Err("dataset has no value decoder".into()) }; value.validate()?; Ok(value) }
pub fn parse_fixed_value(dataset:u32,value:serde_json::Value)->Result<FixedValue,String> { let value=match dataset {
3=>FixedValue::PaymentFrequencyValue(serde_json::from_value::<PaymentFrequencyValue>(value).map_err(|_|"invalid dataset value record")?),
_=>return Err("dataset has no value decoder".into()) }; value.validate()?; Ok(value) }
pub fn decode_source_row<'de,D:serde::Deserializer<'de>>(dataset:u32,deserializer:D)->Result<(i64,FixedValue),D::Error> { match dataset {
3=>{ #[derive(serde::Deserialize)] #[serde(deny_unknown_fields)] struct __DcsSourceRow3 { #[serde(rename="account_number")] key:i64,value:PaymentFrequencyValue } let row:__DcsSourceRow3=serde::Deserialize::deserialize(deserializer)?; Ok((row.key,FixedValue::PaymentFrequencyValue(row.value))) },
_=>Err(serde::de::Error::custom("dataset has no source decoder")) } }
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(tag = "operation", deny_unknown_fields)]
pub enum LookupOperation {
#[serde(rename = "wealth_clients_exists")] WealthClientsExists {
account_number: i64,
},
#[serde(rename = "geo_locations_exists")] GeoLocationsExists {
latitude: f64,
longitude: f64,
accurate: bool,
},
#[serde(rename = "geo_locations_is_close_to")] GeoLocationsIsCloseTo {
latitude: f64,
longitude: f64,
distance_metres: f64,
},
#[serde(rename = "payment_frequency_exists")] PaymentFrequencyExists {
account_number: i64,
},
#[serde(rename = "payment_frequency_fetch")] PaymentFrequencyFetch {
account_number: i64,
},
}
impl LookupOperation { pub fn dataset_id(&self) -> u32 { match self {
Self::WealthClientsExists { .. } => 1,
Self::GeoLocationsExists { .. } => 2,
Self::GeoLocationsIsCloseTo { .. } => 2,
Self::PaymentFrequencyExists { .. } => 3,
Self::PaymentFrequencyFetch { .. } => 3,
} }
pub fn returns_value(&self)->bool { match self {
Self::WealthClientsExists{..}=>false,
Self::GeoLocationsExists{..}=>false,
Self::GeoLocationsIsCloseTo{..}=>false,
Self::PaymentFrequencyExists{..}=>false,
Self::PaymentFrequencyFetch{..}=>true,
} }
pub fn key(&self) -> OperationKey<'_> { match self {
Self::WealthClientsExists { account_number } => OperationKey::Int64 { value: *account_number, fetch: false },
Self::GeoLocationsExists { latitude, longitude, accurate } => OperationKey::Geo { latitude: *latitude, longitude: *longitude, accurate: *accurate },
Self::GeoLocationsIsCloseTo { latitude, longitude, distance_metres } => OperationKey::Radius { latitude: *latitude, longitude: *longitude, distance_metres: *distance_metres },
Self::PaymentFrequencyExists { account_number } => OperationKey::Int64 { value: *account_number, fetch: false },
Self::PaymentFrequencyFetch { account_number } => OperationKey::Int64 { value: *account_number, fetch: true },
} }
pub fn decode_binary(dataset: u32, opcode: u8, bytes: &[u8]) -> Option<Self> { match (dataset, opcode) {
(1, 1) if bytes.len() == 8 => Some(Self::WealthClientsExists {
account_number: i64::from_le_bytes(bytes[0..8].try_into().ok()?),
}),
(2, 1) if bytes.len() == 17 => Some(Self::GeoLocationsExists {
latitude: f64::from_le_bytes(bytes[0..8].try_into().ok()?),
longitude: f64::from_le_bytes(bytes[8..16].try_into().ok()?),
accurate: match bytes[16] { 0 => false, 1 => true, _ => return None },
}),
(2, 3) if bytes.len() == 24 => Some(Self::GeoLocationsIsCloseTo {
latitude: f64::from_le_bytes(bytes[0..8].try_into().ok()?),
longitude: f64::from_le_bytes(bytes[8..16].try_into().ok()?),
distance_metres: f64::from_le_bytes(bytes[16..24].try_into().ok()?),
}),
(3, 1) if bytes.len() == 8 => Some(Self::PaymentFrequencyExists {
account_number: i64::from_le_bytes(bytes[0..8].try_into().ok()?),
}),
(3, 2) if bytes.len() == 8 => Some(Self::PaymentFrequencyFetch {
account_number: i64::from_le_bytes(bytes[0..8].try_into().ok()?),
}),
_ => None } } }
#[derive(Debug, Clone, Copy)] pub enum OperationKey<'a> { Int64 { value: i64, fetch: bool },Guid {value:uuid::Uuid},String {value:&'a str}, Geo { latitude: f64, longitude: f64, accurate: bool }, Radius { latitude: f64, longitude: f64, distance_metres: f64 } }
