use super::*;

pub(super) fn rust_record(record: &Record, out: &mut String) -> Result<(), String> {
    if record.fields.iter().any(|f| f.ty == "string") {
        if record.fields.len() != 1 || record.fields[0].nullable {
            return Err("string records must contain one required key".into());
        }
        writeln!(out,"#[derive(Debug,Clone,PartialEq,serde::Serialize,serde::Deserialize)] #[serde(deny_unknown_fields)] pub struct {} {{ #[serde(deserialize_with=\"crate::string_key::deserialize\")] pub {}:String }}",record.name,record.fields[0].name).unwrap();
        return Ok(());
    }
    writeln!(out,"#[derive(Debug,Clone,PartialEq,serde::Serialize,serde::Deserialize)]\n#[serde(deny_unknown_fields)]\npub struct {} {{",record.name).unwrap();
    for field in &record.fields {
        let ty = field_type(&field.ty)?.0;
        if field.nullable {
            writeln!(
                out,
                "#[serde(deserialize_with=\"__dcs_required_nullable\")] pub {}:Option<{ty}>,",
                field.name
            )
            .unwrap();
        } else {
            writeln!(out, "pub {}:{ty},", field.name).unwrap();
        }
    }
    writeln!(out,"}}\nimpl FixedRecord for {} {{ const SIZE:usize={}; fn write_to(&self,bytes:&mut Vec<u8>) {{",record.name,record_size(record)).unwrap();
    for field in &record.fields {
        let len = field_type(&field.ty)?.1;
        let expression = if field.nullable {
            "value".to_owned()
        } else {
            format!("self.{}", field.name)
        };
        if field.nullable {
            writeln!(
                out,
                "if let Some(value)=&self.{} {{bytes.push(1);",
                field.name
            )
            .unwrap();
        }
        match field.ty.as_str() {
            "bool" => writeln!(
                out,
                "bytes.push(u8::from({}{expression}));",
                if field.nullable { "*" } else { "" }
            )
            .unwrap(),
            "uuid" => writeln!(out, "bytes.extend_from_slice({expression}.as_bytes());").unwrap(),
            _ => writeln!(out, "bytes.extend_from_slice(&{expression}.to_le_bytes());").unwrap(),
        }
        if field.nullable {
            writeln!(out, "}}else{{bytes.extend_from_slice(&[0;{}]);}}", len + 1).unwrap();
        }
    }
    out.push_str("} fn decode(bytes:&[u8])->Result<Self,String>{if bytes.len()!=Self::SIZE{return Err(\"invalid encoded record length\".into());}Ok(Self{\n");
    let mut offset = 0;
    for field in &record.fields {
        let (ty, len) = field_type(&field.ty)?;
        let start = offset + usize::from(field.nullable);
        let end = start + len;
        let expression = match field.ty.as_str() {
            "bool" => format!(
                "match bytes[{start}]{{0=>false,1=>true,_=>return Err(\"invalid boolean\".into())}}"
            ),
            "uuid" => format!("uuid::Uuid::from_bytes(bytes[{start}..{end}].try_into().unwrap())"),
            _ => format!("{ty}::from_le_bytes(bytes[{start}..{end}].try_into().unwrap())"),
        };
        let expression = if field.nullable {
            format!(
                "match bytes[{offset}]{{0=>{{if bytes[{start}..{end}].iter().any(|b|*b!=0){{return Err(\"noncanonical null payload\".into());}}None}},1=>Some({expression}),_=>return Err(\"invalid null marker\".into())}}"
            )
        } else {
            expression
        };
        writeln!(out, "{}:{expression},", field.name).unwrap();
        offset = end;
    }
    out.push_str("})}}\n");
    Ok(())
}

pub(super) fn csharp_record(record: &Record, out: &mut String) -> Result<(), String> {
    if record.fields.iter().any(|f| f.ty == "string") {
        let field = &record.fields[0];
        let name = super::csharp::pascal(&field.name);
        writeln!(
            out,
            "public sealed record {} {{private string __dcsKey=null!; [JsonRequired,JsonPropertyName({:?})] public string {name} {{get=>__dcsKey;init=>__dcsKey=StringKeys.Normalize(value);}} [JsonConstructor] public {}(string {name}){{this.{name}={name};}}}}",
            record.name,
            field.name,
            record.name
        )
        .unwrap();
        return Ok(());
    }
    use super::csharp::{cs_type, pascal};
    writeln!(out, "public sealed record {}(", record.name).unwrap();
    for (i, field) in record.fields.iter().enumerate() {
        writeln!(
            out,
            "[property:JsonRequired,JsonPropertyName({:?})] {}{} {}{}",
            field.name,
            cs_type(&field.ty),
            if field.nullable { "?" } else { "" },
            pascal(&field.name),
            if i + 1 == record.fields.len() {
                ")"
            } else {
                ","
            }
        )
        .unwrap();
    }
    writeln!(out,"{{ public const int EncodedSize={}; public byte[] Encode(){{var bytes=new byte[EncodedSize];",record_size(record)).unwrap();
    let mut offset = 0;
    for field in &record.fields {
        let name = pascal(&field.name);
        let len = field_type(&field.ty)?.1;
        let start = offset + usize::from(field.nullable);
        let span = format!("bytes.AsSpan({start},{len})");
        let value_name = format!("__value{offset}");
        let value = if field.nullable { &value_name } else { &name };
        if field.nullable {
            writeln!(out, "if({name} is {{}} {value_name}){{bytes[{offset}]=1;").unwrap();
        }
        let line = match field.ty.as_str() {
            "bool" => format!("bytes[{start}]={value}?(byte)1:(byte)0;"),
            "uuid" => format!("{value}.TryWriteBytes({span},bigEndian:true,out _);"),
            "i64" => format!("BinaryPrimitives.WriteInt64LittleEndian({span},{value});"),
            "i32" => format!("BinaryPrimitives.WriteInt32LittleEndian({span},{value});"),
            "u32" => format!("BinaryPrimitives.WriteUInt32LittleEndian({span},{value});"),
            "f64" => format!("BinaryPrimitives.WriteDoubleLittleEndian({span},{value});"),
            _ => unreachable!(),
        };
        writeln!(out, "{line}").unwrap();
        if field.nullable {
            out.push_str("}\n");
        }
        offset = start + len;
    }
    writeln!(out,"return bytes;}} public static {} Decode(ReadOnlySpan<byte> bytes){{if(bytes.Length!=EncodedSize)throw new ArgumentException(\"Invalid encoded record length.\");return new(",record.name).unwrap();
    offset = 0;
    for (i, field) in record.fields.iter().enumerate() {
        let len = field_type(&field.ty)?.1;
        let start = offset + usize::from(field.nullable);
        let span = format!("bytes.Slice({start},{len})");
        let expression = match field.ty.as_str() {
            "bool" => format!(
                "bytes[{start}] switch{{0=>false,1=>true,_=>throw new ArgumentException(\"Invalid Boolean byte.\")}}"
            ),
            "uuid" => format!("new Guid({span},bigEndian:true)"),
            "i64" => format!("BinaryPrimitives.ReadInt64LittleEndian({span})"),
            "i32" => format!("BinaryPrimitives.ReadInt32LittleEndian({span})"),
            "u32" => format!("BinaryPrimitives.ReadUInt32LittleEndian({span})"),
            "f64" => format!("BinaryPrimitives.ReadDoubleLittleEndian({span})"),
            _ => unreachable!(),
        };
        let expression = if field.nullable {
            format!(
                "__DcsNullable.IsNull(bytes.Slice({offset},{}))?({}?)null:({expression})",
                len + 1,
                cs_type(&field.ty)
            )
        } else {
            expression
        };
        writeln!(
            out,
            "{expression}{}",
            if i + 1 == record.fields.len() {
                ");}}"
            } else {
                ","
            }
        )
        .unwrap();
        offset = start + len;
    }
    Ok(())
}
