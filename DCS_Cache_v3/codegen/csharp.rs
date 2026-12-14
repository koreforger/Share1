use super::*;

pub(super) fn pascal(name: &str) -> String {
    name.split('_')
        .map(|s| {
            let mut chars = s.chars();
            chars
                .next()
                .map(|c| c.to_ascii_uppercase().to_string() + chars.as_str())
                .unwrap_or_default()
        })
        .collect()
}
pub(super) fn cs_type(ty: &str) -> &'static str {
    match ty {
        "i64" => "long",
        "i32" => "int",
        "u32" => "uint",
        "f64" => "double",
        "bool" => "bool",
        "uuid" => "Guid",
        "string" => "string",
        _ => unreachable!(),
    }
}
fn parameter_name(name: &str) -> String {
    let mut name = pascal(name);
    if !name.is_empty() {
        name[0..1].make_ascii_lowercase();
    }
    format!("@{name}")
}
fn valid_member_name(name: &str) -> bool {
    name.as_bytes()
        .first()
        .is_some_and(|c| c.is_ascii_alphabetic() || *c == b'_')
}
fn parameters(fields: &[Field]) -> String {
    fields
        .iter()
        .map(|f| format!("{} {}", cs_type(&f.ty), parameter_name(&f.name)))
        .collect::<Vec<_>>()
        .join(", ")
}
fn arguments(fields: &[Field]) -> String {
    fields
        .iter()
        .map(|f| parameter_name(&f.name))
        .collect::<Vec<_>>()
        .join(", ")
}

pub(super) fn validate_names(c: &Contract) -> Result<(), String> {
    let mut names: HashSet<String> = [
        "LookupOperation",
        "DatasetDescriptor",
        "DatasetContracts",
        "DcsCacheClient",
        "LookupBatch",
        "DatasetServiceBindings",
        "string",
        "object",
        "bool",
        "byte",
        "sbyte",
        "short",
        "ushort",
        "int",
        "uint",
        "long",
        "ulong",
        "float",
        "double",
        "decimal",
        "char",
        "void",
        "namespace",
        "class",
        "interface",
        "record",
        "struct",
        "enum",
        "public",
        "private",
        "protected",
        "internal",
        "abstract",
        "sealed",
        "static",
        "event",
        "delegate",
        "new",
        "base",
        "this",
        "operator",
        "implicit",
        "explicit",
        "checked",
        "unchecked",
        "null",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    let mut dataset_properties = HashSet::new();
    for reserved in [
        "Guid",
        "Span",
        "ReadOnlySpan",
        "Task",
        "CancellationToken",
        "JsonSerializerOptions",
        "JsonElement",
        "BinaryPrimitives",
        "Array",
        "IReadOnlyList",
        "Type",
        "Func",
        "DcsProtocolException",
        "DcsLookupException",
        "DcsSnapshotCorruptException",
        "LookupWireResult",
        "LookupOutcome",
        "LookupHandle",
        "MappedSnapshot",
        "DatasetValueCodecs",
        "StringKeys",
        "SchemaDecoder",
    ] {
        names.insert(reserved.into());
    }
    for d in &c.datasets {
        let name = pascal(&d.name);
        if !valid_member_name(&name)
            || !dataset_properties.insert(name.clone())
            || [
                "CreateBatch",
                "Dispose",
                "GetDiagnostics",
                "LatestKnownGeneration",
                "InitializeDatasets",
            ]
            .contains(&name.as_str())
        {
            return Err("C# dataset property name collision".into());
        }
        for ty in [
            format!("I{name}"),
            format!("{name}Client"),
            format!("{name}Batch"),
        ] {
            if !names.insert(ty) {
                return Err("C# generated type name collision".into());
            }
        }
    }
    for op in &c.operations {
        let dataset = c.datasets.iter().find(|d| d.id == op.dataset_id).unwrap();
        if op
            .name
            .strip_prefix(&pascal(&dataset.name))
            .is_none_or(str::is_empty)
        {
            return Err("operation name must start with the PascalCase dataset name".into());
        }
        if !names.insert(format!("{}Operation", op.name)) {
            return Err("C# operation type name collision".into());
        }
        let mut fields = HashSet::new();
        for f in &op.fields {
            let name = pascal(&f.name);
            if !valid_member_name(&name)
                || !fields.insert(name.clone())
                || [
                    "DatasetId",
                    "ReturnsValue",
                    "BinaryOpcode",
                    "BinaryKeySize",
                    "WriteBinaryKey",
                    "TryGetInt64Key",
                    "TryGetGuidKey",
                    "TryGetStringKey",
                    "MatchSpatial",
                    "KeyError",
                    "EqualityContract",
                    "Equals",
                    "GetHashCode",
                    "ToString",
                    "PrintMembers",
                    "Deconstruct",
                ]
                .contains(&name.as_str())
            {
                return Err("C# operation field name collision".into());
            }
        }
    }
    for r in &c.records {
        if !names.insert(r.name.clone()) {
            return Err("duplicate C# type".into());
        }
        let mut fields = HashSet::new();
        for f in &r.fields {
            let p = pascal(&f.name);
            if !valid_member_name(&p)
                || !fields.insert(p.clone())
                || [
                    "Encode",
                    "Decode",
                    "EncodedSize",
                    "EqualityContract",
                    "Equals",
                    "GetHashCode",
                    "ToString",
                    "PrintMembers",
                    "Deconstruct",
                    r.name.as_str(),
                ]
                .contains(&p.as_str())
            {
                return Err("C# field name collision".into());
            }
        }
    }
    Ok(())
}

#[allow(dead_code)] // Also compiled by the Rust-only build script.
pub fn generate_csharp(source: &str) -> Result<String, String> {
    // Reuse all language-neutral contract validation before generating C#.
    super::generate(source)?;
    let c: Contract = serde_json::from_str(source).map_err(|e| e.to_string())?;
    let mut out = String::from(
        "// <auto-generated />\n#nullable enable\nusing System.Buffers.Binary;\nusing System.Text.Json;\nusing System.Text.Json.Serialization;\nnamespace Dcs.MemLib;\n",
    );
    if c.records.iter().flat_map(|r| &r.fields).any(|f| f.nullable) {
        out.push_str("internal static class __DcsNullable { internal static bool IsNull(ReadOnlySpan<byte> bytes){if(bytes[0]==1)return false;if(bytes[0]!=0)throw new DcsSnapshotCorruptException(\"Invalid null marker.\");for(var i=1;i<bytes.Length;i++)if(bytes[i]!=0)throw new DcsSnapshotCorruptException(\"Noncanonical null payload.\");return true;} }\n");
    }
    for record in &c.records {
        super::records::csharp_record(record, &mut out)?;
    }
    out.push_str("[JsonPolymorphic(TypeDiscriminatorPropertyName = \"operation\")]\n");
    for op in &c.operations {
        writeln!(
            out,
            "[JsonDerivedType(typeof({}Operation), {:?})]",
            op.name, op.wire_name
        )
        .unwrap();
    }
    out.push_str("public abstract record LookupOperation { [JsonIgnore] public abstract uint DatasetId { get; } [JsonIgnore] public abstract bool ReturnsValue { get; } internal virtual string? KeyError => null; internal virtual byte BinaryOpcode => throw new DcsProtocolException(\"Unsupported binary operation.\"); internal virtual int BinaryKeySize => throw new DcsProtocolException(\"Unsupported binary operation.\"); internal virtual void WriteBinaryKey(Span<byte> bytes) => throw new DcsProtocolException(\"Unsupported binary operation.\"); internal virtual bool TryGetInt64Key(out long key) { key=0; return false; } internal virtual bool TryGetGuidKey(out Guid key) { key=default; return false; } internal virtual bool TryGetStringKey(out string key) { key=string.Empty; return false; } internal virtual bool MatchSpatial(MappedSnapshot snapshot) => throw new DcsLookupException(\"Unsupported spatial operation.\"); }\n");
    for op in &c.operations {
        let dataset = c.datasets.iter().find(|d| d.id == op.dataset_id).unwrap();
        if dataset.kind == "string_set" {
            let f = &op.fields[0];
            let name = pascal(&f.name);
            writeln!(out,"public sealed record {}Operation:LookupOperation {{ private string __dcsKey=null!; [JsonRequired,JsonPropertyName({:?})] public string {name} {{get=>__dcsKey;init=>__dcsKey=StringKeys.Normalize(value);}} [JsonConstructor] public {}Operation(string {name}){{this.{name}={name};}} [JsonIgnore] public override uint DatasetId=>{}; [JsonIgnore] public override bool ReturnsValue=>false; internal override byte BinaryOpcode=>1; internal override int BinaryKeySize=>StringKeys.Utf8.GetByteCount({name}); internal override void WriteBinaryKey(Span<byte> bytes){{if(bytes.Length!=BinaryKeySize)throw new DcsProtocolException(\"Invalid string key buffer.\");StringKeys.Utf8.GetBytes({name},bytes);}} internal override bool TryGetStringKey(out string key){{key={name};return true;}} }}",op.name,f.name,op.name,op.dataset_id).unwrap();
            continue;
        }
        let fetch = op.name.ends_with("Fetch");
        if fetch && dataset.value.is_none() {
            return Err("Fetch operation requires a value record".into());
        }
        writeln!(out, "public sealed record {}Operation(", op.name).unwrap();
        for (i, f) in op.fields.iter().enumerate() {
            writeln!(
                out,
                "    [property: JsonRequired, JsonPropertyName({:?})] {} {}{}",
                f.name,
                cs_type(&f.ty),
                pascal(&f.name),
                if i + 1 == op.fields.len() {
                    ") : LookupOperation"
                } else {
                    ","
                }
            )
            .unwrap();
        }
        writeln!(out, "{{ [JsonIgnore] public override uint DatasetId => {}; [JsonIgnore] public override bool ReturnsValue => {};", op.dataset_id, fetch).unwrap();
        let action = opcode(op)?;
        let size: usize = op.fields.iter().map(|f| field_type(&f.ty).unwrap().1).sum();
        writeln!(out, "    internal override byte BinaryOpcode => {action};\n    internal override int BinaryKeySize => {size};\n    internal override void WriteBinaryKey(Span<byte> bytes)\n    {{\n        if(bytes.Length != {size}) throw new DcsProtocolException(\"Invalid binary key buffer.\");").unwrap();
        let mut offset = 0;
        for f in &op.fields {
            let p = pascal(&f.name);
            let len = field_type(&f.ty)?.1;
            let span = format!("bytes.Slice({offset}, {len})");
            let line = match f.ty.as_str() {
                "bool" => format!("bytes[{offset}] = {p} ? (byte)1 : (byte)0;"),
                "uuid" => format!("{p}.TryWriteBytes({span}, bigEndian: true, out _);"),
                "i64" => format!("BinaryPrimitives.WriteInt64LittleEndian({span}, {p});"),
                "i32" => format!("BinaryPrimitives.WriteInt32LittleEndian({span}, {p});"),
                "u32" => format!("BinaryPrimitives.WriteUInt32LittleEndian({span}, {p});"),
                "f64" => format!("BinaryPrimitives.WriteDoubleLittleEndian({span}, {p});"),
                _ => unreachable!(),
            };
            writeln!(out, "        {line}").unwrap();
            offset += len;
        }
        out.push_str("    }\n");
        if dataset.kind == "guid_set" {
            writeln!(
                out,
                "    internal override bool TryGetGuidKey(out Guid key){{key={};return true;}}",
                pascal(&op.fields[0].name)
            )
            .unwrap();
        } else if dataset.kind != "spatial_set" {
            writeln!(out, "    internal override bool TryGetInt64Key(out long key) {{ key={}; return true; }}", pascal(&op.fields[0].name)).unwrap();
        } else if action == 3 {
            out.push_str("    internal override string? KeyError => MappedSnapshot.CoordinateError(Latitude, Longitude) ?? (!double.IsFinite(DistanceMetres) || DistanceMetres<0 ? \"Distance must be nonnegative and finite.\" : null);\n");
            out.push_str("    internal override bool MatchSpatial(MappedSnapshot snapshot) => snapshot.Close(Latitude, Longitude, DistanceMetres);\n");
        } else {
            out.push_str("    internal override string? KeyError => MappedSnapshot.CoordinateError(Latitude, Longitude);\n");
            out.push_str("    internal override bool MatchSpatial(MappedSnapshot snapshot) => snapshot.GeoExists(Latitude, Longitude, Accurate);\n");
        }
        out.push_str("}\n");
    }
    out.push_str("public sealed record SchemaDecoder(uint SchemaVersion,string LayoutFingerprint,bool AllowLegacyWithoutFingerprint);\npublic sealed record DatasetDescriptor(uint Id, string Name, uint SchemaVersion, string Kind, byte SnapshotKind, byte KeyEncoding, byte ValueEncoding, uint KeyStride, uint ValueStride,string LayoutFingerprint,bool AllowLegacyWithoutFingerprint,IReadOnlyList<SchemaDecoder> Decoders) { public uint PreferredWireSchema=>Decoders[0].SchemaVersion; public SchemaDecoder? Decoder(uint schema) {for(var i=0;i<Decoders.Count;i++)if(Decoders[i].SchemaVersion==schema)return Decoders[i];return null;} }\npublic static class DatasetContracts\n{\n");
    writeln!(out, "    public const int Count = {};", c.datasets.len()).unwrap();
    writeln!(
        out,
        "    public const string MetadataJson={};",
        serde_json::to_string(&super::schema::metadata(&c)).unwrap()
    )
    .unwrap();
    out.push_str("    public static int IndexOf(uint id) => id switch {\n");
    for (index, d) in c.datasets.iter().enumerate() {
        writeln!(out, "        {} => {index},", d.id).unwrap();
    }
    out.push_str("        _ => -1 };\n    internal static int RequireIndex(uint id) { var index=IndexOf(id); return index<0 ? throw new ArgumentOutOfRangeException(nameof(id)) : index; }\n    public static DatasetDescriptor? Find(uint id) { var index=IndexOf(id); return index<0 ? null : All[index]; }\n    public static IReadOnlyList<DatasetDescriptor> All { get; } = Array.AsReadOnly(new DatasetDescriptor[]\n    {\n");
    for d in &c.datasets {
        let (kind, key_encoding, value_encoding, key_stride, value_stride) = layout(&c, d);
        let metadata = super::schema::dataset(&c, d);
        let fingerprint = metadata["layout_fingerprint"].as_str().unwrap();
        let legacy = super::schema::legacy_without_fingerprint(&c, d);
        let decoders = super::schema::decoders(&c, d)
            .into_iter()
            .map(|(version, hash, legacy)| {
                format!("new SchemaDecoder({version},{hash:?},{legacy})")
            })
            .collect::<Vec<_>>()
            .join(",");
        writeln!(
            out,
            "        new({}, {:?}, {}, {:?}, {kind}, {key_encoding}, {value_encoding}, {key_stride}, {value_stride},{fingerprint:?},{legacy},Array.AsReadOnly(new SchemaDecoder[]{{{decoders}}})),",
            d.id, d.name, d.schema_version, d.kind
        )
        .unwrap();
    }
    out.push_str("    });\n}\n");
    out.push_str("internal static class DatasetValueCodecs\n{\n    internal static object DecodeBinary(uint dataset, ReadOnlySpan<byte> bytes) { ValidateBinary(dataset, bytes); return dataset switch {\n");
    for d in c.datasets.iter().filter(|d| d.value.is_some()) {
        writeln!(
            out,
            "        {} => {}.Decode(bytes),",
            d.id,
            d.value.as_ref().unwrap()
        )
        .unwrap();
    }
    out.push_str("        _ => throw new DcsProtocolException(\"Dataset has no supported value decoder.\") }; }\n    internal static void ValidateBinary(uint dataset, ReadOnlySpan<byte> bytes)\n    {\n        switch(dataset) {\n");
    for d in c.datasets.iter().filter(|d| d.value.is_some()) {
        let record = c
            .records
            .iter()
            .find(|r| Some(&r.name) == d.value.as_ref())
            .unwrap();
        writeln!(out,"        case {}:\n            if(bytes.Length!={}.EncodedSize) throw new DcsSnapshotCorruptException(\"Invalid value record length.\");",d.id,record.name).unwrap();
        let mut offset = 0;
        for f in &record.fields {
            let len = field_type(&f.ty)?.1;
            if f.nullable {
                writeln!(
                    out,
                    "            if(!__DcsNullable.IsNull(bytes.Slice({offset},{}))) {{",
                    len + 1
                )
                .unwrap();
                offset += 1;
            }
            if f.ty == "bool" {
                writeln!(out,"            if(bytes[{offset}]>1) throw new DcsSnapshotCorruptException(\"Invalid value Boolean.\");").unwrap();
            }
            if f.ty == "f64" {
                writeln!(out,"            if(!double.IsFinite(BinaryPrimitives.ReadDoubleLittleEndian(bytes.Slice({offset},8)))) throw new DcsSnapshotCorruptException(\"Nonfinite value field.\");").unwrap();
            }
            if f.nullable {
                out.push_str("}\n");
            }
            offset += len;
        }
        out.push_str("            return;\n");
    }
    out.push_str("        default: throw new DcsSnapshotCorruptException(\"Dataset has no supported value decoder.\"); }\n    }\n    internal static object DecodeJson(uint dataset, JsonElement value, JsonSerializerOptions options)\n    {\n        try { return dataset switch {\n");
    for d in c.datasets.iter().filter(|d| d.value.is_some()) {
        writeln!(out,"            {} => value.Deserialize<{}>(options) ?? throw new DcsProtocolException(\"Missing value record.\"),",d.id,d.value.as_ref().unwrap()).unwrap();
    }
    out.push_str("            _ => throw new DcsProtocolException(\"Dataset has no supported value decoder.\") }; }\n        catch(JsonException error) { throw new DcsProtocolException(\"Invalid dataset value record.\", error); }\n    }\n    internal static bool Matches(uint dataset, object value) => dataset switch {\n");
    for d in c.datasets.iter().filter(|d| d.value.is_some()) {
        let record = c
            .records
            .iter()
            .find(|r| Some(&r.name) == d.value.as_ref())
            .unwrap();
        let floats = record
            .fields
            .iter()
            .filter(|f| f.ty == "f64")
            .map(|f| {
                if f.nullable {
                    format!(
                        "(!typed.{0}.HasValue||double.IsFinite(typed.{0}.Value))",
                        pascal(&f.name)
                    )
                } else {
                    format!("double.IsFinite(typed.{})", pascal(&f.name))
                }
            })
            .collect::<Vec<_>>();
        let guard = if floats.is_empty() {
            String::new()
        } else {
            format!(" typed && {}", floats.join(" && "))
        };
        writeln!(
            out,
            "        {} => value is {}{guard},",
            d.id,
            d.value.as_ref().unwrap()
        )
        .unwrap();
    }
    out.push_str("        _ => false };\n}\n");
    for owner in ["DcsCacheClient", "LookupBatch"] {
        writeln!(out, "public sealed partial class {owner}\n{{").unwrap();
        for d in &c.datasets {
            let name = pascal(&d.name);
            let suffix = if owner == "DcsCacheClient" {
                "Client"
            } else {
                "Batch"
            };
            writeln!(
                out,
                "    public {name}{suffix} {name} {{ get; private set; }} = null!;"
            )
            .unwrap();
        }
        out.push_str("    private void InitializeDatasets()\n    {\n");
        for d in &c.datasets {
            writeln!(out, "        {} = new(this);", pascal(&d.name)).unwrap();
        }
        out.push_str("    }\n}\n");
    }
    for d in &c.datasets {
        let name = pascal(&d.name);
        writeln!(out, "public interface I{name}\n{{").unwrap();
        for op in c.operations.iter().filter(|op| op.dataset_id == d.id) {
            let method = op
                .name
                .strip_prefix(&name)
                .ok_or("operation must start with dataset name")?;
            let value = if op.name.ends_with("Fetch") {
                format!("{}?", d.value.as_ref().unwrap())
            } else {
                "bool".into()
            };
            let params = parameters(&op.fields);
            writeln!(out,"    {value} {method}({params});\n    Task<{value}> {method}Async({params}, CancellationToken cancellationToken = default);\n    Task<LookupOutcome<{value}>> {method}DetailedAsync({params}, CancellationToken cancellationToken = default);").unwrap();
        }
        out.push_str("}\n");
        for batch in [false, true] {
            let suffix = if batch { "Batch" } else { "Client" };
            let owner = if batch {
                "LookupBatch"
            } else {
                "DcsCacheClient"
            };
            let implements = if batch {
                String::new()
            } else {
                format!(" : I{name}")
            };
            writeln!(out, "public sealed class {name}{suffix}{implements}\n{{\n    private readonly {owner} _owner;\n    internal {name}{suffix}({owner} owner) => _owner = owner;").unwrap();
            for op in c.operations.iter().filter(|op| op.dataset_id == d.id) {
                let method = op.name.strip_prefix(&name).ok_or_else(|| {
                    format!("operation {} must start with dataset name {name}", op.name)
                })?;
                if method.is_empty() {
                    return Err("empty generated method name".into());
                }
                let fetch = op.name.ends_with("Fetch");
                let value = if fetch {
                    format!("{}?", d.value.as_ref().unwrap())
                } else {
                    "bool".into()
                };
                let args = arguments(&op.fields);
                let params = parameters(&op.fields);
                let convert = if fetch {
                    format!("static r => r.ValueAs<{}>()", d.value.as_ref().unwrap())
                } else {
                    "static r => r.Status == LookupStatus.Found".to_owned()
                };
                if batch {
                    writeln!(out, "    public LookupHandle<{value}> {method}({params}) => _owner.Add(new {}Operation({args}), {convert});", op.name).unwrap();
                } else {
                    if method == "Exists"
                        && op.fields.len() == 1
                        && matches!(op.fields[0].ty.as_str(), "i64" | "uuid" | "string")
                    {
                        writeln!(
                            out,
                            "    public bool Exists({params}) => _owner.ExistsLocal({}, {args});",
                            d.id
                        )
                        .unwrap();
                    } else if fetch {
                        writeln!(out, "    public {value} {method}({params}) => _owner.FetchLocal<{}>({}, {args});",d.value.as_ref().unwrap(), d.id).unwrap();
                    } else {
                        writeln!(out, "    public {value} {method}({params}) => _owner.ExecuteLocal(new {}Operation({args}), {convert}).Value;", op.name).unwrap();
                    }
                    writeln!(out, "    public Task<LookupOutcome<{value}>> {method}DetailedAsync({params}, CancellationToken cancellationToken = default) => _owner.ExecuteAsync(new {}Operation({args}), {convert}, cancellationToken);", op.name).unwrap();
                    writeln!(out, "    public async Task<{value}> {method}Async({params}, CancellationToken cancellationToken = default) => (await {method}DetailedAsync({args}, cancellationToken).ConfigureAwait(false)).Value;").unwrap();
                }
            }
            out.push_str("}\n");
        }
    }
    out.push_str("public static class DatasetServiceBindings { public static IReadOnlyList<(Type ServiceType, Func<DcsCacheClient, object> Resolve)> All { get; } = Array.AsReadOnly(new (Type, Func<DcsCacheClient,object>)[] {\n");
    for d in &c.datasets {
        let name = pascal(&d.name);
        writeln!(
            out,
            "    (typeof(I{name}), static client => client.{name}),"
        )
        .unwrap();
    }
    out.push_str("}); }\n");
    Ok(out)
}
