use super::*;
use sha2::{Digest, Sha256};

fn digest(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

// Operator-installed static ownership-chain procedure. No runtime dynamic SQL,
// source DDL, schema-wide EXECUTE grant or runtime registration capability.
#[allow(dead_code)]
pub fn generate_sql_registration(source: &str) -> Result<String, String> {
    generate(source)?;
    let c: Contract = serde_json::from_str(source).map_err(|e| e.to_string())?;
    let mut tables = HashSet::new();
    for d in &c.datasets {
        if !tables.insert(sql_name(&d.name).to_ascii_lowercase()) {
            return Err("SQL source table names collide".into());
        }
        let mut columns = HashSet::new();
        for r in c
            .records
            .iter()
            .filter(|r| r.name == d.key || Some(&r.name) == d.value.as_ref())
        {
            for f in &r.fields {
                if !columns.insert(sql_name(&f.name).to_ascii_lowercase()) {
                    return Err("SQL source column names collide".into());
                }
            }
        }
    }
    let hash = digest(source.as_bytes());
    let definitions = c.datasets.iter().map(|d| {
        let fields = |name: &str| c.records.iter().find(|r| r.name == name).unwrap().fields.iter()
            .map(|f| if f.nullable {serde_json::json!([f.name,f.ty,{"nullable":true,"null_encoding":"tag_u8_zero_payload_v1"}])}else{serde_json::json!([f.name,f.ty])}).collect::<Vec<_>>();
        let definition=|version|digest(serde_json::json!([d.name,version,d.kind,fields(&d.key),d.value.as_ref().map(|v|fields(v))]).to_string().as_bytes());
        let decoders=super::schema::decoders(&c,d).into_iter().map(|(version,hash,_)|serde_json::json!({"schema_version":version,"definition":definition(version),"layout_fingerprint":hash})).collect::<Vec<_>>();
        serde_json::json!({"id":d.id,"name":d.name,"schema_version":d.schema_version,"definition":definition(d.schema_version),"decoders":decoders})
    }).collect::<Vec<_>>();
    let definitions = serde_json::to_string(&definitions).unwrap();
    let mut out = format!(
        "-- DCS contract registration v1; generated, review before applying.\n-- Contract SHA256: {hash}\nSET NOCOUNT ON;SET XACT_ABORT ON;\nIF @@TRANCOUNT=0 THROW 51010,'Registration requires an operator transaction',1;\nDECLARE @LockResult int;EXEC @LockResult=sys.sp_getapplock @Resource=N'dcs-contract-registration',@LockMode='Exclusive',@LockOwner='Transaction',@LockTimeout=15000;\nIF @LockResult<0 THROW 51010,'Contract registration lock unavailable',1;\nDECLARE @Incoming TABLE(DatasetId int PRIMARY KEY,Name nvarchar(128),SchemaVersion int,DefinitionHash char(64),Decoders nvarchar(max));\nINSERT @Incoming SELECT id,name,schema_version,definition,decoders FROM OPENJSON(N'{definitions}') WITH(id int,name nvarchar(128),schema_version int,definition char(64),decoders nvarchar(max) AS JSON);\nIF EXISTS(SELECT 1 FROM dcs.DatasetRegistry r LEFT JOIN @Incoming n ON n.DatasetId=r.DatasetId WHERE n.DatasetId IS NULL OR n.Name<>r.Name OR (n.DefinitionHash<>r.DefinitionHash AND (n.SchemaVersion<=r.SchemaVersion OR NOT EXISTS(SELECT 1 FROM OPENJSON(n.Decoders) WITH(schema_version int,definition char(64)) decoder WHERE decoder.schema_version=r.SchemaVersion AND decoder.definition=r.DefinitionHash))) OR EXISTS(SELECT 1 FROM OPENJSON(r.Decoders) WITH(schema_version int,definition char(64)) old WHERE NOT EXISTS(SELECT 1 FROM OPENJSON(n.Decoders) WITH(schema_version int,definition char(64)) incoming WHERE incoming.schema_version=old.schema_version AND incoming.definition=old.definition))) THROW 51010,'Removing or changing registered datasets requires a coordinated migration',1;\n-- Lock all authority rows before changing the contract/procedure. Old epochs cannot publish.\nIF EXISTS(SELECT 1 FROM dcs.ContractState WITH(UPDLOCK,HOLDLOCK) WHERE Id=1 AND ContractHash<>'{hash}')\n UPDATE dcs.Clusters WITH(UPDLOCK,HOLDLOCK) SET Epoch=Epoch+1,LeaseUntilUtc='19700101',UpdatedUtc=SYSUTCDATETIME();\nUPDATE r SET SchemaVersion=n.SchemaVersion,DefinitionHash=n.DefinitionHash,Decoders=n.Decoders FROM dcs.DatasetRegistry r JOIN @Incoming n ON n.DatasetId=r.DatasetId;\nINSERT dcs.DatasetRegistry(DatasetId,Name,SchemaVersion,DefinitionHash,Decoders) SELECT n.DatasetId,n.Name,n.SchemaVersion,n.DefinitionHash,n.Decoders FROM @Incoming n WHERE NOT EXISTS(SELECT 1 FROM dcs.DatasetRegistry r WHERE r.DatasetId=n.DatasetId);\nINSERT dcs.RefreshIntents(ClusterId,DatasetId) SELECT c.ClusterId,r.DatasetId FROM dcs.Clusters c CROSS JOIN dcs.DatasetRegistry r WHERE NOT EXISTS(SELECT 1 FROM dcs.RefreshIntents i WHERE i.ClusterId=c.ClusterId AND i.DatasetId=r.DatasetId);\nUPDATE dcs.ContractState SET ContractHash='{hash}' WHERE Id=1;\nIF @@ROWCOUNT=0 INSERT dcs.ContractState(Id,ContractHash) VALUES(1,'{hash}');\nGO\nCREATE OR ALTER PROCEDURE dcs.ApplySourceMutation @Dataset int,@Action nvarchar(20),@Payload nvarchar(max) AS\nBEGIN\n SET NOCOUNT ON;SET XACT_ABORT ON;\n IF @@TRANCOUNT=0 THROW 51005,'Mutation requires fenced transaction',1;\n IF @Action NOT IN('create','update','delete') OR ISJSON(@Payload)<>1 THROW 51005,'Invalid mutation',1;\n"
    );
    for d in &c.datasets {
        let key = c.records.iter().find(|r| r.name == d.key).unwrap();
        let value = d
            .value
            .as_ref()
            .map(|name| c.records.iter().find(|r| &r.name == name).unwrap());
        writeln!(out, " IF @Dataset={}\n BEGIN", d.id).unwrap();
        if value.is_none() {
            out.push_str("  IF @Action='update' THROW 51005,'Set does not support update',1;\n");
        }
        let all = key
            .fields
            .iter()
            .map(|f| (f, false))
            .chain(
                value
                    .into_iter()
                    .flat_map(|r| r.fields.iter().map(|f| (f, true))),
            )
            .collect::<Vec<_>>();
        for (index, (field, is_value)) in all.iter().enumerate() {
            let path = format!("$.{}{}", if *is_value { "value." } else { "" }, field.name);
            if field.ty == "string" {
                let chars = [
                    9, 10, 11, 12, 13, 32, 133, 160, 5760, 8192, 8193, 8194, 8195, 8196, 8197,
                    8198, 8199, 8200, 8201, 8202, 8232, 8233, 8239, 8287, 12288,
                ]
                .iter()
                .map(|n| format!("NCHAR({n})"))
                .collect::<Vec<_>>()
                .join("+");
                let id = d.id;
                writeln!(out,"  IF (SELECT COUNT(*) FROM OPENJSON(@Payload) WHERE [key]=N'{}' AND [type]=1)<>1 THROW 51005,'Invalid string key',1;\n  DECLARE @d{id}_text nvarchar(max)=TRIM({chars} FROM JSON_VALUE(@Payload,'{path}') COLLATE Latin1_General_100_BIN2);\n  DECLARE @d{id}_utf8 varbinary(max)=CONVERT(varbinary(max),CONVERT(varchar(max),@d{id}_text COLLATE Latin1_General_100_BIN2_UTF8));\n  IF @d{id}_text IS NULL OR DATALENGTH(@d{id}_utf8) NOT BETWEEN 1 AND 512 OR CONVERT(varbinary(max),@d{id}_text)<>CONVERT(varbinary(max),CONVERT(nvarchar(max),CONVERT(varchar(max),@d{id}_text COLLATE Latin1_General_100_BIN2_UTF8))) THROW 51005,'Invalid UTF-8 string key',1;\n  DECLARE @d{id}_f{index} varbinary(512)=CONVERT(varbinary(max),@d{id}_utf8);",field.name).unwrap();
                continue;
            }
            let ty = match field.ty.as_str() {
                "i64" | "u32" => "bigint",
                "i32" => "int",
                "f64" => "float",
                "bool" => "bit",
                "uuid" => "uniqueidentifier",
                _ => unreachable!(),
            };
            let expression = if field.ty == "bool" {
                format!(
                    "CASE JSON_VALUE(@Payload,'{path}') WHEN 'true' THEN 1 WHEN 'false' THEN 0 ELSE NULL END"
                )
            } else {
                format!("TRY_CONVERT({ty},JSON_VALUE(@Payload,'{path}'))")
            };
            let variable = format!("@d{}_f{index}", d.id);
            let parent = if *is_value { ",'$.value'" } else { "" };
            let json_type = match field.ty.as_str() {
                "uuid" => 1,
                "bool" => 3,
                _ => 2,
            };
            let guard = if *is_value {
                "@Action<>'delete' AND "
            } else {
                ""
            };
            let types = if field.nullable {
                format!("IN(0,{json_type})")
            } else {
                format!("={json_type}")
            };
            writeln!(out,"  IF {guard}(SELECT COUNT(*) FROM OPENJSON(@Payload{parent}) WHERE [key]=N'{}' AND [type]{types})<>1 THROW 51005,'Invalid contract JSON field type',1;",field.name).unwrap();
            if field.ty == "uuid" {
                writeln!(out,"  IF {guard}LEN(JSON_VALUE(@Payload,'{path}'))<>36 THROW 51005,'Invalid UUID length',1;").unwrap();
            }
            writeln!(out, "  DECLARE {variable} {ty}={expression};").unwrap();
            let condition = if field.nullable {
                let nonnull = format!(
                    "EXISTS(SELECT 1 FROM OPENJSON(@Payload{parent}) WHERE [key]=N'{}' AND [type]<>0)",
                    field.name
                );
                let range = if field.ty == "u32" {
                    format!(" OR {variable}<0 OR {variable}>4294967295")
                } else {
                    String::new()
                };
                format!("({nonnull} AND {variable} IS NULL){range}")
            } else if field.ty == "u32" {
                format!("{variable} IS NULL OR {variable}<0 OR {variable}>4294967295")
            } else {
                format!("{variable} IS NULL")
            };
            writeln!(
                out,
                "  IF {}({condition}) THROW 51005,'Invalid required contract field',1;",
                if *is_value {
                    "@Action<>'delete' AND "
                } else {
                    ""
                }
            )
            .unwrap();
        }
        if d.kind == "spatial_set" {
            writeln!(out,"  IF @d{0}_f0 NOT BETWEEN -90 AND 90 OR @d{0}_f1 NOT BETWEEN -180 AND 180 THROW 51005,'Invalid coordinates',1;\n  IF @d{0}_f1=180 SET @d{0}_f1=-180;IF ABS(@d{0}_f0)=90 SET @d{0}_f1=0;",d.id).unwrap();
        }
        let table = format!("[dcs].[{}]", sql_name(&d.name));
        let predicate = key
            .fields
            .iter()
            .enumerate()
            .map(|(i, f)| format!("[{}]=@d{}_f{i}", sql_name(&f.name), d.id))
            .collect::<Vec<_>>()
            .join(" AND ");
        let columns = all
            .iter()
            .map(|(f, _)| format!("[{}]", sql_name(&f.name)))
            .collect::<Vec<_>>()
            .join(",");
        let variables = (0..all.len())
            .map(|i| format!("@d{}_f{i}", d.id))
            .collect::<Vec<_>>()
            .join(",");
        writeln!(out,"  IF @Action='delete' DELETE FROM {table} WHERE {predicate};\n  ELSE IF @Action='create' INSERT {table}({columns}) VALUES({variables});").unwrap();
        if let Some(value) = value {
            let assignments = value
                .fields
                .iter()
                .enumerate()
                .map(|(i, f)| {
                    format!(
                        "[{}]=@d{}_f{}",
                        sql_name(&f.name),
                        d.id,
                        i + key.fields.len()
                    )
                })
                .collect::<Vec<_>>()
                .join(",");
            writeln!(out,"  ELSE BEGIN UPDATE {table} SET {assignments} WHERE {predicate};IF @@ROWCOUNT=0 THROW 51007,'Item not found',1;END;").unwrap();
        }
        out.push_str("  RETURN;\n END;\n");
    }
    out.push_str(" THROW 51005,'Unregistered mutation dataset',1;\nEND;\nGO\n");
    Ok(out)
}
