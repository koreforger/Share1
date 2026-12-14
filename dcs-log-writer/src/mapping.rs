use crate::config::{identifier, qualified, sql_type, Mapping};
use anyhow::{bail, ensure, Context, Result};
use chrono::{Datelike, Timelike};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq)]
enum Part {
    Field(String),
    Index(usize),
    All,
}
#[derive(Clone, Debug)]
pub struct Selector {
    parts: Vec<Part>,
}
#[derive(Clone)]
struct Node<'a> {
    value: &'a Value,
    location: Vec<String>,
}
impl Selector {
    pub fn compile(path: &str) -> Result<Self> {
        ensure!(path.starts_with('$'), "path must start with $: {path}");
        let b = path.as_bytes();
        let mut i = 1;
        let mut parts = Vec::new();
        while i < b.len() {
            match b[i] {
                b'.' => {
                    i += 1;
                    let start = i;
                    while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                        i += 1;
                    }
                    ensure!(start < i, "invalid field path {path}");
                    parts.push(Part::Field(path[start..i].into()));
                }
                b'[' => {
                    i += 1;
                    let start = i;
                    while i < b.len() && b[i] != b']' {
                        i += 1;
                    }
                    ensure!(i < b.len(), "unclosed index {path}");
                    let s = &path[start..i];
                    parts.push(if s == "*" {
                        Part::All
                    } else {
                        Part::Index(s.parse().context("array index must be a number or *")?)
                    });
                    i += 1;
                }
                _ => bail!("unsupported path syntax {path}; use $.field, [index], [*]"),
            }
        }
        Ok(Self { parts })
    }
    fn select<'a>(&self, root: &'a Value) -> Vec<Node<'a>> {
        let mut nodes = vec![Node {
            value: root,
            location: vec![],
        }];
        for part in &self.parts {
            let mut next = vec![];
            for node in nodes {
                match part {
                    Part::Field(k) => {
                        if let Some(v) = node.value.get(k) {
                            let mut loc = node.location;
                            loc.push(format!(".{k}"));
                            next.push(Node {
                                value: v,
                                location: loc,
                            })
                        }
                    }
                    Part::Index(i) => {
                        if let Some(v) = node.value.as_array().and_then(|a| a.get(*i)) {
                            let mut loc = node.location;
                            loc.push(format!("[{i}]"));
                            next.push(Node {
                                value: v,
                                location: loc,
                            })
                        }
                    }
                    Part::All => {
                        if let Some(a) = node.value.as_array() {
                            for (i, v) in a.iter().enumerate() {
                                let mut loc = node.location.clone();
                                loc.push(format!("[{i}]"));
                                next.push(Node {
                                    value: v,
                                    location: loc,
                                })
                            }
                        }
                    }
                }
            }
            nodes = next;
        }
        nodes
    }
    pub fn one<'a>(&self, root: &'a Value) -> Result<Option<&'a Value>> {
        let nodes = self.select(root);
        ensure!(nodes.len() <= 1, "scalar path selected multiple values");
        Ok(nodes.first().map(|n| n.value))
    }
}
#[derive(Clone)]
enum Rule {
    Key,
    Parent(String),
    Root(Selector),
    Field(Selector),
    Meta(String),
}
#[derive(Clone)]
struct CompiledEntity {
    source: Selector,
    rules: BTreeMap<String, Rule>,
}
pub struct CompiledMapping {
    pub mapping: Mapping,
    entities: Vec<CompiledEntity>,
    dns: Selector,
}
#[derive(Clone, Debug, Serialize)]
pub struct RowSet {
    pub table: String,
    #[serde(rename = "tvpType")]
    pub tvp_type: String,
    pub rows: Vec<Map<String, Value>>,
}
pub struct Prepared {
    pub mapping: Mapping,
    pub entities: Vec<RowSet>,
    pub key_count: usize,
}
#[derive(Deserialize)]
pub struct Envelope<'a> {
    #[serde(rename = "type", borrow)]
    pub kind: &'a str,
    #[serde(rename = "DoNotStore")]
    pub ignored: Option<bool>,
}
impl CompiledMapping {
    pub fn prepare_fixed_bytes(&self, payload: &[u8], max_rows: usize) -> Result<Prepared> {
        let mut sets: Vec<_> = self
            .mapping
            .rules
            .entities
            .iter()
            .map(|e| RowSet {
                table: e.table.clone(),
                tvp_type: e.tvp_type.clone(),
                rows: vec![],
            })
            .collect();
        match self.mapping.kind.as_str() {
            "demo.transaction.v1" => {
                let value: Demo = serde_json::from_slice(payload)?;
                ensure!(
                    value.kind == self.mapping.kind
                        && !value.event_id.is_empty()
                        && !value.customer.is_empty()
                        && value.amount_minor >= 0,
                    "invalid fixed transaction"
                );
                sets[0].rows.push(json!({"Id":"-1","EventId":value.event_id,"Customer":value.customer,"AmountMinor":value.amount_minor.to_string(),"KafkaTopic":"preview","KafkaPartition":"0","KafkaOffset":"0"}).as_object().unwrap().clone());
            }
            "CardTransaction.v2" => {
                let value: Card = serde_json::from_slice(payload)?;
                ensure!(
                    value.kind == self.mapping.kind
                        && !value.transaction_id.is_empty()
                        && value.currency.len() == 3,
                    "invalid fixed card transaction"
                );
                let count = 1
                    + value.payments.len()
                    + value
                        .payments
                        .iter()
                        .map(|p| p.beneficiaries.len())
                        .sum::<usize>();
                ensure!(count <= max_rows, "message exceeds maxBatchRows");
                sets[0].rows.push(json!({"transaction_id":"-1","external_txn_id":value.transaction_id,"currency":value.currency,"gross_amount":value.amount,"occurred_at":value.timestamp}).as_object().unwrap().clone());
                let mut beneficiary_key = -(value.payments.len() as i64) - 2;
                for (index, payment) in value.payments.into_iter().enumerate() {
                    ensure!(
                        !payment.payment_id.is_empty() && !payment.rail.is_empty(),
                        "invalid payment"
                    );
                    let payment_key = -(index as i64) - 2;
                    sets[1].rows.push(json!({"payment_id":payment_key.to_string(),"transaction_id":"-1","external_payment_id":payment.payment_id,"rail":payment.rail,"amount":payment.amount}).as_object().unwrap().clone());
                    for beneficiary in payment.beneficiaries {
                        ensure!(!beneficiary.account_token.is_empty(), "invalid beneficiary");
                        sets[2].rows.push(json!({"beneficiary_id":beneficiary_key.to_string(),"payment_id":payment_key.to_string(),"account_token":beneficiary.account_token,"share_amount":beneficiary.share_amount}).as_object().unwrap().clone());
                        beneficiary_key -= 1;
                    }
                }
            }
            _ => bail!("no fixed handler"),
        }
        let key_count = sets.iter().map(|s| s.rows.len()).sum();
        ensure!(key_count <= max_rows, "message exceeds maxBatchRows");
        for (set, entity) in sets.iter_mut().zip(&self.mapping.rules.entities) {
            for row in &mut set.rows {
                for (name, ty) in &entity.column_types {
                    row.insert(
                        name.clone(),
                        coerce(&row[name], ty, entity.nullable.contains(name))?,
                    );
                }
            }
        }
        Ok(Prepared {
            mapping: self.mapping.clone(),
            entities: sets,
            key_count,
        })
    }
    pub fn new(mapping: Mapping) -> Result<Self> {
        ensure!(
            !mapping.rules.entities.is_empty() && mapping.rules.entities.len() <= 32,
            "configure 1..32 entities"
        );
        let mut entities = vec![];
        let mut keys: BTreeMap<String, Selector> = BTreeMap::new();
        let mut params = std::collections::BTreeSet::new();
        for e in &mapping.rules.entities {
            ensure!(
                qualified(&e.table)
                    && qualified(&e.tvp_type)
                    && identifier(&e.parameter)
                    && params.insert(e.parameter.clone()),
                "invalid table/TVP/parameter or duplicate parameter"
            );
            ensure!(
                identifier(&e.assign_key_as) && !keys.contains_key(&e.assign_key_as),
                "invalid/duplicate key alias"
            );
            let source = Selector::compile(&e.source)?;
            if let Some(parent) = &e.parent_key_ref {
                let p = keys
                    .get(parent)
                    .context("parent entity must be defined before child")?;
                ensure!(
                    source.parts.starts_with(&p.parts) && source.parts.len() > p.parts.len(),
                    "child source must descend from parent source"
                );
            }
            ensure!(
                !e.columns.is_empty() && e.columns.len() <= 128,
                "entity requires 1..128 columns"
            );
            ensure!(
                e.columns.keys().eq(e.column_types.keys()),
                "columnTypes must match columns exactly"
            );
            ensure!(
                e.nullable.iter().all(|s| e.columns.contains_key(s)),
                "invalid nullable column"
            );
            let mut rules = BTreeMap::new();
            for (name, expression) in &e.columns {
                ensure!(identifier(name), "invalid column name");
                let ty = sql_type(&e.column_types[name])?;
                let rule = if let Some(key) = expression.strip_prefix("@key:") {
                    ensure!(
                        key == e.assign_key_as && ty == "bigint" && !e.nullable.contains(name),
                        "@key must reference assignKeyAs, be bigint and non-nullable"
                    );
                    Rule::Key
                } else if let Some(parent) = expression.strip_prefix("@parent:") {
                    ensure!(
                        Some(parent) == e.parent_key_ref.as_deref() && ty == "bigint",
                        "parent reference must match parentKeyRef and be bigint"
                    );
                    Rule::Parent(parent.into())
                } else if let Some(meta) = expression.strip_prefix("@meta:") {
                    ensure!(
                        ["topic", "partition", "offset"].contains(&meta),
                        "invalid metadata reference"
                    );
                    Rule::Meta(meta.into())
                } else if let Some(path) = expression.strip_prefix("@root:") {
                    Rule::Root(Selector::compile(path)?)
                } else {
                    Rule::Field(Selector::compile(expression)?)
                };
                rules.insert(name.clone(), rule);
            }
            ensure!(
                rules
                    .values()
                    .filter(|rule| matches!(rule, Rule::Key))
                    .count()
                    == 1,
                "each entity requires exactly one @key primary-key column"
            );
            if let Some(parent) = &e.parent_key_ref {
                ensure!(
                    rules
                        .values()
                        .any(|r| matches!(r,Rule::Parent(p) if p==parent)),
                    "child must map its parent foreign key"
                );
            }
            keys.insert(e.assign_key_as.clone(), source.clone());
            entities.push(CompiledEntity { source, rules });
        }
        let dns = Selector::compile(&mapping.do_not_store_path)?;
        Ok(Self {
            mapping,
            entities,
            dns,
        })
    }
    pub fn ignored(&self, value: &Value) -> Result<bool> {
        self.dns
            .one(value)?
            .and_then(Value::as_bool)
            .context("DoNotStore must be a boolean at configured path")
    }
    pub fn prepare(&self, value: &Value, max_rows: usize) -> Result<Prepared> {
        if self.mapping.mode == "fixed" {
            validate_fixed(&self.mapping.kind, value)?;
        }
        let mut output = vec![];
        let mut allocated: BTreeMap<String, Vec<(Vec<String>, i64)>> = BTreeMap::new();
        let mut count = 0usize;
        // Negative keys are local placeholders, replaced atomically before queueing to SQL.
        for (e, c) in self.mapping.rules.entities.iter().zip(&self.entities) {
            let mut rows = vec![];
            let mut locations = vec![];
            for node in c.source.select(value) {
                ensure!(count < max_rows, "message exceeds maxBatchRows");
                count += 1;
                let key = -(count as i64);
                let mut row = Map::new();
                for (name, rule) in &c.rules {
                    let raw = match rule {
                        Rule::Key => Some(json!(key)),
                        Rule::Parent(parent) => {
                            let candidates: Vec<_> = allocated
                                .get(parent)
                                .context("parent missing")?
                                .iter()
                                .filter(|(loc, _)| node.location.starts_with(loc))
                                .collect();
                            ensure!(
                                candidates.len() == 1,
                                "ambiguous/missing parent for {} at {:?}",
                                e.table,
                                node.location
                            );
                            Some(json!(candidates[0].1))
                        }
                        Rule::Root(path) => path.one(value)?.cloned(),
                        Rule::Meta(name) => Some(if name == "topic" {
                            json!("preview")
                        } else {
                            json!(0)
                        }),
                        Rule::Field(path) => path.one(node.value)?.cloned(),
                    };
                    let v = coerce(
                        raw.as_ref().unwrap_or(&Value::Null),
                        &e.column_types[name],
                        e.nullable.contains(name),
                    )
                    .with_context(|| format!("{}.{}", e.table, name))?;
                    row.insert(name.clone(), v);
                }
                rows.push(row);
                locations.push((node.location, key));
            }
            ensure!(e.source != "$" || rows.len() == 1, "root entity missing");
            allocated.insert(e.assign_key_as.clone(), locations);
            output.push(RowSet {
                table: e.table.clone(),
                tvp_type: e.tvp_type.clone(),
                rows,
            });
        }
        Ok(Prepared {
            mapping: self.mapping.clone(),
            entities: output,
            key_count: count,
        })
    }
}
impl Prepared {
    pub fn metadata(&mut self, topic: &str, partition: i32, offset: i64) -> Result<()> {
        for (set, e) in self.entities.iter_mut().zip(&self.mapping.rules.entities) {
            for row in &mut set.rows {
                for (name, rule) in &e.columns {
                    if let Some(meta) = rule.strip_prefix("@meta:") {
                        let v = match meta {
                            "topic" => json!(topic),
                            "partition" => json!(partition),
                            _ => json!(offset.to_string()),
                        };
                        row.insert(name.clone(), coerce(&v, &e.column_types[name], false)?);
                    }
                }
            }
        }
        Ok(())
    }
    pub fn assign(&mut self, keys: &[i64]) -> Result<()> {
        ensure!(keys.len() == self.key_count, "key count mismatch");
        for (set, entity) in self.entities.iter_mut().zip(&self.mapping.rules.entities) {
            for row in &mut set.rows {
                for (name, rule) in &entity.columns {
                    if rule.starts_with("@key:") || rule.starts_with("@parent:") {
                        let placeholder = row[name]
                            .as_str()
                            .and_then(|s| s.parse::<i64>().ok())
                            .context("invalid placeholder")?;
                        let index = usize::try_from(-placeholder - 1)?;
                        row.insert(name.clone(), json!(keys[index].to_string()));
                    }
                }
            }
        }
        Ok(())
    }
}
pub fn coerce(value: &Value, ty: &str, nullable: bool) -> Result<Value> {
    if value.is_null() {
        ensure!(nullable, "required value missing/null");
        return Ok(Value::Null);
    }
    let ty = sql_type(ty)?;
    let text = match value {
        Value::String(s) => s.clone(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        _ => bail!("expected scalar"),
    };
    let result = match ty.as_str() {
        "bigint" => text.parse::<i64>().context("invalid bigint")?.to_string(),
        "int" => text.parse::<i32>().context("invalid int")?.to_string(),
        "bit" => match text.as_str() {
            "true" | "1" => "1".into(),
            "false" | "0" => "0".into(),
            _ => bail!("invalid boolean"),
        },
        "date" => {
            let date =
                chrono::NaiveDate::parse_from_str(&text, "%Y-%m-%d").context("invalid ISO date")?;
            ensure!(
                (1..=9999).contains(&date.year()),
                "SQL date year must be 1..9999"
            );
            date.to_string()
        }
        "datetimeoffset" => {
            let date = chrono::DateTime::parse_from_rfc3339(&text)
                .context("timestamp must include timezone")?;
            ensure!(
                (1..=9999).contains(&date.year())
                    && (1..=9999).contains(&date.naive_utc().year())
                    && date.offset().local_minus_utc().abs() <= 14 * 3600,
                "timestamp exceeds SQL datetimeoffset range"
            );
            ensure!(
                date.nanosecond() % 100 == 0,
                "SQL timestamps support at most seven fractional digits"
            );
            date.to_rfc3339()
        }
        "datetime2" => {
            let date = if let Ok(date) = chrono::DateTime::parse_from_rfc3339(&text) {
                date.naive_utc()
            } else {
                chrono::NaiveDateTime::parse_from_str(&text, "%Y-%m-%dT%H:%M:%S%.f")
                    .context("invalid datetime2")?
            };
            ensure!(
                (1..=9999).contains(&date.year()) && date.nanosecond() % 100 == 0,
                "timestamp exceeds SQL datetime2 range or precision"
            );
            date.format("%Y-%m-%dT%H:%M:%S%.f").to_string()
        }
        _ if ty.starts_with("decimal(") || ty.starts_with("numeric(") => {
            let args = ty.split_once('(').unwrap().1.trim_end_matches(')');
            let (p, s) = args.split_once(',').unwrap();
            let p = p.parse::<usize>()?;
            let scale = s.parse::<usize>()?;
            let digits = text
                .strip_prefix('-')
                .or_else(|| text.strip_prefix('+'))
                .unwrap_or(&text);
            let parts: Vec<_> = digits.split('.').collect();
            ensure!(
                parts.len() <= 2
                    && !parts[0].is_empty()
                    && parts.iter().all(|p| p.bytes().all(|b| b.is_ascii_digit())),
                "invalid decimal; provide plain decimal text"
            );
            let fraction = parts.get(1).copied().unwrap_or("");
            ensure!(
                fraction.len() <= scale && parts[0].trim_start_matches('0').len() <= p - scale,
                "decimal precision/scale exceeded"
            );
            text
        }
        _ => {
            let len = ty.split_once('(').unwrap().1.trim_end_matches(')');
            ensure!(value.is_string(), "expected string");
            ensure!(
                len == "max" || text.encode_utf16().count() <= len.parse::<usize>()?,
                "string too long"
            );
            ensure!(
                !ty.starts_with("varchar") || text.is_ascii(),
                "varchar only accepts ASCII; use nvarchar for Unicode"
            );
            text
        }
    };
    Ok(Value::String(result))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Demo {
    #[serde(rename = "type")]
    kind: String,
    #[serde(rename = "DoNotStore")]
    _dns: bool,
    event_id: String,
    customer: String,
    amount_minor: i64,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Card {
    #[serde(rename = "type")]
    kind: String,
    #[serde(rename = "DoNotStore", alias = "doNotStore")]
    _dns: bool,
    transaction_id: String,
    currency: String,
    amount: Value,
    timestamp: String,
    payments: Vec<Payment>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Payment {
    payment_id: String,
    rail: String,
    amount: Value,
    beneficiaries: Vec<Beneficiary>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Beneficiary {
    account_token: String,
    share_amount: Value,
}
fn validate_fixed(kind: &str, value: &Value) -> Result<()> {
    if kind == "demo.transaction.v1" {
        let d: Demo = serde_json::from_value(value.clone())?;
        ensure!(
            d.kind == kind
                && !d.event_id.is_empty()
                && !d.customer.is_empty()
                && d.amount_minor >= 0,
            "invalid fixed transaction"
        );
    } else if kind == "CardTransaction.v2" {
        let c: Card = serde_json::from_value(value.clone())?;
        ensure!(
            c.kind == kind && !c.transaction_id.is_empty() && c.currency.len() == 3,
            "invalid fixed card transaction"
        );
        coerce(&c.amount, "decimal(19,4)", false)?;
        coerce(&json!(c.timestamp), "datetimeoffset", false)?;
        for p in c.payments {
            ensure!(
                !p.payment_id.is_empty() && !p.rail.is_empty(),
                "invalid payment"
            );
            coerce(&p.amount, "decimal(19,4)", false)?;
            for b in p.beneficiaries {
                ensure!(!b.account_token.is_empty(), "invalid beneficiary");
                coerce(&b.share_amount, "decimal(19,4)", false)?;
            }
        }
    } else {
        bail!("no fixed handler")
    };
    Ok(())
}
pub fn sample(kind: &str, ignored: bool) -> Value {
    if kind == "demo.transaction.v1" {
        json!({"type":kind,"DoNotStore":ignored,"event_id":format!("demo-{}",chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()),"customer":"Demo customer","amount_minor":1234})
    } else {
        json!({"type":kind,"DoNotStore":ignored,"transactionId":format!("TXN-{}",chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()),"currency":"USD","amount":"1450.0000","timestamp":"2026-12-05T18:30:00Z","payments":[{"paymentId":"PAY-101","rail":"VISA_DIRECT","amount":"950.0000","beneficiaries":[{"accountToken":"tok_881","shareAmount":"950.0000"}]},{"paymentId":"PAY-102","rail":"SEPA_INSTANT","amount":"500.0000","beneficiaries":[{"accountToken":"tok_402","shareAmount":"300.0000"},{"accountToken":"tok_409","shareAmount":"200.0000"}]}]})
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn nested_parentage_and_preview_keys() {
        let cfg = crate::config::defaults();
        let m = CompiledMapping::new(cfg.mappings[1].clone()).unwrap();
        let mut p = m
            .prepare(&sample("CardTransaction.v2", false), 100)
            .unwrap();
        assert_eq!(p.key_count, 6);
        p.assign(&[10, 11, 12, 13, 14, 15]).unwrap();
        assert_eq!(p.entities[2].rows[0]["payment_id"], "11");
        assert_eq!(p.entities[2].rows[1]["payment_id"], "12");
        assert_eq!(p.entities[2].rows[2]["payment_id"], "12");
    }
    #[test]
    fn decimal_exact_and_bounded() {
        let numeric: Value = serde_json::from_str("9007199254740993.12").unwrap();
        assert_eq!(
            coerce(&numeric, "decimal(19,2)", false).unwrap(),
            "9007199254740993.12"
        );
        assert_eq!(
            coerce(&json!("9007199254740993.12"), "decimal(19,2)", false).unwrap(),
            "9007199254740993.12"
        );
        assert!(coerce(&json!("1.234"), "decimal(5,2)", false).is_err());
        assert!(coerce(&json!("1e4"), "decimal(5,2)", false).is_err());
        assert!(coerce(&Value::Null, "bigint", false).is_err());
    }
    #[test]
    fn configuration_rejects_injection_and_invalid_parent() {
        let mut d = crate::config::defaults();
        d.mappings[0].stored_proc = "dbo.x;DROP TABLE x".into();
        assert!(d.compile().is_err());
        let mut d = crate::config::defaults();
        d.runtime.topic = "x".repeat(201);
        assert!(d.compile().is_err());
        let mut d = crate::config::defaults();
        d.mappings[1].rules.entities[2].source = "$.unrelated[*]".into();
        assert!(d.compile().is_err());
    }
    #[test]
    fn ignored_before_domain_validation() {
        let d = crate::config::defaults();
        let m = CompiledMapping::new(d.mappings[1].clone()).unwrap();
        assert!(m
            .ignored(&json!({"type":"CardTransaction.v2","DoNotStore":true}))
            .unwrap());
    }
    #[test]
    fn fixed_fast_path_matches_dynamic_rows() {
        for mapping in crate::config::defaults().mappings {
            let payload = sample(&mapping.kind, false);
            let compiled = CompiledMapping::new(mapping).unwrap();
            let mut fast = compiled
                .prepare_fixed_bytes(&serde_json::to_vec(&payload).unwrap(), 100)
                .unwrap();
            let mut dynamic = compiled.prepare(&payload, 100).unwrap();
            let keys: Vec<_> = (100..100 + fast.key_count as i64).collect();
            fast.assign(&keys).unwrap();
            dynamic.assign(&keys).unwrap();
            assert_eq!(
                serde_json::to_value(fast.entities).unwrap(),
                serde_json::to_value(dynamic.entities).unwrap()
            );
        }
    }
    #[test]
    fn repeated_sql_id_names_use_distinct_logical_aliases() {
        let mut m = crate::config::defaults().mappings.remove(1);
        m.mode = "dynamic".into();
        for e in &mut m.rules.entities {
            let rule = e.columns.remove(&e.assign_key_as).unwrap();
            let ty = e.column_types.remove(&e.assign_key_as).unwrap();
            e.columns.insert("Id".into(), rule);
            e.column_types.insert("Id".into(), ty);
        }
        let c = CompiledMapping::new(m).unwrap();
        let mut p = c
            .prepare(&sample("CardTransaction.v2", false), 100)
            .unwrap();
        p.assign(&[10, 11, 12, 13, 14, 15]).unwrap();
        assert_eq!(p.entities[2].rows[2]["Id"], "15");
        assert_eq!(p.entities[2].rows[2]["payment_id"], "12");
    }
    #[test]
    fn temporal_values_match_sql_limits() {
        assert!(coerce(&json!("0000-01-01"), "date", false).is_err());
        assert!(coerce(&json!("2026-01-01T00:00:00+15:00"), "datetimeoffset", false).is_err());
        assert!(coerce(&json!("2026-01-01T00:00:00.123456789Z"), "datetime2", false).is_err());
        assert!(coerce(&json!("2026-01-01T00:00:00.1234567Z"), "datetime2", false).is_ok());
    }
}
