//! Native TDS table parameters. Only SQL text/identifiers travel as text; all
//! row values (including Kafka receipts) travel as typed TVP columns.
use super::{q, Sql, WriteItem};
use anyhow::{ensure, Context, Result};
use chrono::{Datelike, Timelike};
use serde_json::Value;
use std::borrow::Cow;
use tiberius::{
    numeric::Numeric,
    time::{Date, DateTime2, DateTimeOffset, Time},
    ColumnData, Command, IntoSql, SqlTableDataRow, TableValueRow,
};

#[derive(Clone)]
struct Cell(ColumnData<'static>);
impl<'a> IntoSql<'a> for Cell {
    fn into_sql(self) -> ColumnData<'a> {
        self.0
    }
}
struct NativeRow(Vec<Cell>);
impl<'a> TableValueRow<'a> for NativeRow {
    fn bind_fields(&self, row: &mut SqlTableDataRow<'a>) {
        for cell in &self.0 {
            row.add_field(cell.clone());
        }
    }
    fn get_db_type() -> &'static str {
        // Always overridden by the strictly validated mapping type name.
        "dbo.IngestionBatchRowTvp"
    }
}

fn cell(value: &Value, ty: &str) -> Result<Cell> {
    let ty = crate::config::sql_type(ty)?;
    let text = value.as_str();
    let data = match ty.as_str() {
        "bigint" => ColumnData::I64(text.map(str::parse).transpose()?),
        "int" => ColumnData::I32(text.map(str::parse).transpose()?),
        "bit" => ColumnData::Bit(
            text.map(|s| match s {
                "1" | "true" => Ok(true),
                "0" | "false" => Ok(false),
                _ => anyhow::bail!("invalid bit"),
            })
            .transpose()?,
        ),
        "date" => ColumnData::Date(
            text.map(|s| -> Result<_> {
                let date = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")?;
                Ok(native_date(date))
            })
            .transpose()?,
        ),
        "datetime2" => ColumnData::DateTime2(
            text.map(|s| -> Result<_> {
                let dt = chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S%.f")?;
                Ok(native_datetime(dt))
            })
            .transpose()?,
        ),
        "datetimeoffset" => ColumnData::DateTimeOffset(
            text.map(|s| -> Result<_> {
                let dt = chrono::DateTime::parse_from_rfc3339(s)?;
                // TDS encodes the UTC date/time, followed by the offset in minutes.
                Ok(DateTimeOffset::new(
                    native_datetime(dt.naive_utc()),
                    (dt.offset().local_minus_utc() / 60) as i16,
                ))
            })
            .transpose()?,
        ),
        _ if ty.starts_with("decimal(") || ty.starts_with("numeric(") => {
            let scale: u8 = ty
                .trim_end_matches(')')
                .rsplit(',')
                .next()
                .unwrap()
                .parse()?;
            ColumnData::Numeric(
                text.map(|s| -> Result<_> {
                    let negative = s.starts_with('-');
                    let unsigned = s.trim_start_matches(['-', '+']);
                    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
                    ensure!(fraction.len() <= scale as usize, "numeric scale exceeded");
                    let digits = format!(
                        "{whole}{fraction}{}",
                        "0".repeat(scale as usize - fraction.len())
                    );
                    let mut value: i128 = digits.parse()?;
                    if negative {
                        value = -value;
                    }
                    Ok(Numeric::new_with_scale(value, scale))
                })
                .transpose()?,
            )
        }
        _ => ColumnData::String(text.map(|s| Cow::Owned(s.to_owned()))),
    };
    ensure!(
        value.is_null() || text.is_some(),
        "prepared TVP scalar must be text or null"
    );
    Ok(Cell(data))
}
fn native_date(date: chrono::NaiveDate) -> Date {
    Date::new((date.num_days_from_ce() - 1) as u32)
}
fn native_datetime(dt: chrono::NaiveDateTime) -> DateTime2 {
    DateTime2::new(
        native_date(dt.date()),
        Time::new(
            dt.time().num_seconds_from_midnight() as u64 * 10_000_000
                + dt.nanosecond() as u64 / 100,
            7,
        ),
    )
}
fn int(n: i32) -> Cell {
    Cell(ColumnData::I32(Some(n)))
}
fn bigint(n: i64) -> Cell {
    Cell(ColumnData::I64(Some(n)))
}
fn text(s: &str) -> Cell {
    Cell(ColumnData::String(Some(Cow::Owned(s.to_owned()))))
}

pub(super) async fn write(client: &mut Sql, batch: &[WriteItem]) -> Result<(u64, u64)> {
    let mut plans: Vec<(&crate::config::Mapping, Vec<(usize, &WriteItem)>)> = vec![];
    let mut receipts = vec![];
    let mut links = vec![];
    for (index, item) in batch.iter().enumerate() {
        receipts.push(NativeRow(vec![
            int(index as i32),
            text(&item.raw.topic),
            int(item.raw.partition),
            bigint(item.raw.offset),
        ]));
        if let Some((_, items)) = plans.iter_mut().find(|(m, _)| **m == item.prepared.mapping) {
            items.push((index, item));
        } else {
            plans.push((&item.prepared.mapping, vec![(index, item)]));
        }
    }
    let mut tables: Vec<(String, String, Vec<NativeRow>)> = vec![];
    let mut declarations = vec![
        "@receipts dbo.IngestionBatchReceiptTvp READONLY".to_owned(),
        "@links dbo.IngestionBatchRowTvp READONLY".to_owned(),
    ];
    let mut sql = String::from("SET NOCOUNT ON; SET XACT_ABORT ON; BEGIN TRANSACTION;\nCREATE TABLE #new (BatchIndex int PRIMARY KEY, Topic nvarchar(200) COLLATE Latin1_General_100_BIN2, PartitionId int, OffsetId bigint);\nWITH candidates AS (SELECT *,ROW_NUMBER() OVER(PARTITION BY Topic,PartitionId,OffsetId ORDER BY BatchIndex) rn FROM @receipts) INSERT #new SELECT BatchIndex,Topic,PartitionId,OffsetId FROM candidates c WHERE rn=1 AND NOT EXISTS (SELECT 1 FROM dbo.IngestionReceipts WITH(UPDLOCK,HOLDLOCK) WHERE Topic=c.Topic AND PartitionId=c.PartitionId AND OffsetId=c.OffsetId);\nDECLARE @inserted int=(SELECT COUNT(*) FROM #new);\n");
    let mut row_counts = vec![];
    for (plan_id, (mapping, items)) in plans.iter().enumerate() {
        let mut arguments = vec![];
        for (entity_id, entity) in mapping.rules.entities.iter().enumerate() {
            // Wire columns must use SQL type ordinal order, never map/key order.
            let columns = client.tvp_columns(&entity.tvp_type).await?;
            ensure!(
                columns.len() == entity.columns.len()
                    && columns.iter().all(|name| entity.columns.contains_key(name)),
                "TVP {} columns differ from mapping",
                entity.tvp_type
            );
            let key_column = entity
                .columns
                .iter()
                .find(|(_, expression)| **expression == format!("@key:{}", entity.assign_key_as))
                .context("missing mapped key")?
                .0;
            let mut rows = vec![];
            for (index, item) in items {
                for row in &item.prepared.entities[entity_id].rows {
                    links.push(NativeRow(vec![
                        bigint(
                            row[key_column]
                                .as_str()
                                .context("missing row key")?
                                .parse()?,
                        ),
                        int(*index as i32),
                    ]));
                    rows.push(NativeRow(
                        columns
                            .iter()
                            .map(|name| cell(&row[name], &entity.column_types[name]))
                            .collect::<Result<_>>()?,
                    ));
                }
            }
            let parameter = format!("@data{plan_id}_{entity_id}");
            let filtered = format!("@rows{plan_id}_{entity_id}");
            declarations.push(format!("{parameter} {} READONLY", q(&entity.tvp_type)));
            sql.push_str(&format!("DECLARE {filtered} {}; INSERT {filtered} SELECT d.* FROM {parameter} d JOIN @links l ON l.RowKey=d.{} JOIN #new n ON n.BatchIndex=l.BatchIndex;\n", q(&entity.tvp_type), q(key_column)));
            row_counts.push(format!("(SELECT COUNT_BIG(*) FROM {filtered})"));
            arguments.push(format!("@{}={filtered}", entity.parameter));
            tables.push((parameter, entity.tvp_type.clone(), rows));
        }
        sql.push_str(&format!(
            "EXEC {} {};\n",
            q(&mapping.stored_proc),
            arguments.join(",")
        ));
    }
    sql.push_str("INSERT dbo.IngestionReceipts(Topic,PartitionId,OffsetId) SELECT Topic,PartitionId,OffsetId FROM #new; COMMIT;\n");
    sql.push_str(&format!(
        "SELECT @inserted AS Inserted, {} AS StoredRows; DROP TABLE #new;",
        row_counts.join("+")
    ));
    let mut command = Command::new("sys.sp_executesql");
    command.bind_param("stmt", sql);
    command.bind_param("params", declarations.join(","));
    command.bind_table_with_dbtype("@receipts", "dbo.IngestionBatchReceiptTvp", receipts);
    command.bind_table_with_dbtype("@links", "dbo.IngestionBatchRowTvp", links);
    for (name, db_type, rows) in &mut tables {
        command.bind_table_with_dbtype(name.clone(), db_type, std::mem::take(rows));
    }
    let result = command.exec(client).await?.into_command_result().await?;
    let row = result
        .to_query_result(0)
        .and_then(|r| r.first())
        .context("missing native batch result")?;
    Ok((
        row.get::<i32, _>(0).context("missing receipt count")? as u64,
        row.get::<i64, _>(1).context("missing row count")? as u64,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn native_decimal_is_exact_and_scaled() {
        match cell(&json!("9007199254740993.12"), "decimal(19,2)")
            .unwrap()
            .0
        {
            ColumnData::Numeric(Some(n)) => {
                assert_eq!(n.value(), 900719925474099312);
                assert_eq!(n.scale(), 2);
            }
            _ => panic!("expected native numeric"),
        }
        match cell(&json!("-1.2"), "decimal(19,4)").unwrap().0 {
            ColumnData::Numeric(Some(n)) => assert_eq!(n.value(), -12000),
            _ => panic!("expected native numeric"),
        }
    }
    #[test]
    fn native_types_and_nulls_are_not_text_numbers() {
        assert_eq!(
            cell(&json!("9223372036854775807"), "bigint").unwrap().0,
            ColumnData::I64(Some(i64::MAX))
        );
        assert_eq!(cell(&Value::Null, "int").unwrap().0, ColumnData::I32(None));
        assert_eq!(
            cell(&json!("1"), "bit").unwrap().0,
            ColumnData::Bit(Some(true))
        );
        assert!(matches!(
            cell(
                &json!("2026-12-08T10:20:30.1234567+02:00"),
                "datetimeoffset"
            )
            .unwrap()
            .0,
            ColumnData::DateTimeOffset(Some(_))
        ));
    }
}
