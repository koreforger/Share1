# Tiberius 0.13.0 integration

`tiberius/` is the crates.io tiberius 0.13.0 source, retaining upstream MIT and Apache licenses. Its native `Command::bind_table_with_dbtype` encoder implements the TDS TVP protocol.

Local changes:

- `Client` caches TVP metadata per SQL connection; `Command` reuses it instead of issuing a metadata query for every parameter on every flush.
- `Client::tvp_columns` exposes cached server column names in ordinal order so dynamic mappings bind the correct field order independently of JSON/map ordering.
- Commands targeting `sys.sp_executesql` use the predefined TDS ExecuteSQL RPC ID, allowing dynamically declared native table parameters.

The cache is discarded with the connection. Restart/reconnect after SQL type DDL. Type identifiers are strictly validated by the application and checked again by the driver. No custom TDS packet encoder or JSON transport is used by the application.

Upstream: https://crates.io/crates/tiberius/0.13.0 and https://github.com/tiberius-rs/tiberius
