# Migrating ORM time fields

This change affects Rust source compatibility. Add `jiff = "0.2.43"` to the application manifest and update your model fields. Enable Jiff's `serde` feature if the application derives serialization for these types.

| Previous type | New type | Stored representation |
| --- | --- | --- |
| `chrono::NaiveDateTime` | `jiff::civil::DateTime` | Local calendar fields in `YYYY-MM-DD HH:MM:SS` order, without a zone |
| `chrono::DateTime<chrono::Utc>` | `jiff::Timestamp` | RFC 3339 in UTC with `+00:00` and zero, three, six or nine fractional digits |

Use `jiff::Timestamp::now()` for the current instant. Use `jiff::Timestamp::from_second(seconds)?` for Unix seconds. Convert an instant into a civil value with `instant.to_zoned(jiff::tz::TimeZone::UTC).datetime()` if the calendar fields should represent UTC.

The ORM accepts existing timestamp text with numeric offsets and normalizes instants to UTC. The PostgreSQL mappings remain TIMESTAMP and TIMESTAMPTZ respectively. SQLite and MySQL retain DATETIME. No schema change is needed for values within Jiff's supported range. Check unusual historical dates and leap-second inputs before migrating. Application-defined Serde encodings are separate from these SQL conversions.

Applications that pass SQLx pools to the executors should upgrade to SQLx 0.9.1. Supply trusted SQL templates and identifiers to the executor and bind user values as parameters.
