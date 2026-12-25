use prkdb_orm::types::{FromSqlValue, SqlValue};
use time::{OffsetDateTime as Timestamp, PrimitiveDateTime as DateTime};

#[test]
fn existing_datetime_text_round_trips_at_the_original_precision() {
    let local = SqlValue::DateTime("2024-02-29 23:59:59".into());
    let civil = DateTime::from_sql_value(&local).unwrap();
    assert_eq!(SqlValue::from(civil), local);
    assert_eq!(SqlValue::from(&civil), local);
    for fraction in ["", ".010", ".000010", ".000000010"] {
        let utc = SqlValue::DateTime(format!("2024-02-29T23:59:59{fraction}+00:00"));
        let offset = SqlValue::Text(format!("2024-03-01T05:29:59{fraction}+05:30"));
        let instant = Timestamp::from_sql_value(&offset).unwrap();
        assert_eq!(Timestamp::from_sql_value(&utc).unwrap(), instant);
        assert_eq!(SqlValue::from(instant), utc);
        assert_eq!(SqlValue::from(&instant), utc);
    }
    assert!(Timestamp::from_sql_value(&local).is_err());
    assert!(DateTime::from_sql_value(&SqlValue::Text("2023-02-29 00:00:00".into())).is_err());
}
