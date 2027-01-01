//! JSON encoding of stored records: byte for byte what `serde_json::to_vec` writes.
//!
//! serde serialises a `Vec<u8>` field as a sequence of numbers, one formatter call per
//! byte. The default formatter renders each into a scratch buffer and appends a slice
//! whose length is only known at run time, a `memcpy` call per element, which made byte
//! fields most of the cost of writing a record. Appending arrays of a constant length
//! compiles to plain stores.

use serde::Serialize;
use serde_json::ser::{Formatter, Serializer};
use std::io::{self, Write};

/// Every byte's decimal digits, from the left: looked up, not divided out per element.
static DECIMAL: [[u8; 3]; 256] = {
    let mut table = [[0; 3]; 256];
    let mut i = 0;
    while i < 256 {
        let hundreds = b'0' + (i / 100) as u8;
        let tens = b'0' + (i / 10 % 10) as u8;
        let ones = b'0' + (i % 10) as u8;
        table[i] = match i {
            0..=9 => [ones, 0, 0],
            10..=99 => [tens, ones, 0],
            _ => [hundreds, tens, ones],
        };
        i += 1;
    }
    table
};

/// Compact JSON (every method but this one is the trait's default, which is what
/// `serde_json::ser::CompactFormatter` uses).
struct RecordFormatter;

impl Formatter for RecordFormatter {
    #[inline]
    fn write_u8<W: ?Sized + Write>(&mut self, out: &mut W, value: u8) -> io::Result<()> {
        let [a, b, c] = DECIMAL[usize::from(value)];
        match value {
            0..=9 => out.write_all(&[a]),
            10..=99 => out.write_all(&[a, b]),
            100..=255 => out.write_all(&[a, b, c]),
        }
    }
}

/// `serde_json::to_vec`, with the same bytes, errors and initial capacity.
pub(crate) fn to_vec<T: ?Sized + Serialize>(record: &T) -> serde_json::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(128);
    record.serialize(&mut Serializer::with_formatter(&mut out, RecordFormatter))?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Serializer as _;
    use std::collections::BTreeMap;

    fn assert_same<T: Serialize + ?Sized>(value: &T) {
        assert_eq!(to_vec(value).unwrap(), serde_json::to_vec(value).unwrap());
    }

    #[test]
    fn every_byte_and_every_adjacent_pair_encodes_like_serde_json() {
        for a in 0..=u8::MAX {
            assert_same(&a);
            for b in 0..=u8::MAX {
                assert_same(&[a, b]);
            }
        }
    }

    #[test]
    fn byte_fields_encode_like_serde_json_across_buffer_growth() {
        for len in (0..600).chain([4_095, 4_096, 4_097, 65_536]) {
            let bytes: Vec<u8> = (0..len).map(|i| (i * 167 % 256) as u8).collect();
            assert_same(&bytes);
        }
    }

    #[test]
    fn other_types_encode_like_serde_json() {
        #[derive(Serialize)]
        enum Kind {
            Unit,
            New(u8),
            Tuple(u8, i8),
            Struct { byte: u8 },
        }
        #[derive(Serialize)]
        struct Row {
            text: &'static str,
            empty: Vec<u8>,
            some: Option<u8>,
            none: Option<u8>,
            byte_keys: BTreeMap<u8, Vec<u8>>,
            numbers: (u16, u32, u64, i64, f32, f64, bool, char, ()),
            nested: Vec<Vec<u8>>,
            kinds: Vec<Kind>,
            not_finite: f64,
        }
        assert_same(&Row {
            text: "quote \" slash \\ newline \n control \u{1} snow \u{2603}",
            empty: vec![],
            some: Some(7),
            none: None,
            byte_keys: BTreeMap::from([(0, vec![]), (42, vec![1]), (255, vec![9, 10, 100])]),
            numbers: (300, 70_000, u64::MAX, i64::MIN, 1.5, -0.1, true, 'x', ()),
            nested: vec![vec![], vec![0, 10], vec![100, 255]],
            kinds: vec![
                Kind::Unit,
                Kind::New(10),
                Kind::Tuple(99, -1),
                Kind::Struct { byte: 100 },
            ],
            not_finite: f64::NAN,
        });
    }

    #[test]
    fn errors_match_serde_json() {
        struct Refuses;
        impl Serialize for Refuses {
            fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                s.serialize_u8(1)?;
                Err(serde::ser::Error::custom("refused"))
            }
        }
        let non_string_key = BTreeMap::from([(vec![1u8], 1u8)]);
        assert_eq!(
            to_vec(&Refuses).unwrap_err().to_string(),
            serde_json::to_vec(&Refuses).unwrap_err().to_string()
        );
        assert_eq!(
            to_vec(&non_string_key).unwrap_err().to_string(),
            serde_json::to_vec(&non_string_key).unwrap_err().to_string()
        );
    }

    #[test]
    fn a_failed_write_is_reported() {
        let mut full: &mut [u8] = &mut [0; 2];
        let err = Serializer::with_formatter(&mut full, RecordFormatter)
            .serialize_u8(100)
            .unwrap_err();
        assert!(err.is_io(), "{err}");
    }
}
