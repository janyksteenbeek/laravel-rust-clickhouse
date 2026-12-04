//! The exact size of a row in RowBinary, without encoding it.
//!
//! An insert buffer's byte bound is counted in the bytes that will be sent, before compression.
//! This serializer walks a row the way the official client's RowBinary encoder does and adds up
//! what each value takes, without allocating.

use std::fmt;

use serde::Serialize;
use serde::ser::{self, Impossible};

/// The names of the official client's fixed-width wrappers, which are encoded without a length.
const FIXED_BYTES_PREFIXES: [&str; 2] = ["clickhouse::types::int256", "clickhouse::types::bf16"];

/// The number of bytes `row` takes in RowBinary.
///
/// # Errors
///
/// Fails for a value RowBinary has no encoding for, such as a `char`, a unit, or an enum variant
/// that isn't a newtype. The official encoder refuses the same values.
pub(crate) fn row_binary_size<T: Serialize + ?Sized>(row: &T) -> Result<u64, Unsupported> {
    let mut counter = Counter {
        bytes: 0,
        length_prefix: true,
    };
    row.serialize(&mut counter)?;

    Ok(counter.bytes)
}

/// A value RowBinary can't encode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Unsupported(String);

impl fmt::Display for Unsupported {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Unsupported {}

impl ser::Error for Unsupported {
    fn custom<T: fmt::Display>(message: T) -> Self {
        Self(message.to_string())
    }
}

fn unsupported<T>(what: &str) -> Result<T, Unsupported> {
    Err(Unsupported(format!("RowBinary has no encoding for {what}")))
}

/// The size of an unsigned LEB128 integer.
const fn leb128_size(mut value: u64) -> u64 {
    let mut size = 1;
    while value >= 0x80 {
        value >>= 7;
        size += 1;
    }
    size
}

struct Counter {
    bytes: u64,
    /// Whether byte strings carry a length. False inside a fixed-width wrapper.
    length_prefix: bool,
}

impl Counter {
    #[allow(clippy::unnecessary_wraps)]
    fn add(&mut self, bytes: u64) -> Result<(), Unsupported> {
        self.bytes += bytes;
        Ok(())
    }

    fn add_length_prefixed(&mut self, length: usize) -> Result<(), Unsupported> {
        let length = length as u64;
        let prefix = if self.length_prefix {
            leb128_size(length)
        } else {
            0
        };

        self.add(prefix + length)
    }
}

macro_rules! fixed {
    ($($method:ident($ty:ty) = $size:expr;)*) => {$(
        fn $method(self, _value: $ty) -> Result<(), Unsupported> {
            self.add($size)
        }
    )*};
}

impl ser::Serializer for &mut Counter {
    type Ok = ();
    type Error = Unsupported;
    type SerializeSeq = Self;
    type SerializeTuple = Self;
    type SerializeMap = Self;
    type SerializeStruct = Self;
    type SerializeTupleStruct = Impossible<(), Unsupported>;
    type SerializeTupleVariant = Impossible<(), Unsupported>;
    type SerializeStructVariant = Impossible<(), Unsupported>;

    fixed! {
        serialize_bool(bool) = 1;
        serialize_i8(i8) = 1;
        serialize_i16(i16) = 2;
        serialize_i32(i32) = 4;
        serialize_i64(i64) = 8;
        serialize_i128(i128) = 16;
        serialize_u8(u8) = 1;
        serialize_u16(u16) = 2;
        serialize_u32(u32) = 4;
        serialize_u64(u64) = 8;
        serialize_u128(u128) = 16;
        serialize_f32(f32) = 4;
        serialize_f64(f64) = 8;
    }

    fn serialize_char(self, _value: char) -> Result<(), Unsupported> {
        unsupported("a `char`: use a `String`")
    }

    fn serialize_str(self, value: &str) -> Result<(), Unsupported> {
        self.add_length_prefixed(value.len())
    }

    fn serialize_bytes(self, value: &[u8]) -> Result<(), Unsupported> {
        self.add_length_prefixed(value.len())
    }

    fn serialize_none(self) -> Result<(), Unsupported> {
        self.add(1)
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<(), Unsupported> {
        self.add(1)?;
        value.serialize(self)
    }

    fn serialize_unit(self) -> Result<(), Unsupported> {
        unsupported("a unit")
    }

    fn serialize_unit_struct(self, name: &'static str) -> Result<(), Unsupported> {
        unsupported(&format!("the unit struct `{name}`"))
    }

    fn serialize_unit_variant(
        self,
        name: &'static str,
        _index: u32,
        variant: &'static str,
    ) -> Result<(), Unsupported> {
        unsupported(&format!(
            "the unit variant `{name}::{variant}`: derive `serde_repr` for an `Enum8` or `Enum16`"
        ))
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        value: &T,
    ) -> Result<(), Unsupported> {
        if FIXED_BYTES_PREFIXES
            .iter()
            .any(|prefix| name.starts_with(prefix))
        {
            let outer = std::mem::replace(&mut self.length_prefix, false);
            let result = value.serialize(&mut *self);
            self.length_prefix = outer;
            return result;
        }

        value.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        _index: u32,
        _variant: &'static str,
        value: &T,
    ) -> Result<(), Unsupported> {
        // A `Variant` column: one byte of discriminant, then the value.
        self.add(1)?;
        value.serialize(self)
    }

    fn serialize_seq(self, length: Option<usize>) -> Result<Self, Unsupported> {
        let Some(length) = length else {
            return unsupported("a sequence of unknown length");
        };
        self.add(leb128_size(length as u64))?;

        Ok(self)
    }

    fn serialize_tuple(self, _length: usize) -> Result<Self, Unsupported> {
        Ok(self)
    }

    fn serialize_tuple_struct(
        self,
        name: &'static str,
        _length: usize,
    ) -> Result<Self::SerializeTupleStruct, Unsupported> {
        unsupported(&format!("the tuple struct `{name}`"))
    }

    fn serialize_tuple_variant(
        self,
        name: &'static str,
        _index: u32,
        variant: &'static str,
        _length: usize,
    ) -> Result<Self::SerializeTupleVariant, Unsupported> {
        unsupported(&format!("the tuple variant `{name}::{variant}`"))
    }

    fn serialize_map(self, length: Option<usize>) -> Result<Self, Unsupported> {
        let Some(length) = length else {
            return unsupported("a map of unknown length");
        };
        self.add(leb128_size(length as u64))?;

        Ok(self)
    }

    fn serialize_struct(self, _name: &'static str, _length: usize) -> Result<Self, Unsupported> {
        Ok(self)
    }

    fn serialize_struct_variant(
        self,
        name: &'static str,
        _index: u32,
        variant: &'static str,
        _length: usize,
    ) -> Result<Self::SerializeStructVariant, Unsupported> {
        unsupported(&format!("the struct variant `{name}::{variant}`"))
    }

    fn is_human_readable(&self) -> bool {
        false
    }
}

impl ser::SerializeSeq for &mut Counter {
    type Ok = ();
    type Error = Unsupported;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Unsupported> {
        value.serialize(&mut **self)
    }

    fn end(self) -> Result<(), Unsupported> {
        Ok(())
    }
}

impl ser::SerializeTuple for &mut Counter {
    type Ok = ();
    type Error = Unsupported;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Unsupported> {
        value.serialize(&mut **self)
    }

    fn end(self) -> Result<(), Unsupported> {
        Ok(())
    }
}

impl ser::SerializeMap for &mut Counter {
    type Ok = ();
    type Error = Unsupported;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), Unsupported> {
        key.serialize(&mut **self)
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Unsupported> {
        value.serialize(&mut **self)
    }

    fn end(self) -> Result<(), Unsupported> {
        Ok(())
    }
}

impl ser::SerializeStruct for &mut Counter {
    type Ok = ();
    type Error = Unsupported;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        _name: &'static str,
        value: &T,
    ) -> Result<(), Unsupported> {
        value.serialize(&mut **self)
    }

    fn end(self) -> Result<(), Unsupported> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde::Serialize;

    use super::*;

    #[derive(Serialize)]
    struct Entry {
        id: u64,
        account: String,
        amount: i64,
        note: Option<String>,
        tags: Vec<String>,
        flags: (u8, bool),
        attributes: BTreeMap<String, u32>,
        precise: i128,
    }

    #[test]
    fn a_row_is_measured_field_by_field() {
        let entry = Entry {
            id: 1,
            account: "NL91ABNA0417164300".into(),
            amount: -5,
            note: None,
            tags: vec!["a".into(), "bc".into()],
            flags: (1, true),
            attributes: BTreeMap::from([("k".into(), 7)]),
            precise: 1,
        };

        let expected = 8            // id
            + 1 + 18                // account
            + 8                     // amount
            + 1                     // note: NULL
            + 1 + (1 + 1) + (1 + 2) // tags
            + 2                     // flags
            + 1 + (1 + 1) + 4       // attributes
            + 16; // precise
        assert_eq!(row_binary_size(&entry).unwrap(), expected);
    }

    #[test]
    fn options_and_long_strings_take_their_prefixes() {
        assert_eq!(row_binary_size(&Some(7_u32)).unwrap(), 5);
        assert_eq!(row_binary_size(&"x".repeat(127)).unwrap(), 128);
        assert_eq!(row_binary_size(&"x".repeat(128)).unwrap(), 130);
        assert_eq!(row_binary_size(&"x".repeat(16_384)).unwrap(), 16_387);
    }

    #[test]
    fn values_without_an_encoding_are_refused() {
        #[derive(Serialize)]
        enum Kind {
            Debit,
        }

        assert!(row_binary_size(&'x').is_err());
        assert!(row_binary_size(&()).is_err());
        assert!(row_binary_size(&Kind::Debit).is_err());
    }
}
