use std::fmt::{self, Write as _};

use serde::{Serialize, ser};
use smallvec::SmallVec;

use crate::traits::{IntoValue, SkipSerialization};

#[derive(Debug)]
enum SizeError {
    ShortCircuit,
    Custom(String),
}

impl fmt::Display for SizeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ShortCircuit => f.write_str("flat size short-circuit"),
            Self::Custom(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for SizeError {}

impl ser::Error for SizeError {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        Self::Custom(msg.to_string())
    }
}

struct LenWriter(usize);

impl fmt::Write for LenWriter {
    #[inline]
    fn write_str(&mut self, s: &str) -> fmt::Result {
        self.0 += s.len();
        Ok(())
    }
}

#[inline]
fn u64_decimal_len(v: u64) -> usize {
    if v == 0 { 1 } else { v.ilog10() as usize + 1 }
}

/// Estimates the size in bytes this would be in JSON.
pub fn estimate_size<T: IntoValue>(value: Option<&T>) -> usize {
    let mut ser = SizeEstimatingSerializer::new();
    if let Some(value) = value {
        IntoValue::serialize_payload(value, &mut ser, SkipSerialization::default()).unwrap();
    }
    ser.size()
}

/// Estimates the size in bytes this would be in JSON, but does not recurse into objects or arrays.
pub fn estimate_size_flat<T: IntoValue>(value: Option<&T>) -> usize {
    let mut ser = SizeEstimatingSerializer::new();
    ser.flat = true;
    if let Some(value) = value {
        match IntoValue::serialize_payload(value, &mut ser, SkipSerialization::default()) {
            Ok(()) | Err(SizeError::ShortCircuit) => {}
            Err(err) => panic!("unexpected error estimating size: {err}"),
        }
    }
    ser.size()
}

/// Helper serializer that efficiently determines how much space something might take.
///
/// This counts in estimated bytes.
#[derive(Default)]
struct SizeEstimatingSerializer {
    size: usize,
    item_stack: SmallVec<[bool; 16]>,
    flat: bool,
}

impl SizeEstimatingSerializer {
    /// Creates a new serializer
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the calculated size
    pub fn size(&self) -> usize {
        self.size
    }

    #[inline]
    fn count_size(&mut self, incr: usize) {
        if self.flat && !self.item_stack.is_empty() {
            return;
        }

        self.size += incr;
    }

    fn push(&mut self) {
        self.item_stack.push(false);
    }

    fn pop(&mut self) {
        self.item_stack.pop();
    }

    fn count_comma_sep(&mut self) {
        if let Some(state) = self.item_stack.last_mut() {
            if !*state {
                *state = true;
            } else {
                self.count_size(1);
            }
        }
    }
}

impl ser::Serializer for &mut SizeEstimatingSerializer {
    type Ok = ();
    type Error = SizeError;

    type SerializeSeq = Self;
    type SerializeTuple = Self;
    type SerializeTupleStruct = Self;
    type SerializeTupleVariant = Self;
    type SerializeMap = Self;
    type SerializeStruct = Self;
    type SerializeStructVariant = Self;

    #[inline]
    fn serialize_bool(self, v: bool) -> Result<(), SizeError> {
        self.count_size(if v { 4 } else { 5 });
        Ok(())
    }

    #[inline(always)]
    fn serialize_i8(self, v: i8) -> Result<(), SizeError> {
        self.serialize_i64(i64::from(v))
    }

    #[inline(always)]
    fn serialize_i16(self, v: i16) -> Result<(), SizeError> {
        self.serialize_i64(i64::from(v))
    }

    #[inline(always)]
    fn serialize_i32(self, v: i32) -> Result<(), SizeError> {
        self.serialize_i64(i64::from(v))
    }

    #[inline]
    fn serialize_i64(self, v: i64) -> Result<(), SizeError> {
        let len = u64_decimal_len(v.unsigned_abs()) + usize::from(v < 0);
        self.count_size(len);
        Ok(())
    }

    #[inline(always)]
    fn serialize_u8(self, v: u8) -> Result<(), SizeError> {
        self.serialize_u64(u64::from(v))
    }

    #[inline(always)]
    fn serialize_u16(self, v: u16) -> Result<(), SizeError> {
        self.serialize_u64(u64::from(v))
    }

    #[inline(always)]
    fn serialize_u32(self, v: u32) -> Result<(), SizeError> {
        self.serialize_u64(u64::from(v))
    }

    #[inline]
    fn serialize_u64(self, v: u64) -> Result<(), SizeError> {
        self.count_size(u64_decimal_len(v));
        Ok(())
    }

    #[inline(always)]
    fn serialize_f32(self, v: f32) -> Result<(), SizeError> {
        self.serialize_f64(f64::from(v))
    }

    #[inline]
    fn serialize_f64(self, v: f64) -> Result<(), SizeError> {
        let mut w = LenWriter(0);
        let _ = write!(w, "{v}");
        self.count_size(w.0);
        Ok(())
    }

    #[inline(always)]
    fn serialize_char(self, _v: char) -> Result<(), SizeError> {
        self.count_size(1);
        Ok(())
    }

    #[inline(always)]
    fn serialize_str(self, v: &str) -> Result<(), SizeError> {
        self.count_size(v.len() + 2);
        Ok(())
    }

    fn serialize_bytes(self, v: &[u8]) -> Result<(), SizeError> {
        use serde::ser::SerializeSeq;
        let mut seq = self.serialize_seq(Some(v.len()))?;
        for byte in v {
            seq.serialize_element(byte)?;
        }
        seq.end()
    }

    #[inline(always)]
    fn serialize_none(self) -> Result<(), SizeError> {
        self.serialize_unit()
    }

    #[inline(always)]
    fn serialize_some<T>(self, value: &T) -> Result<(), SizeError>
    where
        T: ?Sized + Serialize,
    {
        value.serialize(self)
    }

    #[inline(always)]
    fn serialize_unit(self) -> Result<(), SizeError> {
        self.count_size(4);
        Ok(())
    }

    #[inline(always)]
    fn serialize_unit_struct(self, _name: &'static str) -> Result<(), SizeError> {
        self.serialize_unit()
    }

    #[inline(always)]
    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
    ) -> Result<(), SizeError> {
        self.serialize_str(variant)
    }

    #[inline(always)]
    fn serialize_newtype_struct<T>(self, _name: &'static str, value: &T) -> Result<(), SizeError>
    where
        T: ?Sized + Serialize,
    {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T>(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<(), SizeError>
    where
        T: ?Sized + Serialize,
    {
        // { x : y }
        self.count_size(3);
        variant.serialize(&mut *self)?;
        value.serialize(&mut *self)?;
        Ok(())
    }

    fn serialize_seq(self, _len: Option<usize>) -> Result<Self::SerializeSeq, SizeError> {
        if self.flat {
            self.size += 2;
            return Err(SizeError::ShortCircuit);
        }
        self.count_size(1);
        self.push();
        Ok(self)
    }

    #[inline(always)]
    fn serialize_tuple(self, len: usize) -> Result<Self::SerializeTuple, SizeError> {
        self.serialize_seq(Some(len))
    }

    #[inline(always)]
    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleStruct, SizeError> {
        self.serialize_seq(Some(len))
    }

    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeTupleVariant, SizeError> {
        // { x: [
        self.count_size(3);
        variant.serialize(&mut *self)?;
        Ok(self)
    }

    fn serialize_map(self, _len: Option<usize>) -> Result<Self::SerializeMap, SizeError> {
        if self.flat {
            self.size += 2;
            return Err(SizeError::ShortCircuit);
        }
        // {
        self.count_size(1);
        self.push();
        Ok(self)
    }

    #[inline(always)]
    fn serialize_struct(
        self,
        _name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStruct, SizeError> {
        self.serialize_map(Some(len))
    }

    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeStructVariant, SizeError> {
        // { x: {
        self.count_size(3);
        variant.serialize(&mut *self)?;
        Ok(self)
    }
}

impl ser::SerializeSeq for &mut SizeEstimatingSerializer {
    type Ok = ();
    type Error = SizeError;

    fn serialize_element<T>(&mut self, value: &T) -> Result<(), SizeError>
    where
        T: ?Sized + Serialize,
    {
        self.count_comma_sep();
        value.serialize(&mut **self)
    }

    fn end(self) -> Result<(), SizeError> {
        self.pop();
        self.count_size(1);
        Ok(())
    }
}

// Same thing but for tuples.
impl ser::SerializeTuple for &mut SizeEstimatingSerializer {
    type Ok = ();
    type Error = SizeError;

    fn serialize_element<T>(&mut self, value: &T) -> Result<(), SizeError>
    where
        T: ?Sized + Serialize,
    {
        self.count_comma_sep();
        value.serialize(&mut **self)
    }

    #[inline(always)]
    fn end(self) -> Result<(), SizeError> {
        self.count_size(1);
        Ok(())
    }
}

// Same thing but for tuple structs.
impl ser::SerializeTupleStruct for &mut SizeEstimatingSerializer {
    type Ok = ();
    type Error = SizeError;

    fn serialize_field<T>(&mut self, value: &T) -> Result<(), SizeError>
    where
        T: ?Sized + Serialize,
    {
        self.count_comma_sep();
        value.serialize(&mut **self)
    }

    #[inline(always)]
    fn end(self) -> Result<(), SizeError> {
        self.count_size(1);
        Ok(())
    }
}

impl ser::SerializeTupleVariant for &mut SizeEstimatingSerializer {
    type Ok = ();
    type Error = SizeError;

    fn serialize_field<T>(&mut self, value: &T) -> Result<(), SizeError>
    where
        T: ?Sized + Serialize,
    {
        self.count_comma_sep();
        value.serialize(&mut **self)
    }

    #[inline(always)]
    fn end(self) -> Result<(), SizeError> {
        self.count_size(2);
        Ok(())
    }
}

impl ser::SerializeMap for &mut SizeEstimatingSerializer {
    type Ok = ();
    type Error = SizeError;

    fn serialize_key<T>(&mut self, key: &T) -> Result<(), SizeError>
    where
        T: ?Sized + Serialize,
    {
        self.count_comma_sep();
        key.serialize(&mut **self)
    }

    fn serialize_value<T>(&mut self, value: &T) -> Result<(), SizeError>
    where
        T: ?Sized + Serialize,
    {
        self.count_size(1);
        value.serialize(&mut **self)
    }

    #[inline(always)]
    fn end(self) -> Result<(), SizeError> {
        self.pop();
        self.count_size(1);
        Ok(())
    }
}

impl ser::SerializeStruct for &mut SizeEstimatingSerializer {
    type Ok = ();
    type Error = SizeError;

    fn serialize_field<T>(&mut self, key: &'static str, value: &T) -> Result<(), SizeError>
    where
        T: ?Sized + Serialize,
    {
        self.count_comma_sep();
        self.count_size(2);
        key.serialize(&mut **self)?;
        value.serialize(&mut **self)
    }

    #[inline(always)]
    fn end(self) -> Result<(), SizeError> {
        self.count_size(1);
        Ok(())
    }
}

impl ser::SerializeStructVariant for &mut SizeEstimatingSerializer {
    type Ok = ();
    type Error = SizeError;

    fn serialize_field<T>(&mut self, key: &'static str, value: &T) -> Result<(), SizeError>
    where
        T: ?Sized + Serialize,
    {
        self.count_comma_sep();
        self.count_size(2);
        key.serialize(&mut **self)?;
        value.serialize(&mut **self)
    }

    #[inline(always)]
    fn end(self) -> Result<(), SizeError> {
        self.count_size(2);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::annotated::Annotated;
    use crate::value::{Array, Object, Value};

    #[test]
    fn test_estimate_size() {
        let json = r#"{"a":["Hello","World","aha","hmm",false,{"blub":42,"x":true},null]}"#;
        let value = Annotated::<Object<Value>>::from_json(json).unwrap();
        assert_eq!(estimate_size(value.value()), json.len());
    }

    #[test]
    fn test_estimate_size_flat_scalars() {
        let json = r#"[-17,"foobar",true]"#;
        let value = Annotated::<Array<Value>>::from_json(json).unwrap();
        assert_eq!(estimate_size_flat(value.value()), 2);

        let obj_json = r#"{"a":[1,2,3],"b":{"c":"hello"}}"#;
        let obj = Annotated::<Object<Value>>::from_json(obj_json).unwrap();
        assert_eq!(estimate_size_flat(obj.value()), 2);

        assert_eq!(
            estimate_size_flat(Some(&Value::String("hello".to_owned()))),
            7
        );
        assert_eq!(estimate_size_flat(Some(&Value::Bool(true))), 4);
        assert_eq!(estimate_size_flat(Some(&Value::Bool(false))), 5);
        assert_eq!(estimate_size_flat::<Value>(None), 0);
    }

    #[test]
    fn test_estimate_size_numbers() {
        for v in [i64::MIN, -100, -10, -1, 0, 1, 9, 10, 99, i64::MAX] {
            assert_eq!(estimate_size(Some(&v)), v.to_string().len());
            assert_eq!(estimate_size_flat(Some(&v)), v.to_string().len());
        }
        for v in [0u64, 1, 9, 10, 99, 1_000_000, u64::MAX] {
            assert_eq!(estimate_size(Some(&v)), v.to_string().len());
            assert_eq!(estimate_size_flat(Some(&v)), v.to_string().len());
        }
        for v in [0.0f64, -0.0, 1.0, -42.5, 1700000000.123, f64::MIN_POSITIVE] {
            assert_eq!(estimate_size(Some(&v)), v.to_string().len());
            assert_eq!(estimate_size_flat(Some(&v)), v.to_string().len());
        }
    }

    #[test]
    fn test_estimate_size_flat_does_not_recurse() {
        use crate::traits::Empty;

        #[derive(Debug)]
        struct PanicOnSerialize;

        impl Empty for PanicOnSerialize {
            fn is_empty(&self) -> bool {
                false
            }
        }

        impl IntoValue for PanicOnSerialize {
            fn into_value(self) -> Value {
                unreachable!()
            }

            fn serialize_payload<S>(
                &self,
                _s: S,
                _behavior: SkipSerialization,
            ) -> Result<S::Ok, S::Error>
            where
                Self: Sized,
                S: serde::Serializer,
            {
                panic!("estimate_size_flat must not recurse into container children");
            }
        }

        let arr: Array<PanicOnSerialize> = vec![Annotated::new(PanicOnSerialize)];
        assert_eq!(estimate_size_flat(Some(&arr)), 2);

        let mut obj: Object<PanicOnSerialize> = Object::new();
        obj.insert("k".to_owned(), Annotated::new(PanicOnSerialize));
        assert_eq!(estimate_size_flat(Some(&obj)), 2);
    }
}
