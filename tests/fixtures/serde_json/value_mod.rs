use crate::error::Error;
use crate::io;
use alloc::string::String;
use alloc::vec::Vec;
use core::fmt::{self, Debug, Display};
use core::mem;
use core::str;
use serde::de::DeserializeOwned;
use serde::ser::Serialize;

pub use self::index::Index;
pub use self::ser::Serializer;
pub use crate::map::Map;
pub use crate::number::Number;

#[cfg(feature = "raw_value")]
#[cfg_attr(docsrs, doc(cfg(feature = "raw_value")))]
pub use crate::raw::{to_raw_value, RawValue};

/// Represents any valid JSON value.
///
/// See the [`serde_json::value` module documentation](self) for usage examples.
#[derive(Clone, Eq, PartialEq, Hash)]
pub enum Value {
    /// Represents a JSON null value.
    ///
    /// ```
    /// # use serde_json::json;
    /// #
    /// let v = json!(null);
    /// ```
    Null,

    /// Represents a JSON boolean.
    ///
    /// ```
    /// # use serde_json::json;
    /// #
    /// let v = json!(true);
    /// ```
    Bool(bool),

    /// Represents a JSON number, whether integer or floating point.
    ///
    /// ```
    /// # use serde_json::json;
    /// #
    /// let v = json!(12.5);
    /// ```
    Number(Number),

    /// Represents a JSON string.
    ///
    /// ```
    /// # use serde_json::json;
    /// #
    /// let v = json!("a string");
    /// ```
    String(String),

    /// Represents a JSON array.
    ///
    /// ```
    /// # use serde_json::json;
    /// #
    /// let v = json!(["an", "array"]);
    /// ```
    Array(Vec<Value>),

    /// Represents a JSON object.
    ///
    /// By default the map is backed by a BTreeMap. Enable the `preserve_order`
    /// feature of serde_json to use IndexMap instead, which preserves
    /// entries in the order they are inserted into the map. In particular, this
    /// allows JSON data to be deserialized into a Value and serialized to a
    /// string while retaining the order of map keys in the input.
    ///
    /// ```
    /// # use serde_json::json;
    /// #
    /// let v = json!({ "an": "object" });
    /// ```
    Object(Map<String, Value>),
}

impl Debug for Value {
    fn fmt(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Value::Null => formatter.write_str("Null"),
            Value::Bool(boolean) => write!(formatter, "Bool({})", boolean),
            Value::Number(number) => Debug::fmt(number, formatter),
            Value::String(string) => write!(formatter, "String({:?})", string),
            Value::Array(vec) => {
                tri!(formatter.write_str("Array "));
                Debug::fmt(vec, formatter)
            }
            Value::Object(map) => {
                tri!(formatter.write_str("Object "));
                Debug::fmt(map, formatter)
            }
        }
    }
}

impl Display for Value {
    /// Display a JSON value as a string.
    ///
    /// ```
    /// # use serde_json::json;
    /// #
    /// let json = json!({ "city": "London", "street": "10 Downing Street" });
    ///
    /// // Compact format:
    /// //
    /// // {"city":"London","street":"10 Downing Street"}
    /// let compact = format!("{}", json);
    /// assert_eq!(compact,
    ///     "{\"city\":\"London\",\"street\":\"10 Downing Street\"}");
    ///
    /// // Pretty format:
    /// //
    /// // {
    /// //   "city": "London",
    /// //   "street": "10 Downing Street"
    /// // }
    /// let pretty = format!("{:#}", json);
    /// assert_eq!(pretty,
    ///     "{\n  \"city\": \"London\",\n  \"street\": \"10 Downing Street\"\n}");
    /// ```
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        struct WriterFormatter<'a, 'b: 'a> {
            inner: &'a mut fmt::Formatter<'b>,
        }

        impl<'a, 'b> io::Write for WriterFormatter<'a, 'b> {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                let s = unsafe { str::from_utf8_unchecked(buf) };
                tri!(self.inner.write_str(s).map_err(io_error));
                Ok(buf.len())
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        fn io_error(_: fmt::Error) -> io::Error {
            io::Error::new(io::ErrorKind::Other, "fmt error")
        }

    // ... 792 lines omitted
        }
    }
}
    // ... 789 lines omitted
fn parse_index(s: &str) -> Option<usize> {
    // ... 788 lines omitted
    }
    // ... 787 lines omitted
}
    // ... 786 lines omitted
    pub fn get<I: Index>(&self, index: I) -> Option<&Value> {
    // ... 785 lines omitted
    }
    // ... 784 lines omitted
    pub fn get_mut<I: Index>(&mut self, index: I) -> Option<&mut Value> {
    // ... 783 lines omitted
    }
    // ... 782 lines omitted
    pub fn is_object(&self) -> bool {
    // ... 781 lines omitted
    }
    // ... 780 lines omitted
    pub fn as_object(&self) -> Option<&Map<String, Value>> {
    // ... 779 lines omitted
        }
    }
    // ... 777 lines omitted
    pub fn as_object_mut(&mut self) -> Option<&mut Map<String, Value>> {
    // ... 776 lines omitted
        }
    }
    // ... 774 lines omitted
    pub fn is_array(&self) -> bool {
    // ... 773 lines omitted
    }
    // ... 772 lines omitted
    pub fn as_array(&self) -> Option<&Vec<Value>> {
    // ... 771 lines omitted
        }
    }
    // ... 769 lines omitted
    pub fn as_array_mut(&mut self) -> Option<&mut Vec<Value>> {
    // ... 768 lines omitted
        }
    }
    // ... 766 lines omitted
    pub fn is_string(&self) -> bool {
    // ... 765 lines omitted
    }
    // ... 764 lines omitted
    pub fn as_str(&self) -> Option<&str> {
    // ... 763 lines omitted
        }
    }
    // ... 761 lines omitted
    pub fn is_number(&self) -> bool {
    // ... 760 lines omitted
        }
    }
    // ... 758 lines omitted
    pub fn as_number(&self) -> Option<&Number> {
    // ... 757 lines omitted
        }
    }
    // ... 755 lines omitted
    pub fn is_i64(&self) -> bool {
    // ... 754 lines omitted
        }
    }
    // ... 752 lines omitted
    pub fn is_u64(&self) -> bool {
    // ... 751 lines omitted
        }
    }
    // ... 749 lines omitted
    pub fn is_f64(&self) -> bool {
    // ... 748 lines omitted
        }
    }
    // ... 746 lines omitted
    pub fn as_i64(&self) -> Option<i64> {
    // ... 745 lines omitted
        }
    }
    // ... 743 lines omitted
    pub fn as_u64(&self) -> Option<u64> {
    // ... 742 lines omitted
        }
    }
    // ... 740 lines omitted
    pub fn as_f64(&self) -> Option<f64> {
    // ... 739 lines omitted
        }
    }
    // ... 737 lines omitted
    pub fn is_boolean(&self) -> bool {
    // ... 736 lines omitted
    }
    // ... 735 lines omitted
    pub fn as_bool(&self) -> Option<bool> {
    // ... 734 lines omitted
        }
    }
    // ... 732 lines omitted
    pub fn is_null(&self) -> bool {
    // ... 731 lines omitted
    }
    // ... 730 lines omitted
    pub fn as_null(&self) -> Option<()> {
    // ... 729 lines omitted
        }
    }
    // ... 727 lines omitted
    pub fn pointer(&self, pointer: &str) -> Option<&Value> {
    // ... 726 lines omitted
        }
    // ... 725 lines omitted
        }
    // ... 724 lines omitted
    }
    // ... 723 lines omitted
    pub fn pointer_mut(&mut self, pointer: &str) -> Option<&mut Value> {
    // ... 722 lines omitted
        }
    // ... 721 lines omitted
        }
    // ... 720 lines omitted
    }
    // ... 719 lines omitted
    pub fn take(&mut self) -> Value {
    // ... 718 lines omitted
    }
    // ... 717 lines omitted
    pub fn sort_all_objects(&mut self) {
    // ... 716 lines omitted
        {
    // ... 715 lines omitted
                }
    // ... 714 lines omitted
                }
    // ... 713 lines omitted
            }
        }
    }
}
    // ... 709 lines omitted
    fn default() -> Value {
    // ... 708 lines omitted
    }
}
    // ... 706 lines omitted
    fn default() -> Self {
    // ... 705 lines omitted
    }
}
    // ... 703 lines omitted
pub fn to_value<T>(value: T) -> Result<Value, Error>
    // ... 702 lines omitted
{
    // ... 701 lines omitted
}
    // ... 700 lines omitted
pub fn from_value<T>(value: Value) -> Result<T, Error>
    // ... 699 lines omitted
{
    // ... 698 lines omitted
}
// ... 697 more lines (total: 942)
