use crate::error::Error;
use crate::value::Value;
use alloc::string::String;
#[cfg(feature = "preserve_order")]
use alloc::vec::Vec;
use core::borrow::Borrow;
use core::fmt::{self, Debug};
use core::hash::{Hash, Hasher};
use core::iter::FusedIterator;
#[cfg(feature = "preserve_order")]
use core::mem;
use core::ops;
use serde::de;

#[cfg(not(feature = "preserve_order"))]
use alloc::collections::{btree_map, BTreeMap};
#[cfg(feature = "preserve_order")]
use indexmap::IndexMap;

/// Represents a JSON key/value type.
pub struct Map<K, V> {
    map: MapImpl<K, V>,
}

#[cfg(not(feature = "preserve_order"))]
type MapImpl<K, V> = BTreeMap<K, V>;
#[cfg(feature = "preserve_order")]
type MapImpl<K, V> = IndexMap<K, V>;

impl Map<String, Value> {
    /// Makes a new empty Map.
    #[inline]
    pub fn new() -> Self {
        Map {
            map: MapImpl::new(),
        }
    }

    /// Makes a new empty Map with the given initial capacity.
    #[inline]
    pub fn with_capacity(capacity: usize) -> Self {
        Map {
            #[cfg(not(feature = "preserve_order"))]
            map: {
                let _ = capacity;
                BTreeMap::new()
            },
            #[cfg(feature = "preserve_order")]
            map: IndexMap::with_capacity(capacity),
        }
    }

    /// Clears the map, removing all values.
    #[inline]
    pub fn clear(&mut self) {
        self.map.clear();
    }

    /// Returns a reference to the value corresponding to the key.
    ///
    /// The key may be any borrowed form of the map's key type, but the ordering
    /// on the borrowed form *must* match the ordering on the key type.
    #[inline]
    pub fn get<Q>(&self, key: &Q) -> Option<&Value>
    where
        String: Borrow<Q>,
        Q: ?Sized + Ord + Eq + Hash,
    {
        self.map.get(key)
    }

    /// Returns true if the map contains a value for the specified key.
    ///
    /// The key may be any borrowed form of the map's key type, but the ordering
    /// on the borrowed form *must* match the ordering on the key type.
    #[inline]
    pub fn contains_key<Q>(&self, key: &Q) -> bool
    where
        String: Borrow<Q>,
        Q: ?Sized + Ord + Eq + Hash,
    {
        self.map.contains_key(key)
    }

    /// Returns a mutable reference to the value corresponding to the key.
    ///
    /// The key may be any borrowed form of the map's key type, but the ordering
    /// on the borrowed form *must* match the ordering on the key type.
    #[inline]
    pub fn get_mut<Q>(&mut self, key: &Q) -> Option<&mut Value>
    where
        String: Borrow<Q>,
        Q: ?Sized + Ord + Eq + Hash,
    {
        self.map.get_mut(key)
    }

    /// Returns the key-value pair matching the given key.
    ///
    /// The key may be any borrowed form of the map's key type, but the ordering
    /// on the borrowed form *must* match the ordering on the key type.
    #[inline]
    pub fn get_key_value<Q>(&self, key: &Q) -> Option<(&String, &Value)>
    where
        String: Borrow<Q>,
        Q: ?Sized + Ord + Eq + Hash,
    {
        self.map.get_key_value(key)
    }

    /// Inserts a key-value pair into the map.
    ///
    /// If the map did not have this key present, `None` is returned.
    ///
    /// If the map did have this key present, the value is updated, and the old
    /// value is returned.
    #[inline]
    pub fn insert(&mut self, k: String, v: Value) -> Option<Value> {
        self.map.insert(k, v)
    }

    /// Insert a key-value pair in the map at the given index.
    ///
    /// If the map did not have this key present, `None` is returned.
    ///
    /// If the map did have this key present, the key is moved to the new
    /// position, the value is updated, and the old value is returned.
    #[cfg(feature = "preserve_order")]
    #[cfg_attr(docsrs, doc(cfg(feature = "preserve_order")))]
    #[inline]
    pub fn shift_insert(&mut self, index: usize, k: String, v: Value) -> Option<Value> {
        self.map.shift_insert(index, k, v)
    }

    /// Removes a key from the map, returning the value at the key if the key
    /// was previously in the map.
    ///
    /// The key may be any borrowed form of the map's key type, but the ordering
    /// on the borrowed form *must* match the ordering on the key type.
    ///
    /// If serde_json's "preserve_order" is enabled, `.remove(key)` is
    /// equivalent to [`.swap_remove(key)`][Self::swap_remove], replacing this
    /// entry's position with the last element. If you need to preserve the
    /// relative order of the keys in the map, use
    /// [`.shift_remove(key)`][Self::shift_remove] instead.
    #[inline]
    pub fn remove<Q>(&mut self, key: &Q) -> Option<Value>
    where
        String: Borrow<Q>,
        Q: ?Sized + Ord + Eq + Hash,
    {
    // ... 1021 lines omitted
    }
    // ... 1020 lines omitted
    pub fn remove_entry<Q>(&mut self, key: &Q) -> Option<(String, Value)>
    // ... 1019 lines omitted
    {
    // ... 1018 lines omitted
    }
    // ... 1017 lines omitted
    pub fn swap_remove<Q>(&mut self, key: &Q) -> Option<Value>
    // ... 1016 lines omitted
    {
    // ... 1015 lines omitted
    }
    // ... 1014 lines omitted
    pub fn swap_remove_entry<Q>(&mut self, key: &Q) -> Option<(String, Value)>
    // ... 1013 lines omitted
    {
    // ... 1012 lines omitted
    }
    // ... 1011 lines omitted
    pub fn shift_remove<Q>(&mut self, key: &Q) -> Option<Value>
    // ... 1010 lines omitted
    {
    // ... 1009 lines omitted
    }
    // ... 1008 lines omitted
    pub fn shift_remove_entry<Q>(&mut self, key: &Q) -> Option<(String, Value)>
    // ... 1007 lines omitted
    {
    // ... 1006 lines omitted
    }
    // ... 1005 lines omitted
    pub fn append(&mut self, other: &mut Self) {
    // ... 1004 lines omitted
    }
    // ... 1003 lines omitted
    pub fn entry<S>(&mut self, key: S) -> Entry
    // ... 1002 lines omitted
    {
    // ... 1001 lines omitted
        use alloc::collections::btree_map::Entry as EntryImpl;
    // ... 1000 lines omitted
        use indexmap::map::Entry as EntryImpl;
    // ... 999 lines omitted
        }
    }
    // ... 997 lines omitted
    pub fn len(&self) -> usize {
    // ... 996 lines omitted
    }
    // ... 995 lines omitted
    pub fn is_empty(&self) -> bool {
    // ... 994 lines omitted
    }
    // ... 993 lines omitted
    pub fn iter(&self) -> Iter {
    // ... 992 lines omitted
        }
    }
    // ... 990 lines omitted
    pub fn iter_mut(&mut self) -> IterMut {
    // ... 989 lines omitted
        }
    }
    // ... 987 lines omitted
    pub fn keys(&self) -> Keys {
    // ... 986 lines omitted
        }
    }
    // ... 984 lines omitted
    pub fn values(&self) -> Values {
    // ... 983 lines omitted
        }
    }
    // ... 981 lines omitted
    pub fn values_mut(&mut self) -> ValuesMut {
    // ... 980 lines omitted
        }
    }
    // ... 978 lines omitted
    pub fn into_values(self) -> IntoValues {
    // ... 977 lines omitted
        }
    }
    // ... 975 lines omitted
    pub fn retain<F>(&mut self, f: F)
    // ... 974 lines omitted
    {
    // ... 973 lines omitted
    }
    // ... 972 lines omitted
    pub fn sort_keys(&mut self) {
    // ... 971 lines omitted
    }
}
    // ... 969 lines omitted
    fn default() -> Self {
    // ... 968 lines omitted
        }
    }
}
    // ... 965 lines omitted
    fn clone(&self) -> Self {
    // ... 964 lines omitted
        }
    }
    // ... 962 lines omitted
    fn clone_from(&mut self, source: &Self) {
    // ... 961 lines omitted
    }
}
    // ... 959 lines omitted
    fn eq(&self, other: &Self) -> bool {
    // ... 958 lines omitted
    }
}
    // ... 956 lines omitted
    fn hash<H: Hasher>(&self, state: &mut H) {
    // ... 955 lines omitted
        {
    // ... 954 lines omitted
        }
    // ... 953 lines omitted
        {
    // ... 952 lines omitted
        }
    }
}
    // ... 949 lines omitted
{
    type Output = Value;
    // ... 947 lines omitted
    fn index(&self, index: &Q) -> &Value {
    // ... 946 lines omitted
    }
}
    // ... 944 lines omitted
{
    fn index_mut(&mut self, index: &Q) -> &mut Value {
    // ... 942 lines omitted
    }
}
    // ... 940 lines omitted
    fn fmt(&self, formatter: &mut fmt::Formatter) -> Result<(), fmt::Error> {
    // ... 939 lines omitted
    }
}
    // ... 937 lines omitted
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    // ... 936 lines omitted
    {
        use serde::ser::SerializeMap;
    // ... 934 lines omitted
        }
    // ... 933 lines omitted
    }
}
    // ... 931 lines omitted
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    // ... 930 lines omitted
    {
        struct Visitor;
    // ... 928 lines omitted
            type Value = Map<String, Value>;
    // ... 927 lines omitted
            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
    // ... 926 lines omitted
            }
    // ... 925 lines omitted
            fn visit_unit<E>(self) -> Result<Self::Value, E>
    // ... 924 lines omitted
            {
    // ... 923 lines omitted
            }
    // ... 922 lines omitted
            fn visit_map<V>(self, mut visitor: V) -> Result<Self::Value, V::Error>
    // ... 921 lines omitted
            {
    // ... 920 lines omitted
                }
    // ... 919 lines omitted
            }
        }
    // ... 917 lines omitted
    }
}
    // ... 915 lines omitted
    fn from_iter<T>(iter: T) -> Self
    // ... 914 lines omitted
    {
    // ... 913 lines omitted
        }
    }
}
    // ... 910 lines omitted
    fn extend<T>(&mut self, iter: T)
    // ... 909 lines omitted
    {
    // ... 908 lines omitted
    }
}
    // ... 906 lines omitted
            type Item = $item;
    // ... 905 lines omitted
            fn next(&mut self) -> Option<Self::Item> {
    // ... 904 lines omitted
            }
    // ... 903 lines omitted
            fn size_hint(&self) -> (usize, Option<usize>) {
    // ... 902 lines omitted
            }
        }
    // ... 900 lines omitted
            fn next_back(&mut self) -> Option<Self::Item> {
    // ... 899 lines omitted
            }
        }
    // ... 897 lines omitted
            fn len(&self) -> usize {
    // ... 896 lines omitted
            }
        }
    // ... 894 lines omitted
    }
}
    // ... 892 lines omitted
    type Deserializer = Self;
    // ... 891 lines omitted
    fn into_deserializer(self) -> Self::Deserializer {
    // ... 890 lines omitted
    }
}
    // ... 888 lines omitted
    type Deserializer = Self;
    // ... 887 lines omitted
    fn into_deserializer(self) -> Self::Deserializer {
    // ... 886 lines omitted
    }
}
    // ... 884 lines omitted
pub enum Entry<'a> {
    // ... 883 lines omitted
}
    // ... 882 lines omitted
pub struct VacantEntry<'a> {
    // ... 881 lines omitted
}
    // ... 880 lines omitted
pub struct OccupiedEntry<'a> {
    // ... 879 lines omitted
}
    // ... 878 lines omitted
type VacantEntryImpl<'a> = btree_map::VacantEntry<'a, String, Value>;
    // ... 877 lines omitted
type VacantEntryImpl<'a> = indexmap::map::VacantEntry<'a, String, Value>;
    // ... 876 lines omitted
type OccupiedEntryImpl<'a> = btree_map::OccupiedEntry<'a, String, Value>;
    // ... 875 lines omitted
type OccupiedEntryImpl<'a> = indexmap::map::OccupiedEntry<'a, String, Value>;
    // ... 874 lines omitted
    pub fn key(&self) -> &String {
// ... 873 more lines (total: 1172)
