// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::any::{Any, TypeId};
use std::collections::BTreeMap;
use std::fmt::{Debug, Display, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion_expr_common::dyn_eq::{DynEq, DynHash};

/// What a query asks of a table, beyond its name, such as reading it as of a
/// version for a time travel query, or a hint about how to scan it.
///
/// A request holds at most one [`TableRequestEntry`] of each type. It is
/// determined from the SQL text of a query before its tables are retrieved
/// from the catalog, and passed to [`SchemaProvider::table_with_request`], so
/// the catalog can return a table that serves the request.
///
/// A request does not identify the data a table provider reads: two
/// different requests may be served by reading the same data, such as two
/// timestamps between the same commits. The table provider reports what it
/// reads with [`TableProvider::read_identity`].
///
/// [`SchemaProvider::table_with_request`]: https://docs.rs/datafusion/latest/datafusion/catalog/trait.SchemaProvider.html#method.table_with_request
/// [`TableProvider::read_identity`]: https://docs.rs/datafusion/latest/datafusion/catalog/trait.TableProvider.html#method.read_identity
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct TableRequest {
    entries: BTreeMap<TypeId, Arc<dyn TableRequestEntry>>,
}

impl TableRequest {
    /// Creates an empty request, which asks for the table by name only
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns `true` if the request asks for the table by name only
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Adds `entry` to the request, replacing the entry of the same type.
    /// Returns `true` if an entry was replaced.
    pub fn insert<T: TableRequestEntry + 'static>(&mut self, entry: T) -> bool {
        self.entries
            .insert(TypeId::of::<T>(), Arc::new(entry))
            .is_some()
    }

    /// Adds `entry` to the request, replacing the entry of the same type
    pub fn with<T: TableRequestEntry + 'static>(mut self, entry: T) -> Self {
        self.insert(entry);
        self
    }

    /// Removes the entry of type `T`. Returns `true` if it was present.
    pub fn remove<T: TableRequestEntry + 'static>(&mut self) -> bool {
        self.entries.remove(&TypeId::of::<T>()).is_some()
    }

    /// Returns the entry of type `T`, if any
    pub fn get<T: TableRequestEntry + 'static>(&self) -> Option<&T> {
        self.entries.get(&TypeId::of::<T>())?.downcast_ref()
    }

    /// Returns the entries of the request, in no particular order
    pub fn entries(&self) -> impl Iterator<Item = &Arc<dyn TableRequestEntry>> {
        self.entries.values()
    }
}

impl Display for TableRequest {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        // Sorted, as the order of type ids is arbitrary
        let mut entries: Vec<String> = self.entries().map(|e| e.to_string()).collect();
        entries.sort();
        write!(f, "{}", entries.join(", "))
    }
}

/// An entry of a [`TableRequest`].
///
/// # Example
///
/// ```
/// # use std::fmt::{Display, Formatter};
/// # use datafusion_expr::TableRequestEntry;
/// /// Asks to scan the table with the index named `0`
/// #[derive(Debug, PartialEq, Eq, Hash)]
/// struct UseIndex(String);
///
/// impl Display for UseIndex {
///     fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
///         write!(f, "use index {}", self.0)
///     }
/// }
///
/// impl TableRequestEntry for UseIndex {}
/// ```
pub trait TableRequestEntry:
    Any + Debug + Display + Send + Sync + DynEq + DynHash
{
}

impl dyn TableRequestEntry {
    /// Returns `true` if the entry is of type `T`.
    pub fn is<T: TableRequestEntry>(&self) -> bool {
        (self as &dyn Any).is::<T>()
    }

    /// Attempts to downcast this entry to a concrete type `T`, returning
    /// `None` if it is not of that type.
    ///
    /// Works correctly when called on `Arc<dyn TableRequestEntry>` via auto-deref,
    /// unlike `(&arc as &dyn Any).downcast_ref::<T>()` which would attempt to
    /// downcast the `Arc` itself.
    pub fn downcast_ref<T: TableRequestEntry>(&self) -> Option<&T> {
        (self as &dyn Any).downcast_ref()
    }
}

impl PartialEq for dyn TableRequestEntry {
    fn eq(&self, other: &Self) -> bool {
        self.dyn_eq(other as &dyn Any)
    }
}

impl Eq for dyn TableRequestEntry {}

impl Hash for dyn TableRequestEntry {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.dyn_hash(state);
    }
}

/// Identifies the data a table provider reads, such as a snapshot of the
/// table.
///
/// Reported by [`TableProvider::read_identity`]. Scans of the same table with
/// equal identities are assumed to read the same data, and may be merged by
/// the optimizer, while scans with different identities are not. An identity
/// must therefore identify the data exactly: two scans with equal identities
/// that read different data can produce wrong results. The identity is shown
/// in `EXPLAIN`, after the name of the table.
///
/// The identity may differ from the [`TableRequest`] the provider serves: for
/// example, a request for the state of a table at a point in time may be
/// served by the latest snapshot committed at or before it, which is then the
/// identity.
///
/// To serialize plans with `datafusion-proto`, implement
/// [`LogicalExtensionCodec::try_encode_read_identity`] and
/// [`LogicalExtensionCodec::try_decode_read_identity`]. To unparse plans to
/// SQL, implement [`Dialect::read_identity_to_sql`].
///
/// [`TableProvider::read_identity`]: https://docs.rs/datafusion/latest/datafusion/catalog/trait.TableProvider.html#method.read_identity
/// [`LogicalExtensionCodec::try_encode_read_identity`]: https://docs.rs/datafusion-proto/latest/datafusion_proto/logical_plan/trait.LogicalExtensionCodec.html#method.try_encode_read_identity
/// [`LogicalExtensionCodec::try_decode_read_identity`]: https://docs.rs/datafusion-proto/latest/datafusion_proto/logical_plan/trait.LogicalExtensionCodec.html#method.try_decode_read_identity
/// [`Dialect::read_identity_to_sql`]: https://docs.rs/datafusion/latest/datafusion/sql/unparser/dialect/trait.Dialect.html#method.read_identity_to_sql
///
/// # Example
///
/// ```
/// # use std::fmt::{Display, Formatter};
/// # use datafusion_expr::TableReadIdentity;
/// /// The changes between two snapshots of a table
/// #[derive(Debug, PartialEq, Eq, Hash)]
/// struct Changes {
///     from: u64,
///     to: u64,
/// }
///
/// impl Display for Changes {
///     fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
///         write!(f, "changes {}..{}", self.from, self.to)
///     }
/// }
///
/// impl TableReadIdentity for Changes {}
/// ```
pub trait TableReadIdentity:
    Any + Debug + Display + Send + Sync + DynEq + DynHash
{
}

impl dyn TableReadIdentity {
    /// Returns `true` if the identity is of type `T`.
    pub fn is<T: TableReadIdentity>(&self) -> bool {
        (self as &dyn Any).is::<T>()
    }

    /// Attempts to downcast this identity to a concrete type `T`, returning
    /// `None` if it is not of that type.
    ///
    /// Works correctly when called on `Arc<dyn TableReadIdentity>` via auto-deref,
    /// unlike `(&arc as &dyn Any).downcast_ref::<T>()` which would attempt to
    /// downcast the `Arc` itself.
    pub fn downcast_ref<T: TableReadIdentity>(&self) -> Option<&T> {
        (self as &dyn Any).downcast_ref()
    }
}

impl PartialEq for dyn TableReadIdentity {
    fn eq(&self, other: &Self) -> bool {
        self.dyn_eq(other as &dyn Any)
    }
}

impl Eq for dyn TableReadIdentity {}

impl Hash for dyn TableReadIdentity {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.dyn_hash(state);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct A(i64);

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct B(i64);

    macro_rules! entry {
        ($t:ident) => {
            impl Display for $t {
                fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
                    write!(f, "{} {}", stringify!($t), self.0)
                }
            }

            impl TableRequestEntry for $t {}
        };
    }
    entry!(A);
    entry!(B);

    #[test]
    fn entries_are_keyed_by_type() {
        let mut request = TableRequest::new().with(B(1));
        assert!(!request.insert(A(2)));
        assert!(request.insert(B(3)));
        assert_eq!(request.to_string(), "A 2, B 3");
        assert_eq!(request.get::<B>(), Some(&B(3)));
        assert!(request.remove::<A>());
        assert!(!request.remove::<A>());
        assert_eq!(request.to_string(), "B 3");
    }

    #[test]
    fn equality_ignores_insertion_order() {
        let a = TableRequest::new().with(A(1)).with(B(2));
        let b = TableRequest::new().with(B(2)).with(A(1));
        assert_eq!(a, b);
        assert_ne!(a, TableRequest::new().with(A(1)));
    }
}
