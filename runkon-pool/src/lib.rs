//! Pools of places that runs and queue items take and give back, with leases and fencing.
//!
//! A pool limits how many holders use something at once: agent steps, simulators, a merge
//! lane per target branch. A holder ([`Holder`]: a workflow run at a step, a queue item
//! in a phase, or a process outside any run, such as a script that wraps one command) calls [`PoolStore::acquire`]; it gets a [`Place`] when the pool has room
//! and no better-ranked holder is waiting, and otherwise joins the pool's waiters. A place
//! has a lease the holder [`renew`](PoolStore::renew)s and finally
//! [`release`](PoolStore::release)s; a place whose lease runs out is freed by
//! [`reap_expired`](PoolStore::reap_expired). The host grants freed places to the holders
//! [`grantable`](PoolStore::grantable) names.
//!
//! Pools are sized by stored capacities. The [`PoolSpec`]s a store is opened with are
//! recorded as defaults (the last open wins), and a host changes capacity live with
//! [`PoolStore::set_capacity`], an override that wins over the default until its optional
//! time limit passes or [`PoolStore::reset_capacity`] clears it. Every call reads the stored
//! capacity, so every process on one database agrees. A key is a concrete key (`agent`) or a
//! pattern (`merge:*`) that gives each concrete key it matches its own capacity;
//! [`PoolStatus::sized_by`] names the one that sizes a pool. A spec ([`SpecCapacity`]) can
//! make its pools [`unlimited`](PoolSpec::unlimited) (every acquire is granted at once, and
//! the size can't be set) or [`external`](PoolSpec::external) (unlimited, and holding a
//! place is a wait for an outside source, which [`Place::external`] reports).
//! [`PoolStore::status`] reports the pools, and [`PoolStore::sizes`] every stored key and
//! pattern, also one no pool uses, each with its size as one [`PoolCapacity`]: limited
//! (with its default and its [`LiveCapacity`]), unlimited, external, or not configured.
//! [`PoolKey::id`] turns a key into a [`PoolId`], which fits in a URL path. The `runkon-ops`
//! crate has the operations a person runs on pools, with labels, checks and refusals.
//!
//! # Waking a waiting process
//!
//! The [`wake`] module has a stored wake-up signal: a counter, one per database, that the
//! stores raise in the same transaction as each event that can let something start (here a
//! place released or reaped, an expired process waiter reaped, or a pool's size set or
//! reset). The queue runner waits on it
//! with [`WakeWatch`] instead of only polling. SQLite keeps it in `runkon_wake`
//! (`create_wake_table`, `raise_wake`, `SqliteWakeSignal`); the in-memory stores share a
//! [`WakeCounter`] given to their `with_wake`.
//!
//! # Storage boundary
//!
//! [`PoolStore`] (with [`SchemaStore`]) is the whole interface to a backend; its module
//! documents the backend contract. Times come from the caller's `now`; tokens are ULIDs
//! the crate makes; no backend type appears in the trait, the types or [`PoolError`]. This
//! crate depends on no other runkon crate.
//!
//! # Backends
//!
//! - [`InMemoryPoolStore`], always available.
//! - `SqlitePoolStore`, behind the `sqlite` feature. Its tables are described in neutral
//!   terms in `docs/storage/pool-tables.md`, for hosts writing a backend for another
//!   database; `runkon_test_support::pool_store_conformance!` checks a backend.
//!
//! ```
//! use chrono::{Duration, Utc};
//! use runkon_pool::{Holder, InMemoryPoolStore, PoolKey, PoolSpec, PoolStore};
//!
//! # fn main() -> Result<(), runkon_pool::PoolError> {
//! let store = InMemoryPoolStore::new(vec![PoolSpec::new("agent", 1)])?;
//! let agent = PoolKey::new("agent");
//! let now = Utc::now();
//!
//! let place = store
//!     .acquire(&agent, &Holder::run("run-1", "build"), 0, Duration::minutes(5), now)?
//!     .expect("the pool is empty");
//! // The pool is full, so a second run waits.
//! assert!(store
//!     .acquire(&agent, &Holder::run("run-2", "build"), 1, Duration::minutes(5), now)?
//!     .is_none());
//!
//! // A second place, live, for an hour: run-2 is next in line.
//! let until = now + Duration::hours(1);
//! store.set_capacity(&agent, 2, Some(until), now)?;
//! assert_eq!(store.grantable(&agent, now)?, vec![Holder::run("run-2", "build")]);
//! // After the hour the default applies again by itself.
//! assert!(store.grantable(&agent, until)?.is_empty());
//!
//! // Back to the default early; the places already taken are kept.
//! assert!(store.reset_capacity(&agent, now)?);
//! assert!(store.release(&place)?.is_applied());
//! assert_eq!(store.grantable(&agent, now)?, vec![Holder::run("run-2", "build")]);
//! # Ok(())
//! # }
//! ```

#[cfg(feature = "utoipa")]
#[doc(hidden)]
#[path = "openapi.rs"]
pub mod __openapi;
pub mod error;
pub mod id;
pub mod memory;
pub mod schema;
mod spec;
#[cfg(feature = "sqlite")]
pub mod sqlite;
pub mod store;
pub mod types;
pub mod wake;

pub use error::PoolError;
pub use id::PoolId;
pub use memory::InMemoryPoolStore;
pub use schema::{SchemaStore, SchemaVersions, POOL_SCHEMA_VERSION};
#[cfg(feature = "sqlite")]
pub use sqlite::{
    create_wake_table, raise_wake, SchemaFlag, SqlitePoolStore, SqliteWakeSignal, POOL_SCHEMA_DDL,
    WAKE_TABLE_DDL,
};
pub use store::PoolStore;
pub use types::{
    Fenced, Holder, LiveCapacity, Place, PoolCapacity, PoolKey, PoolSize, PoolSpec, PoolStatus,
    SpecCapacity, Waiter,
};
pub use wake::{WakeCounter, WakeMark, WakeSignal, WakeWatch, Woke};

/// Emits a type unchanged, and its `utoipa` schema in runkon's shapes (see the hidden
/// `__openapi` module). Hidden: not part of the crate's API.
///
/// The definition goes inside the macro, without a `ToSchema` derive and without
/// `schema(...)` attributes. Under the calling crate's `utoipa` feature, the macro adds a
/// private copy of the type made from the same tokens, which derives `utoipa::ToSchema`,
/// and implements `ToSchema` for the type by passing the copy's schema through
/// `__openapi::normalize`. Directives come first, each ending in `;`:
/// `omitted("a", "b");` names the serialized fields that are left out of the JSON when they
/// are `None`, `required("a");` the ones that are `required` although they are an `Option`
/// (`schema(required)`), and `deprecated("a");` the ones the description marks deprecated.
///
/// A type with a type parameter also starts with `derive(::utoipa::ToSchema);`, after the
/// directives. For a field of the parameter's type, utoipa's derive writes a use of its own
/// variable with the span of the field's type, which comes from the caller. The variable is
/// only in scope there when the derive's path comes from the caller too.
#[doc(hidden)]
#[macro_export]
macro_rules! __schema_twin {
    (@dir [$($omit:literal),*] [$($mark:tt),*] omitted($($o:literal),* $(,)?); $($rest:tt)*) => {
        $crate::__schema_twin!(@dir [$($omit,)* $($o),*] [$($mark),*] $($rest)*);
    };
    (@dir [$($omit:literal),*] [$($mark:tt),*] required($($r:literal),* $(,)?); $($rest:tt)*) => {
        $crate::__schema_twin!(@dir [$($omit),*] [$($mark,)* $(("required", $r)),*] $($rest)*);
    };
    (@dir [$($omit:literal),*] [$($mark:tt),*] deprecated($($d:literal),* $(,)?); $($rest:tt)*) => {
        $crate::__schema_twin!(@dir [$($omit),*] [$($mark,)* $(("deprecated", $d)),*] $($rest)*);
    };
    (@dir [$($omit:literal),*] [$($mark:tt),*] $($rest:tt)*) => {
        $crate::__schema_twin!(@twin [$($omit),*] [$($mark),*] $($rest)*);
    };
    (@twin [$($omit:literal),*] [$($mark:tt),*]
        $(#[$m:meta])* $vis:vis enum $name:ident { $($body:tt)* }
    ) => {
        $(#[$m])*
        $vis enum $name { $($body)* }

        #[cfg(feature = "utoipa")]
        const _: () = {
            #[derive(::utoipa::ToSchema)]
            $(#[$m])*
            #[allow(dead_code, clippy::all)]
            enum __Twin { $($body)* }

            $crate::__schema_twin!(@impl [$($omit),*] [$($mark),*] $name);
        };
    };
    (@twin [$($omit:literal),*] [$($mark:tt),*]
        $(#[$m:meta])* $vis:vis struct $name:ident { $($body:tt)* }
    ) => {
        $(#[$m])*
        $vis struct $name { $($body)* }

        #[cfg(feature = "utoipa")]
        const _: () = {
            #[derive(::utoipa::ToSchema)]
            $(#[$m])*
            #[allow(dead_code, clippy::all)]
            struct __Twin { $($body)* }

            $crate::__schema_twin!(@impl [$($omit),*] [$($mark),*] $name);
        };
    };
    (@twin [$($omit:literal),*] [$($mark:tt),*]
        derive($($derive:tt)*);
        $(#[$m:meta])* $vis:vis struct $name:ident < $p:ident > { $($body:tt)* }
    ) => {
        $(#[$m])*
        $vis struct $name<$p> { $($body)* }

        #[cfg(feature = "utoipa")]
        const _: () = {
            #[derive($($derive)*)]
            $(#[$m])*
            #[allow(dead_code, clippy::all)]
            struct __Twin<$p> { $($body)* }

            impl<$p: ::utoipa::ToSchema> ::utoipa::__dev::ComposeSchema for $name<$p> {
                fn compose(
                    generics: ::std::vec::Vec<
                        ::utoipa::openapi::RefOr<::utoipa::openapi::schema::Schema>,
                    >,
                ) -> ::utoipa::openapi::RefOr<::utoipa::openapi::schema::Schema> {
                    $crate::__openapi::normalize(
                        ::core::stringify!($name),
                        <__Twin<$p> as ::utoipa::__dev::ComposeSchema>::compose(generics),
                        &[$($omit),*],
                        &[$($mark),*],
                    )
                    .0
                }
            }

            impl<$p: ::utoipa::ToSchema> ::utoipa::ToSchema for $name<$p> {
                fn name() -> ::std::borrow::Cow<'static, str> {
                    $crate::__openapi::name(::core::stringify!($name))
                }

                fn schemas(schemas: &mut $crate::__openapi::Schemas) {
                    $crate::__openapi::collect(
                        ::core::stringify!($name),
                        schemas,
                        || {
                            $crate::__openapi::normalize(
                                ::core::stringify!($name),
                                <__Twin<$p> as ::utoipa::PartialSchema>::schema(),
                                &[$($omit),*],
                        &[$($mark),*],
                            )
                            .1
                        },
                        |schemas| <__Twin<$p> as ::utoipa::ToSchema>::schemas(schemas),
                    );
                }
            }
        };
    };
    (@impl [$($omit:literal),*] [$($mark:tt),*] $name:ident) => {
        impl ::utoipa::__dev::ComposeSchema for $name {
            fn compose(
                generics: ::std::vec::Vec<
                    ::utoipa::openapi::RefOr<::utoipa::openapi::schema::Schema>,
                >,
            ) -> ::utoipa::openapi::RefOr<::utoipa::openapi::schema::Schema> {
                $crate::__openapi::normalize(
                    ::core::stringify!($name),
                    <__Twin as ::utoipa::__dev::ComposeSchema>::compose(generics),
                    &[$($omit),*],
                        &[$($mark),*],
                )
                .0
            }
        }

        impl ::utoipa::ToSchema for $name {
            fn name() -> ::std::borrow::Cow<'static, str> {
                $crate::__openapi::name(::core::stringify!($name))
            }

            fn schemas(schemas: &mut $crate::__openapi::Schemas) {
                $crate::__openapi::collect(
                    ::core::stringify!($name),
                    schemas,
                    || {
                        $crate::__openapi::normalize(
                            ::core::stringify!($name),
                            <__Twin as ::utoipa::PartialSchema>::schema(),
                            &[$($omit),*],
                        &[$($mark),*],
                        )
                        .1
                    },
                    |schemas| <__Twin as ::utoipa::ToSchema>::schemas(schemas),
                );
            }
        }
    };
    (@$($rest:tt)*) => {
        ::core::compile_error!(
            "__schema_twin! takes `omitted(\"field\", ...);`, `required(..);` and \
             `deprecated(..);`, then one enum or struct without a where clause; a struct \
             with a type parameter (at most one) needs `derive(::utoipa::ToSchema);` before it"
        );
    };
    ($($rest:tt)*) => {
        $crate::__schema_twin!(@dir [] [] $($rest)*);
    };
}
