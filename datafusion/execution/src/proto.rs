// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! The function faces of the session-scoped [`ProtoDecoderRegistry`].
//!
//! A stateful function writes its state with its `try_encode_state` hook.
//! The wire carries the state's `type_name` next to the instance's SQL name.
//! The decoding session rebuilds the instance with the decoder registered
//! under that type name.
//!
//! | Function kind | Encode hook | Decoder trait |
//! |---|---|---|
//! | Scalar | [`ScalarUDFImpl::try_encode_state`] | [`ScalarUdfFromProto`] |
//! | Aggregate | [`AggregateUDFImpl::try_encode_state`] | [`AggregateUdfFromProto`] |
//! | Window | [`WindowUDFImpl::try_encode_state`] | [`WindowUdfFromProto`] |
//! | Higher-order | [`HigherOrderUDFImpl::try_encode_state`] | [`HigherOrderUdfFromProto`] |
//!
//! [`ScalarUDFImpl::try_encode_state`]: datafusion_expr::ScalarUDFImpl::try_encode_state
//! [`AggregateUDFImpl::try_encode_state`]: datafusion_expr::AggregateUDFImpl::try_encode_state
//! [`WindowUDFImpl::try_encode_state`]: datafusion_expr::WindowUDFImpl::try_encode_state
//! [`HigherOrderUDFImpl::try_encode_state`]: datafusion_expr::HigherOrderUDFImpl::try_encode_state

use std::sync::Arc;

use datafusion_common::Result;
use datafusion_expr::{AggregateUDF, HigherOrderUDF, ScalarUDF, WindowUDF};
pub use datafusion_proto_models::ProtoDecoderRegistry;

use crate::TaskContext;

/// The constructor that rebuilds a stateful scalar UDF from the
/// [`UDFState`](datafusion_expr::UDFState) its
/// [`try_encode_state`](datafusion_expr::ScalarUDFImpl::try_encode_state)
/// wrote.
pub trait ScalarUdfFromProto: 'static {
    /// The registry key. It must equal the `type_name` that
    /// `try_encode_state` writes. Namespace it with the owning crate.
    const NAME: &'static str;

    /// Rebuild the function from `payload`. `name` is the SQL name the
    /// instance was written under, and the returned function must report it
    /// from [`ScalarUDF::name`].
    fn try_from_proto(
        payload: &[u8],
        name: &str,
        ctx: &TaskContext,
    ) -> Result<Arc<ScalarUDF>>;

    /// Register this decoder in `registry`, under [`Self::NAME`].
    fn register_proto(registry: &mut ProtoDecoderRegistry) -> Result<()> {
        registry.register_decoder::<ScalarUDF, Self, ScalarUdfDecoder>(
            Self::NAME,
            Self::try_from_proto,
        )
    }
}

type ScalarUdfDecoder = fn(&[u8], &str, &TaskContext) -> Result<Arc<ScalarUDF>>;

/// Decode `payload` with the scalar UDF decoder registered under
/// `type_name`. `None` means no decoder is registered under `type_name`.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
pub fn decode_scalar_udf(
    registry: &ProtoDecoderRegistry,
    type_name: &str,
    payload: &[u8],
    name: &str,
    ctx: &TaskContext,
) -> Option<Result<Arc<ScalarUDF>>> {
    let decoder = registry.decoder::<ScalarUDF, ScalarUdfDecoder>(type_name)?;
    Some(decoder(payload, name, ctx))
}

/// Every scalar UDF type name registered in `registry`, in arbitrary order.
pub fn scalar_udf_names(registry: &ProtoDecoderRegistry) -> impl Iterator<Item = &str> {
    registry.names::<ScalarUDF>()
}

/// The constructor that rebuilds a stateful aggregate UDF from the
/// [`UDFState`](datafusion_expr::UDFState) its
/// [`try_encode_state`](datafusion_expr::AggregateUDFImpl::try_encode_state)
/// wrote.
pub trait AggregateUdfFromProto: 'static {
    /// The registry key. It must equal the `type_name` that
    /// `try_encode_state` writes. Namespace it with the owning crate.
    const NAME: &'static str;

    /// Rebuild the function from `payload`. `name` is the SQL name the
    /// instance was written under, and the returned function must report it
    /// from [`AggregateUDF::name`].
    fn try_from_proto(
        payload: &[u8],
        name: &str,
        ctx: &TaskContext,
    ) -> Result<Arc<AggregateUDF>>;

    /// Register this decoder in `registry`, under [`Self::NAME`].
    fn register_proto(registry: &mut ProtoDecoderRegistry) -> Result<()> {
        registry.register_decoder::<AggregateUDF, Self, AggregateUdfDecoder>(
            Self::NAME,
            Self::try_from_proto,
        )
    }
}

type AggregateUdfDecoder = fn(&[u8], &str, &TaskContext) -> Result<Arc<AggregateUDF>>;

/// Decode `payload` with the aggregate UDF decoder registered under
/// `type_name`. `None` means no decoder is registered under `type_name`.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
pub fn decode_aggregate_udf(
    registry: &ProtoDecoderRegistry,
    type_name: &str,
    payload: &[u8],
    name: &str,
    ctx: &TaskContext,
) -> Option<Result<Arc<AggregateUDF>>> {
    let decoder = registry.decoder::<AggregateUDF, AggregateUdfDecoder>(type_name)?;
    Some(decoder(payload, name, ctx))
}

/// Every aggregate UDF type name registered in `registry`, in arbitrary order.
pub fn aggregate_udf_names(
    registry: &ProtoDecoderRegistry,
) -> impl Iterator<Item = &str> {
    registry.names::<AggregateUDF>()
}

/// The constructor that rebuilds a stateful window UDF from the
/// [`UDFState`](datafusion_expr::UDFState) its
/// [`try_encode_state`](datafusion_expr::WindowUDFImpl::try_encode_state)
/// wrote.
pub trait WindowUdfFromProto: 'static {
    /// The registry key. It must equal the `type_name` that
    /// `try_encode_state` writes. Namespace it with the owning crate.
    const NAME: &'static str;

    /// Rebuild the function from `payload`. `name` is the SQL name the
    /// instance was written under, and the returned function must report it
    /// from [`WindowUDF::name`].
    fn try_from_proto(
        payload: &[u8],
        name: &str,
        ctx: &TaskContext,
    ) -> Result<Arc<WindowUDF>>;

    /// Register this decoder in `registry`, under [`Self::NAME`].
    fn register_proto(registry: &mut ProtoDecoderRegistry) -> Result<()> {
        registry.register_decoder::<WindowUDF, Self, WindowUdfDecoder>(
            Self::NAME,
            Self::try_from_proto,
        )
    }
}

type WindowUdfDecoder = fn(&[u8], &str, &TaskContext) -> Result<Arc<WindowUDF>>;

/// Decode `payload` with the window UDF decoder registered under
/// `type_name`. `None` means no decoder is registered under `type_name`.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
pub fn decode_window_udf(
    registry: &ProtoDecoderRegistry,
    type_name: &str,
    payload: &[u8],
    name: &str,
    ctx: &TaskContext,
) -> Option<Result<Arc<WindowUDF>>> {
    let decoder = registry.decoder::<WindowUDF, WindowUdfDecoder>(type_name)?;
    Some(decoder(payload, name, ctx))
}

/// Every window UDF type name registered in `registry`, in arbitrary order.
pub fn window_udf_names(registry: &ProtoDecoderRegistry) -> impl Iterator<Item = &str> {
    registry.names::<WindowUDF>()
}

/// The constructor that rebuilds a stateful higher-order function from the
/// [`UDFState`](datafusion_expr::UDFState) its
/// [`try_encode_state`](datafusion_expr::HigherOrderUDFImpl::try_encode_state)
/// wrote.
pub trait HigherOrderUdfFromProto: 'static {
    /// The registry key. It must equal the `type_name` that
    /// `try_encode_state` writes. Namespace it with the owning crate.
    const NAME: &'static str;

    /// Rebuild the function from `payload`. `name` is the SQL name the
    /// instance was written under, and the returned function must report it
    /// from [`HigherOrderUDF::name`].
    fn try_from_proto(
        payload: &[u8],
        name: &str,
        ctx: &TaskContext,
    ) -> Result<Arc<HigherOrderUDF>>;

    /// Register this decoder in `registry`, under [`Self::NAME`].
    fn register_proto(registry: &mut ProtoDecoderRegistry) -> Result<()> {
        registry.register_decoder::<HigherOrderUDF, Self, HigherOrderUdfDecoder>(
            Self::NAME,
            Self::try_from_proto,
        )
    }
}

type HigherOrderUdfDecoder = fn(&[u8], &str, &TaskContext) -> Result<Arc<HigherOrderUDF>>;

/// Decode `payload` with the higher-order function decoder registered under
/// `type_name`. `None` means no decoder is registered under `type_name`.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
pub fn decode_higher_order_udf(
    registry: &ProtoDecoderRegistry,
    type_name: &str,
    payload: &[u8],
    name: &str,
    ctx: &TaskContext,
) -> Option<Result<Arc<HigherOrderUDF>>> {
    let decoder = registry.decoder::<HigherOrderUDF, HigherOrderUdfDecoder>(type_name)?;
    Some(decoder(payload, name, ctx))
}

/// Every higher-order function type name registered in `registry`, in
/// arbitrary order.
pub fn higher_order_udf_names(
    registry: &ProtoDecoderRegistry,
) -> impl Iterator<Item = &str> {
    registry.names::<HigherOrderUDF>()
}
