// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::Result;
use crate::types::extension::DFExtensionType;
use arrow::datatypes::DataType;
use arrow_schema::extension::{ExtensionType, VariantType};
use std::borrow::Cow;

/// Defines the extension type logic for the canonical `arrow.parquet.variant` extension type.
///
/// See [`DFExtensionType`] for information on DataFusion's extension type mechanism. See also
/// [`VariantType`] for the implementation of arrow-rs, which this type uses internally.
///
/// <https://arrow.apache.org/docs/format/CanonicalExtensions.html#parquet-variant>
#[derive(Debug, Clone)]
pub struct DFVariant {
    storage_type: DataType,
}

impl DFVariant {
    /// Creates a new [`DFVariant`], validating that the storage type is compatible with the
    /// extension type.
    pub fn try_new(
        data_type: &DataType,
        metadata: <VariantType as ExtensionType>::Metadata,
    ) -> Result<Self> {
        VariantType::try_new(data_type, metadata)?;
        Ok(Self {
            storage_type: data_type.clone(),
        })
    }
}

impl DFExtensionType for DFVariant {
    fn storage_type(&self) -> DataType {
        self.storage_type.clone()
    }

    fn serialize_metadata(&self) -> Option<String> {
        VariantType.serialize_metadata()
    }

    fn display_name(&self) -> Option<Cow<'_, str>> {
        Some(Cow::Borrowed("VARIANT"))
    }
}
