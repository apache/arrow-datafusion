// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Tests for various DataSources
//!
//! Note tests for the Parquet format are in `parquet_integration` binary

#[cfg(feature = "compression")]
mod compression;
// Include tests in csv module
mod csv;
mod object_store_access;
mod object_version_pinning;
