// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Pin every read of one object to its planning-time etag or version

use crate::ObjectVersionType;
use async_trait::async_trait;
use datafusion_common::{Result, exec_err};
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    Result as StoreResult,
};
use std::fmt::{self, Display};
use std::sync::Arc;

/// Decorates a store so every `get_opts` carries the etag or version of one object.
///
/// `get_range` / `get_ranges` / `head` are deliberately not overridden: their
/// default implementations route through [`ObjectStore::get_opts`], so they are
/// pinned too and range coalescing is preserved.
#[derive(Debug)]
struct PinnedObjectStore {
    inner: Arc<dyn ObjectStore>,
    if_match: Option<String>,
    version: Option<String>,
}

impl PinnedObjectStore {
    fn try_new(
        inner: Arc<dyn ObjectStore>,
        meta: &ObjectMeta,
        version_type: ObjectVersionType,
    ) -> Result<Self> {
        let (if_match, version) = match version_type {
            ObjectVersionType::ETag => (meta.e_tag.clone(), None),
            ObjectVersionType::Version => (None, meta.version.clone()),
        };
        if if_match.is_none() && version.is_none() {
            return exec_err!(
                "Cannot pin {} to its {version_type:?}: object metadata has none",
                meta.location
            );
        }
        Ok(Self {
            inner,
            if_match,
            version,
        })
    }
}

/// Returns `store` pinned to `meta`, or `store` itself when versioning is off.
pub fn pin_store(
    store: &Arc<dyn ObjectStore>,
    version_type: Option<ObjectVersionType>,
    meta: &ObjectMeta,
) -> Result<Arc<dyn ObjectStore>> {
    let Some(version_type) = version_type else {
        return Ok(Arc::clone(store));
    };
    Ok(Arc::new(PinnedObjectStore::try_new(
        Arc::clone(store),
        meta,
        version_type,
    )?))
}

impl Display for PinnedObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PinnedObjectStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for PinnedObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> StoreResult<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        mut options: GetOptions,
    ) -> StoreResult<GetResult> {
        if options.if_match.is_none() {
            options.if_match = self.if_match.clone();
        }
        if options.version.is_none() {
            options.version = self.version.clone();
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, StoreResult<Path>>,
    ) -> BoxStream<'static, StoreResult<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> StoreResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> StoreResult<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    fn meta(e_tag: Option<&str>, version: Option<&str>) -> ObjectMeta {
        ObjectMeta {
            location: Path::from("f"),
            last_modified: chrono::DateTime::UNIX_EPOCH,
            size: 1000,
            e_tag: e_tag.map(str::to_string),
            version: version.map(str::to_string),
        }
    }

    #[test]
    fn missing_pin_data_is_an_error() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let err = pin_store(
            &store,
            Some(ObjectVersionType::ETag),
            &meta(None, Some("v")),
        )
        .unwrap_err();
        assert!(err.to_string().contains("ETag"), "{err}");
        let err = pin_store(
            &store,
            Some(ObjectVersionType::Version),
            &meta(Some("e"), None),
        )
        .unwrap_err();
        assert!(err.to_string().contains("Version"), "{err}");
    }

    #[test]
    fn pin_store_is_noop_when_off() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let out = pin_store(&store, None, &meta(None, None)).unwrap();
        assert!(Arc::ptr_eq(&store, &out));
    }
}
