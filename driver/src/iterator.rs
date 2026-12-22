// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::marker::PhantomData;
use std::pin::Pin;
use std::task::{Context, Poll};

use databend_driver_core::error::from_row_error;
use futures_core::stream::FusedStream;
use tokio_stream::{Stream, StreamExt};

use crate::{FromRow, Result, Row, RowWithStats, SchemaRef};

// Both stream types release their source on EOF and never poll it again.
fn poll_source<S: Stream + Unpin>(
    source: &mut Option<S>,
    cx: &mut Context<'_>,
) -> Poll<Option<S::Item>> {
    let Some(stream) = source else {
        return Poll::Ready(None);
    };
    let next = Pin::new(stream).poll_next(cx);
    if matches!(next, Poll::Ready(None)) {
        *source = None;
    }
    next
}

/// A result stream that decodes one row at a time into `T` (by default, [`Row`]).
/// After EOF or [`Self::close`], subsequent polls always return `None`.
pub struct RowIterator<T = Row> {
    schema: SchemaRef,
    it: Option<Pin<Box<dyn Stream<Item = Result<Row>> + Send>>>,
    query_id: Option<String>,
    marker: PhantomData<fn() -> T>,
}

impl RowIterator {
    pub fn new(schema: SchemaRef, it: Pin<Box<dyn Stream<Item = Result<Row>> + Send>>) -> Self {
        Self {
            schema,
            it: Some(it),
            query_id: None,
            marker: PhantomData,
        }
    }

    pub(crate) fn into_typed<T: FromRow>(self) -> RowIterator<T> {
        RowIterator {
            schema: self.schema,
            it: self.it,
            query_id: self.query_id,
            marker: PhantomData,
        }
    }

    pub async fn try_collect<T>(mut self) -> Result<Vec<T>>
    where
        T: TryFrom<Row>,
        T::Error: std::fmt::Display + 'static,
    {
        let mut rows = Vec::new();
        while let Some(row) = self.next().await {
            rows.push(
                T::try_from(row?)
                    .map_err(|e| from_row_error::<T, _>(e).with_query_id(self.query_id()))?,
            );
        }
        Ok(rows)
    }
}

impl<T> RowIterator<T> {
    pub(crate) fn with_query_id(mut self, query_id: Option<String>) -> Self {
        self.query_id = query_id;
        self
    }

    /// The ID of the query the rows belong to, if known.
    pub fn query_id(&self) -> Option<&str> {
        self.query_id.as_deref()
    }

    /// The server result schema, before decoding rows into `T`.
    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    /// End the stream and release its source. Calling this again has no effect.
    pub fn close(&mut self) {
        self.it = None;
    }
}

impl<T: FromRow> FusedStream for RowIterator<T> {
    fn is_terminated(&self) -> bool {
        self.it.is_none()
    }
}

impl<T: FromRow> Stream for RowIterator<T> {
    type Item = Result<T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        poll_source(&mut self.it, cx).map(|item| {
            item.map(|row| T::from_row(row?).map_err(|e| e.with_query_id(self.query_id())))
        })
    }
}

/// A stream of untyped rows interleaved with progress updates.
/// After EOF or [`Self::close`], subsequent polls always return `None`.
pub struct RowStatsIterator {
    schema: SchemaRef,
    it: Option<Pin<Box<dyn Stream<Item = Result<RowWithStats>> + Send>>>,
    query_id: Option<String>,
}

impl RowStatsIterator {
    pub fn new(
        schema: SchemaRef,
        it: Pin<Box<dyn Stream<Item = Result<RowWithStats>> + Send>>,
    ) -> Self {
        Self {
            schema,
            it: Some(it),
            query_id: None,
        }
    }

    pub(crate) fn with_query_id(mut self, query_id: Option<String>) -> Self {
        self.query_id = query_id;
        self
    }

    /// The ID of the query the rows belong to, if known.
    pub fn query_id(&self) -> Option<&str> {
        self.query_id.as_deref()
    }

    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    /// Skip progress updates, preserving rows, errors and termination state.
    pub fn filter_rows(self) -> RowIterator {
        if let Some(it) = self.it {
            let it = it.filter_map(|r| match r {
                Ok(RowWithStats::Row(r)) => Some(Ok(r)),
                Ok(_) => None,
                Err(err) => Some(Err(err)),
            });
            RowIterator::new(self.schema, Box::pin(it)).with_query_id(self.query_id)
        } else {
            RowIterator {
                schema: self.schema,
                it: None,
                query_id: self.query_id,
                marker: PhantomData,
            }
        }
    }

    /// End the stream and release its source. Calling this again has no effect.
    pub fn close(&mut self) {
        self.it = None;
    }
}

impl FusedStream for RowStatsIterator {
    fn is_terminated(&self) -> bool {
        self.it.is_none()
    }
}

impl Stream for RowStatsIterator {
    type Item = Result<RowWithStats>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        poll_source(&mut self.it, cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Error;
    use std::sync::Arc;

    async fn assert_terminated<S: FusedStream + Unpin>(stream: &mut S) {
        assert!(stream.is_terminated());
        assert!(stream.next().await.is_none());
        assert!(stream.next().await.is_none());
        assert!(stream.is_terminated());
    }

    #[tokio::test]
    async fn eof_releases_source_and_preserves_metadata() {
        let guard = Arc::new(());
        let source = guard.clone();
        let mut polled = false;
        let source = std::iter::from_fn(move || {
            assert_eq!(Arc::strong_count(&source), 2);
            assert!(!polled, "polled after EOF");
            polled = true;
            None
        });
        let mut rows = RowIterator::new(Default::default(), Box::pin(tokio_stream::iter(source)))
            .with_query_id(Some("q".into()));
        let schema = rows.schema();
        assert!(!rows.is_terminated());
        assert!(rows.next().await.is_none());
        assert_eq!(Arc::strong_count(&guard), 1);
        assert_terminated(&mut rows).await;
        rows.close();
        assert_eq!(rows.query_id(), Some("q"));
        assert!(Arc::ptr_eq(&schema, &rows.schema()));
    }

    #[tokio::test]
    async fn filtering_skips_stats_but_preserves_errors_and_rows() {
        let schema = SchemaRef::default();
        let items = [
            Ok(RowWithStats::Stats(Default::default())),
            Err(Error::bad_argument("bad row")),
            Ok(RowWithStats::Row(Row::new(schema.clone(), vec![]))),
        ];
        let mut rows = RowStatsIterator::new(schema.clone(), Box::pin(tokio_stream::iter(items)))
            .with_query_id(Some("q".into()))
            .filter_rows();
        assert_eq!(rows.next().await.unwrap().unwrap_err().sql_state(), "22023");
        assert!(!rows.is_terminated());
        assert!(rows.next().await.unwrap().is_ok());
        assert!(rows.next().await.is_none());
        assert_terminated(&mut rows).await;
        assert_eq!(rows.query_id(), Some("q"));
        assert!(Arc::ptr_eq(&schema, &rows.schema()));
    }

    #[tokio::test]
    async fn stats_error_is_not_eof_and_close_is_idempotent() {
        for close in [true, false] {
            let items = [
                Err(Error::bad_argument("bad row")),
                Ok(RowWithStats::Stats(Default::default())),
            ];
            let mut rows =
                RowStatsIterator::new(Default::default(), Box::pin(tokio_stream::iter(items)))
                    .with_query_id(Some("stats".into()));
            let schema = rows.schema();
            assert!(rows.next().await.unwrap().is_err());
            assert!(!rows.is_terminated());
            if close {
                rows.close();
                rows.close();
            } else {
                assert!(rows.next().await.unwrap().is_ok());
                assert!(rows.next().await.is_none());
            }
            assert_terminated(&mut rows).await;
            assert_eq!(rows.query_id(), Some("stats"));
            assert!(Arc::ptr_eq(&schema, &rows.schema()));
            let mut filtered = rows.filter_rows();
            assert_terminated(&mut filtered).await;
            assert_eq!(filtered.query_id(), Some("stats"));
        }
    }
}
