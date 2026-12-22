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
use tokio_stream::{Stream, StreamExt};

use crate::{Error, FromRow, Result, Row, RowWithStats, SchemaRef};

/// A result stream that decodes one row at a time into `T` (by default, [`Row`]).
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

    pub fn close(&mut self) {
        self.it = None;
    }
}

impl<T: FromRow> Stream for RowIterator<T> {
    type Item = Result<T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let Some(it) = self.it.as_mut() else {
            return Poll::Ready(Some(Err(Error::bad_argument("RowIterator already closed"))));
        };
        it.as_mut().poll_next(cx).map(|item| {
            item.map(|row| T::from_row(row?).map_err(|e| e.with_query_id(self.query_id())))
        })
    }
}

/// A stream of untyped rows interleaved with progress updates.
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

    pub async fn filter_rows(self) -> Result<RowIterator> {
        if let Some(it) = self.it {
            let it = it.filter_map(|r| match r {
                Ok(RowWithStats::Row(r)) => Some(Ok(r)),
                Ok(_) => None,
                Err(err) => Some(Err(err)),
            });
            Ok(RowIterator::new(self.schema, Box::pin(it)).with_query_id(self.query_id))
        } else {
            Err(Error::bad_argument("RowIterator already closed"))
        }
    }

    pub fn close(&mut self) {
        self.it = None;
    }
}

impl Stream for RowStatsIterator {
    type Item = Result<RowWithStats>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(it) = self.it.as_mut() {
            Pin::new(it).poll_next(cx)
        } else {
            Poll::Ready(Some(Err(Error::bad_argument(
                "RowStatsIterator already closed",
            ))))
        }
    }
}
