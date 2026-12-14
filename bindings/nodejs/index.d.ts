/*
 * Copyright 2021 Datafuse Labs
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import type { Readable } from "node:stream";

// native.d.ts is generated, but this public list is maintained by hand.
// When a new #[napi] type is part of the public API, re-export it here.
// Use `export type` unless index.js also exports the value at runtime.
// index.js exports Client at runtime; the other names are available only as types.
export { Client } from "./native";
export type {
  Connection,
  ConnectionInfo,
  Field,
  Row,
  RowIterator,
  RowIteratorExt,
  RowOrStats,
  Schema,
  ServerStats,
  ValueOptions,
} from "./native";

/**
 * Properties of the `Error` that a driver call rejects with, or that
 * `RowIterator.next()` resolves to.
 */
export interface DatabendError extends Error {
  /** The SQLSTATE, same as `sqlState` (as in node-postgres). */
  code: string;
  /** Databend error code, for errors the server reported. */
  errorCode?: number;
  /** SQLSTATE: sent by the server, or mapped from `errorCode` for older servers. */
  sqlState: string;
  /** ID of the query the error belongs to, if known. */
  queryId?: string;
  /**
   * How many times the driver sent the failed request, including the first:
   * above 1 if it retried; 0 if no request was sent.
   */
  attempts: number;
}

// Augment the native type so queryIter() sees the methods installed by index.js.
declare module "./native" {
  interface RowIterator {
    [Symbol.asyncIterator](): AsyncGenerator<Exclude<Awaited<ReturnType<RowIterator["next"]>>, null>, void, unknown>;
    /** Return an object-mode readable stream for the query result. */
    stream(): Readable;
  }
}
