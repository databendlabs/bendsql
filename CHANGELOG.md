# Changelog

## Unreleased

- Client-side parameter binding now handles `TIMESTAMP_NTZ` casts. ORM inserts
  also accept table names containing escaped backticks.

- `Row::from_vec(schema, values)` has been removed. Use `Row::new(schema, values)`
  with the same arguments; construction behavior is unchanged.

### Rust connection and query API

- `conn::IConnection`, `Connection::inner()` and `rest_api::RestAPIConnection`
  are no longer public. Use `Client::get_conn()` and call methods on the returned
  `Connection` directly.
- The `conn` and `rest_api` modules are private. Import `Reader` and
  `ConnectionInfo` from `databend_driver`. The crate root also exports
  `QueryBuilder` and `ExecBuilder`.
- **Breaking (Rust):** import `RowIterator` and `RowStatsIterator` from
  `databend_driver` instead of `databend_driver_core::rows`.
- Replace `conn.query_row(sql)`, `conn.query_all(sql)`, `conn.query_iter(sql)` and
  `conn.query_iter_ext(sql)` with `conn.query(sql).first()`, `.all()`, `.iter()` and
  `.iter_with_stats()`, respectively. Rename Rust `.iter_ext()` to
  `.iter_with_stats()`; Node.js `queryIterExt()` is unchanged.
- **Breaking (Rust):** `RowStatsIterator::filter_rows()` now returns `RowIterator`
  directly. Remove `.await?` from this call.
- `RowIterator<T>` and `RowStatsIterator` implement `FusedStream`. After `close()`
  or EOF, `next()` always yields `None` rather than a repeated closed-stream
  error. Python and Node.js row iterators also report normal end of iteration
  after `close()`.
- **Breaking (Rust):** replace `Params::QuestionParams` and `Params::NamedParams`
  with `Params::positional` and `Params::named`. Use accessors instead of matching
  variants. Remove `Param::as_sql_string` overrides; implement `as_json_value`.
  `Params::replace` and `Connection::format_sql` now return `Result<String>`.
- Binding rejects missing, unused or mixed parameters for locally parsed SQL
  (`22023`), including through Python and Node.js. Client-side binding rejects
  SQL it cannot parse instead of silently dropping parameters. Native binding can
  still pass newer SQL syntax to the server. `$n` stage columns are preserved
  with named or empty bindings. Python and Node.js treat empty top-level
  parameter containers as omitted; explicit Rust `.bind()` still validates
  empty sets against `?` and `:name`.
- `Connection::insert` now validates locally and returns `Result` directly.
  Remove `.await` from `insert::<T>(table).await?`, but keep it on `write()` and `end()`.
- `Client::new` and `with_name` accept `impl Into<String>`. Remove explicit
  `.into()` calls if type inference becomes ambiguous. `ConnectionInfo` now
  implements `Debug` and `Clone`, and `LoadMethod` implements `Eq`.
- Replace Rust `.one()` with `.first()`. Python `query_row()` and Node.js
  `queryRow()` keep their names. All three now stop after the first row
  regardless of parameter binding. Later errors may not be observed; consume
  the full result when successful completion matters.

### Date and timestamp parameters

- Rust binds and typed inserts now accept chrono dates and datetimes. Converting
  a `NaiveDateTime` to `Value` now produces `TimestampNtz` instead of assuming UTC.
  Aware timestamp parameters include the numeric offset.
- **Breaking (Rust):** reading `TIMESTAMP` as `NaiveDateTime` now returns the
  session's wall-clock time instead of UTC. For the old behavior, read
  `DateTime<Utc>` and call `.naive_utc()`. Both `TIMESTAMP` and `TIMESTAMP_TZ`
  now support `DateTime<Utc>`. `TIMESTAMP_NTZ` remains timezone-independent.
- Python accepts `date` and `datetime` parameters; Node.js accepts `Date` as a UTC
  instant. Existing string parameters are unchanged.

### Rust typed rows

- Replace `#[derive(TryFromRow)]` with `#[derive(FromRow)]`. `TryFrom<Row>` and
  `RowIterator::try_collect` still work. Unlike the old derive, `FromRow`
  ignores trailing columns; use `SELECT ?fields` or list the columns in field
  declaration order. Result aliases do not affect decoding.
- Replace `#[derive(serde_bend)]` and `RowORM` with `FromRow` for reads and
  `ToRow` for inserts. Derive both when needed; `Clone` is no longer required.
  Change `#[serde_bend(rename = "...")]` to `#[row(rename = "...")]`,
  `skip_deserializing` to `skip_read`, and `skip_serializing` to `skip_write`.
  A skipped read field uses `Default` without consuming a column. Nullable
  writes now accept `Option` for strings, booleans, numbers, dates and timestamps.
- **Breaking (Rust):** replace `conn.query(sql).cursor_as::<T>()` with
  `conn.query_as::<T>(sql)`. Both typed and untyped `QueryBuilder` now require
  `.first()`, `.all()` or `.iter()` before awaiting. `RowIterator<T>` replaces
  `QueryCursor<T>`; import `tokio_stream::StreamExt` and use `rows.next().await`
  for `Option<Result<T>>`. The default row type is `Row`.
- Replace `RowORM::field_names()` with
  `FromRow::query_field_names()` or `ToRow::insert_field_names()`, as appropriate.
  Typed queries now follow the connection's `server_side_params` setting.

### Non-finite float parameters

**Breaking (Rust, Python):** NaN and infinities no longer bind as SQL `NULL`.
If you use NaN for missing data, pass `None` explicitly (`None::<f64>` in Rust).
Floating-point columns now store the special values, string columns store text,
and integer or decimal columns may reject the cast.

Rust, Python and Node.js bind these values as `NaN`, `inf` and `-inf` strings.
Node.js previously rejected them. In nested Rust and Node.js values, JSON fields
retain these strings. Prefer server-side binding for `ARRAY(DOUBLE)`; client-side
binding may fail to infer a common type for mixed arrays such as `[0.5, NaN]`.

### Exact 64-bit integers in Node.js

- **Breaking (Node.js):** `BIGINT` results, including values nested in arrays,
  maps and tuples, are `BigInt` rather than `Number`, matching `BIGINT UNSIGNED`
  and the documented type mapping. Values beyond 2^53 were previously rounded.
- Node.js `BigInt` parameters bind exactly instead of aborting the process.
  Values beyond 64 bits and up to 128 bits bind as decimal text.

### Numeric result conversions

- **Breaking (Rust):** reading a result value as a Rust integer, float or
  `bool` now fails if the type cannot hold the value, instead of returning a
  different value. This affects `FromRow` fields, tuple rows,
  `RowIterator::try_collect` and values inside `Vec`, `Option` and `HashMap`.
  Integers must fit the target type: an `Int64` of 3000000000 read as `i32`
  used to return -1294967296. A float or decimal read as an integer must have no
  fractional part: `-1.9` read as `u8` used to return 0. An `f64` or decimal
  read as `f32` must not exceed the `f32` range; within it, the value rounds to
  the nearest `f32`, and a value too small for `f32` rounds to zero. Read wider
  columns into a wider type, such as `i64` or `f64`.
- **Breaking (Rust):** `bool` now accepts only booleans and integers 0 and 1.
  An integer 0 of any width other than `Int8`, such as a `UInt8` flag column,
  used to read as `true`. Floats and decimals are rejected.
- Decimals can now be read as integers, when integral, and as floats. Integers
  above 2^53 read as `f64` still round. Dates still read as their day count
  since 1970-01-01. A decimal whose scale exceeds its type's maximum, such as
  an Arrow decimal with a negative scale, cannot be converted.
- Conversion errors name the target type, such as `i64`, instead of `number`.

### Exact Python numeric parameters

- Integers beyond the `Int64` range with up to 76 digits, and finite
  `decimal.Decimal` parameters that fit `DECIMAL(76, s)`, bind as exact JSON
  numbers instead of being rounded through `float`. Client-side binding renders
  them as numeric literals. Server-side binding on current servers still
  converts fractional and out-of-range numbers to `DOUBLE`; use
  `server_side_params=disable` for exact values there. Other values, which
  cannot be exact in Databend, convert through `float` as before.
- Cursor `executemany()` writes the same values as exact CSV text.
- Integer and `Decimal` subclasses, such as `int`-valued `Enum` members, bind
  their numeric value rather than their `str()` text.

### Flight SQL removed

- BendSQL, the Rust driver and the Python and Node.js bindings now connect only
  over the REST API. Arrow results remain available over REST with
  `query_result_format=arrow`.
- `databend+flight://` and `databend+grpc://` DSNs fail with
  `Unsupported scheme: ...`. Switch them to `databend://` (or
  `databend+http[s]://`) and the HTTP handler port, 8000 by default instead of
  8900. The CLI rejects them too instead of rewriting them as REST DSNs.
- The CLI `--flight` flag has been removed.
- The `flight-sql` Cargo feature of `databend-driver` and `databend-driver-core`
  has been removed, with the `arrow-flight` and `tonic` dependencies and the
  `From<tonic::Status>` / `From<tonic::transport::Error>` conversions for
  `databend_driver_core::Error`. Remove `features = ["flight-sql"]` from
  `Cargo.toml`.
- The `Transport` variant of `databend_driver_core::Error` has been removed;
  only Flight SQL produced it. Delete match arms that name it. `Protocol` is
  kept with a new meaning; see "Errors" below.

### Raw row APIs and TTC removed

- `Connection::query_raw_iter` and `Connection::query_raw_all` have been
  removed, together with the `databend_driver_core::raw_rows` module
  (`RawRow`, `RawRows`, `RawRowIterator`, `RawRowWithStats`). They existed
  only for the TTC test container. Use `query_iter` / `query_all`.
- `Value::to_string_with_options` and `databend_driver_core::value::FormatOptions`
  have been removed; only the raw row path used them. Use `Value`'s
  `Display` / `to_string()` instead.
- The TTC test container (`databend-ttc` crate and the
  `ghcr.io/databendlabs/ttc-rust` image) is no longer built or published.
  Existing releases stay available.

### Errors

Errors are now classified by where the problem is, so a mistyped DSN no longer
looks like a broken server response.

- New `Protocol` variant (driver) and `databend_client::Error::Protocol`
  (renamed from `Decode`): the server sent data the client cannot understand,
  such as invalid JSON or Arrow, a malformed type, a result value that does
  not match its type, an invalid protocol header, a query id, node id or
  warehouse in a query response that cannot be sent back as a header, a
  `next_uri` or presigned URL that is not HTTP(S), a presigned header that is
  not valid HTTP, or an undecodable streaming load response. This points to
  a bug or a client/server version mismatch. Messages start with
  `ProtocolError:` instead of `DecodeError:` or `ParseError:`.
- The driver's `Parsing` and `InvalidResponse` variants have been removed.
  Their errors are now `Protocol` (malformed server data), `BadArgument` or
  `Convert`; match on those instead.
- An invalid DSN, DSN option value (for example `wait_time_secs=abc`),
  unsupported scheme, local file URL or file pattern is now `BadArgument`
  instead of `Decode` or `Parsing`.
- `databend_client::Error::Request(String)` is replaced by
  `ErrorKind::Request(RequestError)`, which keeps the `reqwest` error; both
  `databend_client::Error` and `databend_driver::Error` return it from
  `std::error::Error::source()`. Whether the request may have reached the
  server decides the rest:
  - `is_connect_failed()`, SQLSTATE `08001`: the connection could not be
    established (DNS, TCP, TLS handshake or connect timeout), and no earlier
    attempt of the same request was sent. Safe to retry.
  - `is_outcome_unknown()`, SQLSTATE `08007`: a timeout, dropped connection or
    failed body read after the request may have been sent. Whether a retry is
    safe depends on the request kind; a lost password change is reported
    this way too.

  Messages start with `ConnectFailed:` or `OutcomeUnknown:`.
- An invalid header value or an unreadable or invalid `tls_ca_file` is now
  `BadArgument` instead of `Request` or `IO`. A `reqwest::Error` raised while
  building a request or the HTTP client is a `Request` error with SQLSTATE
  `22023`.
- A non-200 response from the object store during a presigned upload or
  download is now `HttpStatus { status, .. }` instead of `IO`.
- The native HTTP client no longer follows redirects, matching Cloud WebAPI.
  A followed redirect could hide that the first hop already received the
  request, so a later connect failure was not safe to retry. A redirect from
  `http` to `https` on the same host is reported as `BadArgument` with a hint
  to connect with TLS; other redirects are `HttpStatus` errors that name the
  target origin.
- Presigned uploads and downloads still follow object store redirects; a
  connect failure or an unsupported redirect target after a followed redirect
  has an unknown outcome (`08007`), not a connect failure or `BadArgument`. Downloads keep a
  presigned `Content-Length` header; uploads still replace it with the actual
  size.
- Query response fields that are sent back on later requests (`id`,
  `node_id`, session `warehouse`, `next_uri`) are checked when the response
  arrives. An invalid field is a `Protocol` error that names the field but not
  its value. It is raised only after the rest of the response is applied: a
  SQL error is still `QueryFailed`, a confirmed password change still updates
  the credentials, and valid ids, node ids and session state are still
  recorded. An invalid warehouse is dropped from the session as well. If a
  later page is rejected this way, the server result is still released with
  `/final`. After the server sends an invalid node id, sticky requests fail
  locally with a `Protocol` error asking to reconnect, instead of being routed
  to the previous node. A later node id, such as a late response to an earlier
  query, does not lift this. Logout is still sent, without the sticky node. Invalid values passed directly to `query_page`,
  `presign_upload_to_stage` or `presign_download_from_stage` are
  `BadArgument`.
- A decoded `Value` is always valid: the result decoders (JSON and Arrow)
  report every malformed server value as a protocol error (`08P01`),
  including nested numbers, decimals, bitmaps, Arrow arrays of the wrong
  physical type, and Arrow dates outside the range `chrono` can represent.
  Converting a `Value` or a row into a caller-provided type (`TryFrom<Value>`,
  `TryFrom<Row>`, `try_collect`, typed queries) fails with a
  `FromValueError` (`22000`): the value is fine, the requested type does not
  match. `databend_driver_core::error::ConvertError` is renamed
  `FromValueError`.
- Tuple conversions with `TryFrom<Row>` or `TryFrom<Value>`, and row conversions
  with `#[derive(FromRow)]`, now fail with `databend_driver::Error`
  (`FromValueError`, `22000`) instead of `String`, so `row.try_into()?` works in
  functions returning the driver's `Result`. The message names the column and
  keeps the cause, for example `cannot convert column 1 (String) to i64:
  cannot convert String("x") to number`, instead of dropping it. Field types
  need a `TryFrom<Value>` error that implements `Display`; `try_collect` and
  `query_as` require it to be `'static` too.
- Arrow errors are protocol errors that keep the `ArrowError` as their
  `source()`; messages start with `ProtocolError: cannot decode Arrow data`
  instead of `ArrowError:`.
- Python: protocol and Arrow decoding errors raise `InterfaceError` instead of
  `DataError`, and a malformed result value raises `InterfaceError` instead
  of `ProgrammingError`. An invalid DSN raises `ProgrammingError` instead of
  `DataError`.

### Error code, SQLSTATE and query ID

Every error now reports its Databend error code, SQLSTATE and query ID, in
Rust, Python and Node.js.

- `databend_driver::Error` is now an opaque struct over
  `databend_client::Error`, with no accessor for the client error or its
  kind. Classify errors by `sql_state()` instead of matching variants, and
  build them with `Error::bad_argument`, `Error::protocol` or `Error::io`.
  `code()` and `query_id()` return the other details. Messages no longer
  start with `APIError:`; they read `[<SQLSTATE> query_id=… attempts=…]:
  <label>: <text>`, for example `[42P01 query_id=…]: QueryFailed: [1025]…`.
  The label says which layer failed. A failed request, or a response that
  cannot be read, names its stage: `ConnectFailed(submit)`,
  `HttpError(fetch)`, `ProtocolError(fetch)`; the stages are `submit`,
  `fetch`, `kill`, `close`, `upload`, `download`, `load`, `login` and
  `heartbeat`. A query's own error (`QueryFailed`) has none: it arrives with
  the submission or a later page depending only on timing. Under
  `OutcomeUnknown:` the label of the underlying error is kept. `query_id()` names the query an operation was
  about, to look it up on the server: the submitted one or the server's
  replacement, a kill's target, or a streaming load. Errors decoding or
  converting a query's results carry it too. An error raised before the
  request was sent can carry the ID it would have sent.
  Whether it is set does not say whether the request reached the server:
  decide on retries by `sql_state()`. `attempts()` (Python `attempts`, Node
  `attempts`) is how many times the driver sent the failed request,
  including the first: it reaches the DSN's `max_attempts` once the driver
  gave up retrying.
- The DSN option `max_attempts` (default 3) limits how many times a request
  is sent, including the first. `retry_count` is a deprecated alias with
  the same meaning, which it always had despite its name; setting both is
  an error. `RowIterator::query_id()` and
  `RowStatsIterator::query_id()` return the ID of the query the rows belong
  to.
- SQLSTATE comes from the server (`sql_state` in the error, sent since
  databendlabs/databend#21349). For older servers it is mapped from the error
  code with the server's table; unknown codes map to `XX000`, except
  login failures, which map to `28000`, and a 404 for a query that no longer
  exists, which maps to `55000`. Databend reports HTTP errors outside a query
  with the HTTP status in `code`; `code()` returns `None` for those. Errors
  of the Databend Cloud gateway map by their `kind` (for example
  `NoAvailableInstance` is `08001`, `RequestInterrupted` `08007` and
  `WarehouseNotFound` `42704`), and the codes of its management SQL, which
  are not Databend codes, are not mapped. A malformed `sql_state` from the
  server (not five uppercase letters or digits) is ignored. A server or
  gateway `08001` is trusted as sent, so it must be sent only for a request
  that did not run; neither sends one today. Automatic resubmission is
  stricter and requires a not-forwarded gateway `kind`.
  A connection failure on a later page of an accepted statement also
  reports `08007`: the statement may still run.
  `is_connect_failed()` and `is_outcome_unknown()` follow the SQLSTATE
  (`08001`, `08007`), so they also cover the gateway's `NoAvailableInstance`
  and `RequestInterrupted` and Databend's `QuerySubmissionOutcomeUnknown`.
  A query submission is no longer replayed after a failure that does not
  prove it was not sent, on the native transport too (Cloud already did not):
  a timeout or dropped connection after sending reports `08007` instead of
  running the statement again. It is retried only after a connect failure or
  a 503 that proves it did not run (a gateway with no warehouse to forward
  it to); any other 503, which a proxy may return after the server ran the
  statement, is reported instead. An attempt that proves it did not run, or
  an authentication rejection, no longer makes a later failure look like an
  unknown outcome.
  Errors raised by the client use `22023` (invalid argument), `08001` (connection not
  established), `08007` (outcome unknown), `08P01` (protocol), `58030` (I/O),
  `22000` (conversion), `55000` (query no longer exists), `28000` (HTTP 401
  or 403) and `58000` (other HTTP errors).
- `databend_client::Error` is now a struct. Match on `error.kind()` with
  `databend_client::ErrorKind` instead of matching `Error` variants or peeling
  off context. `ErrorKind` says where the failure happened: `BadArgument` and
  `IO` (local), `Request` (sending or reading), `Protocol` (an
  undecodable response), `HttpStatus { status, error, body }` (a non-2xx
  response, replacing `Logic`, `Response`, `AuthFailure` and `QueryNotFound`)
  and `QueryFailed` (a 2xx response that reports an error).
  `databend_client::ErrorCode` has an optional `code`, the gateway's `kind`,
  and `origin` (`ErrorOrigin::Databend` or `Gateway`). `Protocol` is a struct
  variant with an optional `source`, and `FromValue` is new. `ErrorKind` no
  longer converts into `Error`; build errors with `Error::bad_argument`,
  `protocol`, `protocol_with_source`, `io` or `from_value`. Read request metadata with `request_kind()`, `query_id()` and
  `attempts()`, which replaces `retry_times()`: it counts the first attempt
  too, is `0` when no request was sent, and is set for every failed request,
  including one that ended in an HTTP error after retries. Server errors expose `code()`, `sql_state()` and
  `server_error()`. A SQL error now carries the query ID, so its message
  includes `query_id=...`. `RequestKind` displays as the stage names above
  instead of `query/start`, `query/page` and so on; `From<&str>` accepts
  both, and `DownloadFromStage` is new. `std::io::Error` no longer converts implicitly to
  `databend_client::Error`; use `.map_err(|e| Error::io(e.to_string()))` for
  local I/O failures. Presigned downloads report the failed file operation
  and path and preserve the original error as the source.
- Python: every `databend_driver.Error` has `code`, `sqlstate` and
  `query_id`. The exception class now follows the SQLSTATE class, as in
  psycopg: `22` is `DataError`, `23` `IntegrityError`, `21`, `3D` and `42`
  `ProgrammingError`, `25` and `XX` `InternalError`, `08`, `28`, `40`, `53`,
  `54`, `55`, `57` and `58` `OperationalError`, `0A` `NotSupportedError`, anything else
  `DatabaseError`. Protocol errors (`08P01`) stay `InterfaceError` and invalid
  arguments (`22023`) stay `ProgrammingError`. Some server errors change
  class, for example `Unimplemented` (1002, `42000`) is now
  `ProgrammingError` instead of `NotSupportedError`.
- Node.js: errors have `errorCode`, `sqlState` and `queryId`, typed as
  `DatabendError`. `code` is now the SQLSTATE too, as in node-postgres,
  instead of napi-rs's constant `"GenericFailure"`. This applies to rejected
  calls and to the errors that `RowIterator.next()` resolves to.
- The CLI detects login and connection failures by SQLSTATE class (`28`,
  `08`), including errors with request metadata, and no longer checks
  Flight SQL error messages. A rejected login now exits with an error in
  every mode, including `--query` and `--check`, instead of printing
  `Authenticate failed wrong password user ...` and exiting with status 0.

### Types

- Decode Databend's `TIMESTAMP_NTZ` (a wall-clock timestamp without a
  timezone) as `Value::TimestampNtz(NaiveDateTime)`, from both JSON
  (`Timestamp_Ntz`) and Arrow (the `TimestampNtz` extension) results. The
  session timezone is never applied. Older drivers fail on these columns with
  `Unknown type: Timestamp_Ntz`. Python returns a naive `datetime`; Node.js
  returns a `Date` that holds the wall clock in UTC, so read it with the
  `getUTC*` methods. `NaiveDateTime::try_from(Value)` accepts both
  `Timestamp` and `TimestampNtz`.

### Authentication

- Native REST connections use the configured credentials for every request.
  Session-token authentication and refresh have been removed. Remove
  `session_token` from existing DSNs; it is no longer a client option.
  Version negotiation and keep-alive for stateful sessions are unchanged.
- The Rust client's `RequestKind::SessionRefresh` variant has been removed.

### Query cancellation

- `kill_query` / `killQuery` can kill queries started by other connections or
  processes. IDs not started by this connection run `KILL QUERY '<id>'` in a
  request detached from the connection's transaction and `last_query_id`; the
  server allows users to kill their own queries and `SUPER` to kill any. This
  needs a Databend server newer than v1.2.965; older servers return an error
  before anything is sent.
- Killing this connection's own query now targets the query's node. A kill
  issued before the first response retries while the server has not
  registered the query yet (up to `wait_time_secs` plus 2 seconds) and returns
  the server's actual answer.

## 0.34.3 (2026-11-05)

### Correctness and robustness

- Decoding malformed server data no longer panics: Bitmap deserialization,
  empty or invalid Decimal strings, non-UTF-8 Geometry, Arrow map values with
  fewer than two fields, and `Decimal` / `Vector` type descriptions without
  arguments now return decode errors instead of aborting the process.
- Out-of-range `Date` values no longer panic, nor silently become `1970-01-01`:
  `to_json_value` / `to_sql_string` emit the raw day count for the server to
  reject, and rendering shows `<invalid date: N>`. All `+ DAYS_FROM_CE`
  conversions now use `checked_add`.
- The CLI table renderer no longer underflows the available width on wide result
  sets (>= 27 columns).
- Query submission is no longer replayed after a response-body read failure on
  any transport, so `INSERT/UPDATE/DELETE` cannot be executed twice once the
  server has started responding.
- Retrying after a refreshed session token re-applies the `Authorization`
  header instead of sending an unauthenticated request.

- Interval parsing no longer swallows an unknown date-part specifier, and no
  longer overflows on large numeric or time values; both now report an error.
- Object-typed query parameters are emitted as a valid JSON string literal
  (`'{"a":"b"}'::JSON`) instead of a broken, potentially injectable SQL string.
- The CLI table renderer no longer panics when a wide numeric result set
  truncates its own cells.
- A session-token TTL that would overflow `Instant`, an unparsable
  `DATABEND_DRIVER_HEARTBEAT_INTERVAL_SECONDS`, a non-UTF-8 session header, and a
  failed logout-request build no longer panic; the logout is skipped with a
  warning instead.

### Logging

- SQL text is masked at the library layer (`databend_client::mask_secrets`)
  before being logged, so credentials in `IDENTIFIED BY`, `PASSWORD`,
  `CREDENTIALS`, access keys and tokens stay out of log files for every consumer
  (CLI, Python and Node bindings), not only for the CLI.

### Breaking changes

- `Params::merge` is renamed to `Params::try_merge` and returns `Result<()>`
  instead of panicking when mixing `QuestionParams` with `NamedParams`.
  Migration: `params.merge(other)` -> `params.try_merge(other)?`.
- FlightSQL `kill_query` now returns an error instead of silently reporting
  success, matching the REST behavior. Migration: callers that relied on the
  no-op must stop invoking it on FlightSQL connections.

### Dependencies

- Upgrade Arrow to 60 and tonic to 0.14, which moves zstd to 0.14.3 / zstd-safe
  8.2.0 and clears RUSTSEC-2026-0391, RUSTSEC-2026-0398 and RUSTSEC-2026-0403.
  FlightSQL errors keep their previous `ArrowError` shapes; an invalid IPC schema
  from the server is now an error instead of a panic.

### Multi-line input

- Alt/Option+Enter and Ctrl+J insert a line break in the REPL instead of
  submitting, so smart/agent-mode questions (and SQL) can span lines. Shift+Enter
  does the same once the terminal maps it to `ESC CR`; README lists settings for
  common terminals. Ctrl+J no longer submits the line.

### Streaming AI answers

- On an interactive terminal, OpenAI-compatible, ACP and local Codex answers now
  stream by default. Only the last screenful is shown while generating; the full
  answer is printed when the turn completes, and failed/interrupted turns erase
  partial text.
  Disable with `settings.ai_stream = false` or `!set ai_stream false`.
- Local Codex streams assistant answer text, not commentary, thinking or tool
  output. Completed assistant-message text from a successful turn remains the
  authoritative answer saved in conversation history. Claude Code and Pi continue
  to show a spinner followed by the final answer.
- OpenAI-compatible backends receive `"stream": true` in that case. Gateways that
  ignore it and return JSON keep working; gateways that reject it need `ai_stream = false`.

### evot backend

- New zero-config built-in backend `local-evot` (alias `evot`), discovered after
  Pi. BendSQL starts `evot acp --tools readonly --permission ask --ephemeral` per
  question through its ACP client: evot asks before every tool call and BendSQL
  always refuses, so no tool runs, and evot keeps no session on disk. Answers
  stream live. A tool call evot asked about and BendSQL refused never ran, so the
  model's answer without it is kept; a tool reported as running or completed (or
  any call that skipped the permission request) still discards the turn. Generic
  `type = "acp"` adapters keep the strict rule. `evot --help`
  must advertise `acp`, `--tools`, `--permission`, `--ephemeral` and `--model`;
  older evot releases receive no context.
- Like other built-ins it accepts `command`, `model` (passed as `--model`),
  `env_allowlist` and `allow_external_agent` overrides. `EVOT_LLM_*` variables
  are forwarded so environment-based evot provider settings keep working.
- Built-in overrides now accept the short alias as section name for every
  built-in: `[agent.backends.codex]` is the same as `[agent.backends.local-codex]`
  and applies under both names and to discovery. Configuring one built-in under
  both names is rejected as an invalid AI config.
- ACP answers (evot and `type = "acp"`) stop at the 8 KiB answer limit: BendSQL
  cancels the adapter and keeps the truncated answer instead of waiting for, or
  timing out on, the rest of a long generation. The per-turn ACP transport budget
  rises from 1 MiB / 4096 frames to 16 MiB / 65536 frames for token-sized and
  thought frames, which are parsed and dropped.

### Interactive SQL and AI modes

- SQL remains the default input mode. The default connection/database prompt,
  SQL history file (`~/.bendsql_history`) and `--log-level` behavior are preserved:
  SQL-only history/log messages are not subjected to AI credential-word filters.
  This includes statements containing token/secret column names and credential DDL;
  secure the normal SQL history/log files or disable them explicitly as needed.
  SQL mode does not capture query data for AI. Large interactive SQL is no longer
  subject to the AI interface's former 64 KiB input cap.
- Entering smart/agent mode or asking AI requires confirmation before sharing,
  unless `agent.allow_data_sharing = true` explicitly authorizes it. Queries made
  before approval are not recovered from SQL history. AI activation stops disk
  history for the session but preserves in-memory SQL navigation. Returning to SQL
  does not resume disk writes after AI activation. `settings.save_history = false`
  disables disk history explicitly; setting it back to true resumes SQL-only writes
  when AI has not been activated. `!context clear` affects AI memory, not SQL navigation.
- Credential-bearing SQL and known sensitive preview/error fields are excluded
  from AI context, including compound identifiers such as `password_hash`,
  `user_api_key`, `aws_secret` or `apiToken` (but not `token_count`). SQL output itself is not redacted or rewritten. This is not a
  universal personal-data detector; only use trusted backends after approval.
  AI-session logging masks query/credential/payload values while retaining message
  context, level and target; token-refresh/connection diagnostics are not dropped
  merely because their text contains a credential-related word.
- Local Codex requires 0.145.0 or newer; the version is checked before any context
  is sent and older releases get an upgrade hint. Local CLI/ACP children receive
  proxy/CA variables (`HTTPS_PROXY`, `HTTP_PROXY`, `ALL_PROXY`, `NO_PROXY`,
  `SSL_CERT_FILE`, `SSL_CERT_DIR`, `NODE_EXTRA_CA_CERTS`) by default.
- Autocomplete keyword loading failures are warnings; they no longer end the REPL,
  and any REPL error still saves history and closes the session.
- Authentication recovery **reconnects without automatically replaying the
  statement**, unlike the old REPL. A query may already have executed before a
  stream/authentication failure. Verify state before manually retrying writes.
- `settings.prompt` remains the complete prompt template. `{mode}` is optional;
  `settings.continuation_prompt` controls pending SQL (default `"> "`).
- Embedded skills are supplied inline from the binary; no runtime extraction or
  inaccessible local skills path is advertised. Only SKILL.md subtrees contribute
  Markdown, not the maintainer-level `cli/skills/README.md`.
- SQL statement splitting is iterative and uses bounded stack space, including
  multi-megabyte literals; it no longer spawns large-stack parsing threads. Smart
  AST classification of oversized input asks for explicit SQL instead of risking
  recursive lexer failure. Transient readline IO errors retry; EOF and permanent
  terminal failures exit without a busy error loop.
- Preserve the existing invalid-token diagnostic and prefixed SQL literals across
  the bounded lexer window (including large `X'...'` dump values); neither case
  changes the SQL golden results or drops an INSERT statement.
- AI-active masking covers the REST driver's exec/query/load/stream SQL log
  entrypoints as well as the core client; SQL-only and batch logs remain unchanged.
- Smart/agent startup loads enabled SQL history for navigation without enabling
  disk writes or adding that history to AI context.
- Codex requires stable 0.145.0 or newer. Prerelease precedence is respected:
  0.145.0-alpha.1 does not satisfy that minimum.
- Future Codex tool/execution/change-like items and requests are rejected, while
  unknown passive metadata remains compatible. Cache rejection messages distinguish
  sensitive content from budget exhaustion.
