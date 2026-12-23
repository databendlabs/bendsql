# databend-driver

Databend Node.js Client

[![image](https://img.shields.io/npm/v/databend-driver.svg)](https://www.npmjs.com/package/databend-driver)
![License](https://img.shields.io/npm/l/databend-driver.svg)
[![image](https://img.shields.io/npm/types/databend-driver.svg)](https://www.npmjs.com/package/databend-driver)

## Usage

```javascript
const { Client } = require("databend-driver");

const client = new Client(
  "databend://root:root@localhost:8000/?sslmode=disable",
);
const conn = await client.getConn();

await conn.exec(`CREATE TABLE test (
	i64 Int64,
	u64 UInt64,
	f64 Float64,
	s   String,
	s2  String,
	d   Date,
	t   DateTime
);`);

// get rows of value array
const rows = await conn.queryIter("SELECT * FROM test");
let row = await rows.next();
while (row) {
  console.log(row.values());
  row = await rows.next();
}

// get rows of map
const rows = await conn.queryIter("SELECT * FROM test");
let row = await rows.next();
while (row) {
  console.log(row.data());
  row = await rows.next();
}

// iter rows
const rows = await conn.queryIter("SELECT * FROM test");
for await (const row of rows) {
  console.log(row.values());
}

// pipe rows
import { Transform } from "node:stream";
import { finished, pipeline } from "node:stream/promises";

const rows = await conn.queryIter("SELECT * FROM test");
const stream = rows.stream();
const transformer = new Transform({
  readableObjectMode: true,
  writableObjectMode: true,
  transform(row, _, callback) {
    console.log(row.data());
  },
});
await pipeline(stream, transformer);
await finished(stream);

await conn.close();
```

### Parameter validation

**Breaking change in 0.35:** When the driver can parse SQL and you supply
nonempty parameters, missing or unused values and mixed placeholder styles
raise SQLSTATE `22023` before submission, even with server-side binding enabled.
For example, use `await conn.queryRow("SELECT :id", { id: 1 })` instead of
passing an object with extra keys. Omit parameters for SQL without placeholders.

### Date parameters

Positional and named `Date` parameters bind as UTC timestamps with an explicit
`+00:00` offset and millisecond precision. Invalid dates are rejected. For a
calendar date, a wall clock, or an original offset not stored by JavaScript
`Date`, pass a string instead. Strings are not reformatted.

### Non-finite numbers

`NaN`, `Infinity`, and `-Infinity` bind as the strings `NaN`, `inf`, and `-inf`.
Use `SELECT ?::DOUBLE` for a floating-point result instead of the string
returned by `SELECT ?`. `null` still binds as SQL `NULL`.

This also applies inside arrays and objects. In a `VARIANT` object, `{score: NaN}`
and `{score: "NaN"}` both store `{"score":"NaN"}`. Prefer server-side binding
for `ARRAY(DOUBLE)`: it converts `[0.5, NaN]` to floats on insert, whereas
client-side binding can fail to infer a common type for the mixed array.

### 64-bit integers

**Breaking change in 0.35:** `BIGINT` values are returned as `BigInt`, like
`BIGINT UNSIGNED`, so values beyond `Number.MAX_SAFE_INTEGER` are no longer
rounded. Use BigInt arithmetic, or `Number(value)` when the value is known to be
small. This also applies inside arrays, maps and tuples.

`BigInt` parameters bind exactly. Values outside the 64-bit range up to 128 bits
bind as decimal text, so insert them into a `DECIMAL` column or cast them.
Larger values are rejected.

### Fetching the first row

`queryRow()` returns the first row or `null` for an empty result. It closes
the remaining result, so errors on later pages may not be observed. Use
`queryAll()` or consume `queryIter()` to completion if you need to catch
those errors.

### Query ID tracking

```javascript
await conn.queryRow("SELECT 1");
console.log(conn.lastQueryId()); // Synchronous accessor; no await needed.
```

For remote REST connections, `conn.lastQueryId()` returns the latest query's ID,
not just the last successful query's ID. **After a SQL error, it now returns the
failed query's ID instead of the previous query's ID.**

The previous ID is retained only when the query is known not to have been sent.

The value is connection-wide and can be replaced by concurrent queries. It is
`null` before any query is submitted.

### Killing a query

```javascript
const id = conn.lastQueryId();
// ...from any connection, or another process with the same credentials:
await otherConn.killQuery(id);
```

`killQuery(id)` follows the server's `KILL QUERY` rules:

- A query started by the same connection is cancelled through its own query
  session, on every server version. Calling it right after starting a query is
  fine: while the server has not registered the query yet, `killQuery` retries
  for up to `wait_time_secs` plus 2 seconds and then returns the real result.
- Any other ID runs `KILL QUERY '<id>'` in a separate request that does not
  touch this connection's transaction or `lastQueryId()`. Users can kill their
  own queries; killing another user's query needs the global `SUPER` privilege.
  This requires a Databend server newer than v1.2.965. Error `1053` means the
  query was not found or already finished; `1063` means permission denied.

### Errors

A failed call rejects with an `Error` (typed as `DatabendError`) that has:

- `code`: the SQLSTATE, the same value as `sqlState`, as in node-postgres.
  In 0.34.x and earlier it was always `"GenericFailure"`.
- `errorCode`: the Databend error code, if the server reported the error.
- `sqlState`: the SQLSTATE. Newer servers send it; for older ones the driver
  maps it from `errorCode`. Errors raised by the driver use, for example,
  `08001` when the connection cannot be established and `22023` for an
  invalid argument.
- `queryId`: the ID of the query the error belongs to, if known. It is for
  looking the query up on the server; whether it is set does not say whether
  the request reached the server (an error raised before sending, such as an
  invalid argument, can name the ID the driver would have sent), so decide
  on retries by `code`.
- `attempts`: how many times the driver sent the failed request, including
  the first. Above 1 if it retried; it reaches the DSN's `max_attempts` once
  the driver gave up retrying (see
  [Retries](https://github.com/databendlabs/bendsql#retries)). `0` if no
  request was sent, such as for an invalid argument.

`RowIterator.next()` and `RowIteratorExt.next()` resolve to such an `Error`
instead of rejecting.

```javascript
try {
  await conn.exec("SELECT * FROM missing");
} catch (err) {
  console.log(err.code, err.errorCode, err.queryId); // 42P01 1025 ...
}
```

## Type Mapping

[Databend Types](https://docs.databend.com/sql/sql-reference/data-types/)

### General Data Types

| Databend       | Node.js   |
| -------------- | --------- |
| `BOOLEAN`      | `Boolean` |
| `TINYINT`      | `Number`  |
| `SMALLINT`     | `Number`  |
| `INT`          | `Number`  |
| `BIGINT`       | `BigInt`  |
| `FLOAT`        | `Number`  |
| `DOUBLE`       | `Number`  |
| `DECIMAL`      | `String`  |
| `DATE`         | `Date`    |
| `TIMESTAMP`    | `Date`    |
| `TIMESTAMP_TZ` | `Date`    |
| `VARCHAR`      | `String`  |
| `BINARY`       | `Buffer`  |

### Semi-Structured Data Types

| Databend    | Node.js           |
| ----------- | ----------------- |
| `ARRAY`     | `Array`           |
| `TUPLE`     | `Array`           |
| `MAP`       | `Object`          |
| `VARIANT`   | `String / Object` |
| `BITMAP`    | `String`          |
| `GEOMETRY`  | `String / Buffer` |
| `GEOGRAPHY` | `String / Buffer` |

Note: `VARIANT` is a json encoded string. Example:

```sql
CREATE TABLE example (
    data VARIANT
);
INSERT INTO example VALUES ('{"a": 1, "b": "hello"}');
```

```javascript
const row = await conn.queryRow("SELECT * FROM example limit 1;");
const data = row.values()[0];
const value = JSON.parse(data);
console.log(value);
```

`GEOMETRY` and `GEOGRAPHY` follow the current `geometry_output_format` setting. Text formats such as `GeoJSON` or `WKT` return `String`; binary formats such as `WKB` or `EWKB` return `Buffer`.

For example:

```javascript
const row = await conn.queryRow(
  "settings(geometry_output_format='WKB') SELECT st_point(60, 37)",
);
console.log(Buffer.isBuffer(row.values()[0]));
```

We also provide a helper function to convert `VARIANT` to `Object`:

```javascript
const row = await conn.queryRow("SELECT * FROM example limit 1;");
row.setOpts({ variantAsObject: true });
console.log(row.data());
```

Parameter binding

```javascript
const row = await this.conn.queryRow(
  "SELECT $1, $2, $3, $4",
  (params = [3, false, 4, "55"]),
);
const row = await this.conn.queryRow(
  "SELECT :a, :b, :c, :d",
  (params = { a: 3, b: false, c: 4, d: "55" }),
);
const row = await this.conn.queryRow("SELECT ?, ?, ?, ?", [3, false, 4, "55"]);
```

## Development

```shell
cd bindings/nodejs
pnpm install
pnpm run build:debug
pnpm run test
```

Set `RUST_TARGET` when cross-compiling. The build regenerates `generated.js` and
`native.d.ts` from the Rust bindings.
Commit any changes to `native.d.ts` after rebuilding; do not edit it by hand.
`index.d.ts` is the public entry point. It reuses the native types and adds types
for the methods implemented by `index.js`. `pnpm run test:types` checks that
public entry point without connecting to a database.

New methods on existing classes need no change in `index.d.ts`. When you add a
`#[napi]` struct or enum that users should reference, re-export it from
`index.d.ts` and import it in `tests/types/basic.ts`. Use `export type` for
type-only names. A value that users can import at runtime must also be exported
from `index.js`.
