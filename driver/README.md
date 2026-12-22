# Databend Driver

Databend SQL client for RestAPI

[![crates.io](https://img.shields.io/crates/v/databend-driver.svg)](https://crates.io/crates/databend-driver)
![License](https://img.shields.io/crates/l/databend-driver.svg)

## Usage

### Basic Operations

```rust
use databend_driver::Client;

let dsn = "databend://root:@localhost:8000/default?sslmode=disable";
let client = Client::new(dsn).with_name("books-app");
let conn = client.get_conn().await.unwrap();

// Execute DDL
let sql_create = "CREATE TABLE books (
    title VARCHAR,
    author VARCHAR,
    date Date
);";
conn.exec(sql_create).await.unwrap();

// Execute DML
let sql_insert = "INSERT INTO books VALUES ('The Little Prince', 'Antoine de Saint-Exupéry', '1943-04-06');";
conn.exec(sql_insert).await.unwrap();

conn.close().await
```

### Query Operations

#### Query Single Row

```rust
// Simple query
let row = conn.query("SELECT * FROM books").first().await.unwrap();
let (title, author, date): (String, String, chrono::NaiveDate) = row.unwrap().try_into().unwrap();
println!("{} {} {}", title, author, date);

// Using Builder pattern for better flexibility
let row = conn.query("SELECT * FROM books WHERE title = ?")
    .bind(params!["The Little Prince"])
    .first()
    .await.unwrap();
```

#### Query Multiple Rows

```rust
// Get all rows
let rows = conn.query("SELECT * FROM books").all().await.unwrap();
for row in rows {
    let (title, author, date): (String, String, chrono::NaiveDate) = row.try_into().unwrap();
    println!("{} {} {}", title, author, date);
}

// Stream processing for large datasets
let mut iter = conn.query("SELECT * FROM books").iter().await.unwrap();
while let Some(row) = iter.next().await {
    let (title, author, date): (String, String, chrono::NaiveDate) = row.unwrap().try_into().unwrap();
    println!("{} {} {}", title, author, date);
}
```

### Parameter Bindings

Use one placeholder style per statement: `?`, `$1` through `$n`, or `:name`.
Supply exactly the referenced parameters. Named and numbered placeholders may
repeat. Missing, unused or mixed parameters return SQLSTATE `22023` before
submission when the driver can parse the SQL. With nonempty positional parameters,
`$n` binds on the client. With named or empty parameters, `$n` is preserved as a
column reference, so `SELECT $1 FROM @s WHERE $1 > :min` binds only `:min`.
For SQL the local parser cannot recognize, native binding forwards the original
SQL and parameters to the server; client-side binding and `format_sql` fail.
Queries without `.bind()` do not require local parsing.

`Params` is opaque. Use tuples, `params!`, `Params::positional(values)` or
`Params::named(map)`. Custom `Param` implementations supply `as_json_value()`;
the driver renders SQL literals. Both `params.replace(sql)?` and
`conn.format_sql(sql, params)?` now return `Result<String>`.

Non-finite floats bind as the strings `NaN`, `inf`, and `-inf` because JSON
cannot represent them as numbers. A `FLOAT` or `DOUBLE` column converts them
on insert. `SELECT ?` returns a string for these values; use `SELECT ?::DOUBLE`
for a floating-point result. `None` still binds as SQL `NULL`.

The driver supports multiple parameter binding styles:

```rust
// Positional parameters (PostgreSQL style)
let row = conn.query("SELECT $1, $2, $3, $4")
    .bind((3, false, 4, "55"))
    .first()
    .await.unwrap();

// Named parameters
let params = params! {a => 3, b => false, c => 4, d => "55"};
let row = conn.query("SELECT :a, :b, :c, :d")
    .bind(params)
    .first()
    .await.unwrap();

// Question mark placeholders  
let row = conn.query("SELECT ?, ?, ?, ?")
    .bind((3, false, 4, "55"))
    .first()
    .await.unwrap();

// Insert with parameters
conn.exec("INSERT INTO books VALUES (?, ?, ?)")
    .bind(("New Book", "Author Name", "2024-01-01"))
    .await.unwrap();
```

### Builder Pattern API

The driver provides a flexible Builder pattern for complex queries:

```rust
// Simple execution
conn.exec("CREATE TABLE test (id INT)").await?;

// Conditional parameter binding
let query = if let Some(author_filter) = author_name {
    conn.query("SELECT * FROM books WHERE author = ?").bind((author_filter,))
} else {
    conn.query("SELECT * FROM books")
};
let books = query.all().await?;

// Different execution modes
let single_book = conn.query("SELECT * FROM books LIMIT 1").first().await?;
let all_books = conn.query("SELECT * FROM books").all().await?;
let book_stream = conn.query("SELECT * FROM books").iter().await?;
let book_stats = conn.query("SELECT COUNT(*) FROM books").iter_with_stats().await?;
```

### ORM Support

Derive `FromRow` to read a struct with `query_as`, and `ToRow`
to write it with `insert`. Derive both for a struct you read and write.
`Clone` is not required.

Result columns are read by position, not by name. Column k is read into the
k-th field that is not marked `skip_read` or `skip`, in declaration order.
Skipped fields take no column and are initialized with `Default`. `?fields`
expands to the columns of exactly those fields, in the same order, so
`SELECT ?fields` always lines up with the struct. If you write the column list
yourself or use `SELECT *`, keep it in field order: columns of compatible
types that are out of order are read into the wrong fields without an error.
A result with fewer columns than the struct reads is an error; extra trailing
columns are ignored.

Inserts write every field that is not marked `skip_write` or `skip`, in
declaration order. For nullable fields such as `Option<String>`, `None` is
written as SQL `NULL`. Non-finite floats bind as strings even in nested values.
A `VARIANT` object retains those strings. Prefer server-side binding for
`ARRAY(DOUBLE)`: client-side binding can fail to infer a common type for mixed
arrays such as `[0.5, NaN]`.

Rows are written when `insert.end()` is awaited. The table name passed to `insert` may be qualified (`db.table`) or
quoted, but must be a table name only; anything else is rejected. The driver
uses the Databend PostgreSQL dialect for local validation. Double a backtick
inside a backtick-quoted name, e.g. ``` db.`has``tick` ```.

`?fields` is expanded only where it appears as a placeholder, not inside
string literals, quoted names or comments. Values bound to `query_as`
and `insert` follow the `server_side_params` setting, like
`query` and `exec`.

Field options go in `#[row(...)]`:

- `rename = "..."` sets the column name used by `?fields` and inserts. It does
  not affect how results are read. Use the logical name without SQL quotes
  (for example, `rename = "User ID"`); the driver quotes column names.
- `skip_read` leaves the field out of reads and `?fields`.
- `skip_write` leaves the field out of inserts.
- `skip` does both.

```rust
use databend_driver::{params, FromRow, ToRow};

#[derive(FromRow, ToRow, Debug)]
struct Book {
    title: String,
    author: String,
    #[row(rename = "publication_date")]
    date: chrono::NaiveDate,
}

// `?fields` expands to the columns Book reads, including publication_date.
let books = conn.query_as::<Book>("SELECT ?fields FROM books WHERE author = ?")
    .bind(params!["Antoine de Saint-Exupéry"])
    .all()
    .await?;

let first: Option<Book> = conn.query_as::<Book>("SELECT ?fields FROM books ORDER BY title")
    .first()
    .await?;

use tokio_stream::StreamExt;
let mut rows = conn.query_as::<Book>("SELECT ?fields FROM books").iter().await?;
while let Some(book) = rows.next().await {
    println!("{:?}", book?);
}

// Insert typed objects
let mut insert = conn.insert::<Book>("books")?;
insert.write(&Book {
    title: "New Book".to_string(),
    author: "New Author".to_string(),
    date: chrono::NaiveDate::from_ymd_opt(2024, 1, 1).unwrap(),
}).await?;
let inserted = insert.end().await?;
```

A struct that only derives `FromRow` cannot be inserted, and its field types
only need the read conversion from `Value` (or `Default` for skipped fields).
A struct that only derives `ToRow` needs only the write conversion.

```rust
use databend_driver::FromRow;

#[derive(FromRow)]
struct BookView {
    title: String,
    #[row(rename = "publication_date")]
    date: chrono::NaiveDate,
    note: Option<String>,
}
```

The derives only implement the `FromRow` and `ToRow` traits and add no
methods to your struct, so it can define methods with the same names. To call
`query_field_names`, `insert_field_names` or `to_values` yourself, import the
traits with `use databend_driver::{FromRow, ToRow};`. To implement the traits by
hand, implement `FromRow::from_row` and `FromRow::query_field_names`, or
`ToRow::insert_field_names` and `ToRow::to_values`.

## Type Mapping

[Databend Types](https://docs.databend.com/sql/sql-reference/data-types/)

### General Data Types

| Databend    | Rust                    |
| ----------- | ----------------------- |
| `BOOLEAN`   | `bool`                  |
| `TINYINT`   | `i8`,`u8`               |
| `SMALLINT`  | `i16`,`u16`             |
| `INT`       | `i32`,`u32`             |
| `BIGINT`    | `i64`,`u64`             |
| `FLOAT`     | `f32`                   |
| `DOUBLE`    | `f64`                   |
| `DECIMAL`   | `String`, integers, `f32`, `f64` |
| `DATE`      | `chrono::NaiveDate`     |
| `TIMESTAMP` | `chrono::NaiveDateTime`, `chrono::DateTime<chrono_tz::Tz>`, `chrono::DateTime<chrono::Utc>` |
| `TIMESTAMP_TZ` | `chrono::DateTime<chrono::FixedOffset>`, `chrono::DateTime<chrono::Utc>` |
| `TIMESTAMP_NTZ` | `chrono::NaiveDateTime` |
| `VARCHAR`   | `String`                |
| `BINARY`    | `Vec<u8>`               |

### Numeric conversions

A field's numeric type does not have to match its column's type. For example,
`count(*)` returns `UInt64`, which can be read as `i64` or `i32` when the count
fits. A conversion succeeds only when the field type can hold the value:

- An integer type accepts an integer, float or decimal that is in range and has
  no fractional part. Otherwise the read fails with `out of range` or
  `has a fractional part`.
- `f32` and `f64` accept integers, floats and decimals, rounding to the nearest
  value. `f32` rejects finite values beyond its range.
- `bool` accepts booleans and the integers 0 and 1.
- `DATE` can also be read as a number: its days since 1970-01-01.

### Date and timestamp representation

`Value::Timestamp` stores a `chrono::DateTime<chrono_tz::Tz>` in the session
timezone, and `Value::TimestampTz` stores a `chrono::DateTime<chrono::FixedOffset>`
with the offset returned by the server. Converting `TIMESTAMP` to
`chrono::NaiveDateTime` returns the session's wall-clock time (`dt.naive_local()`),
not the client machine's local time. For example, `04:00 UTC` reads as `12:00`
in `Asia/Shanghai`. To get the previous UTC fields, read `DateTime<Utc>` and
call `.naive_utc()`. Both `TIMESTAMP` and `TIMESTAMP_TZ` support `DateTime<Utc>`.

For both `.bind()` and `ToRow`, `NaiveDate` binds as a date, `NaiveDateTime`
as wall-clock text without an offset (`Value::TimestampNtz`), and `DateTime`
with `Utc`, `chrono_tz::Tz` or `FixedOffset` as text with the numeric offset.
The server casts this text to the destination type. Use `TIMESTAMP_NTZ` to
round-trip a wall clock independently of the session timezone. For `TIMESTAMP`,
a naive input is interpreted in the session timezone. Bind an aware value to
identify an instant unambiguously during daylight saving time transitions.
Strings are passed through unchanged.

Both HTTP and Arrow decoding preserve microseconds at the SQL timestamp bounds,
including `9999-12-31 23:59:59.999999` UTC. A valid UTC instant may display in
local year 10000 after timezone conversion; the driver's wider representation
does not expand the server's accepted UTC timestamp range.

HTTP timestamps carry no offset, so decoding resolves DST by taking the earlier
instant in a fold and shifting forward by the offset change in a gap. Arrow
timestamps identify the instant unambiguously.

Python's native `datetime` only supports years 1 through 9999; for extended
years, select `to_string(value)` when using the Python binding. JavaScript
`Date` exposes timestamps at millisecond precision.

### Semi-Structured Data Types

| Databend      | Rust            |
| ------------- | --------------- |
| `ARRAY[T]`    | `Vec<T>`        |
| `TUPLE[T, U]` | `(T, U)`        |
| `MAP[K, V]`   | `HashMap<K, V>` |
| `VARIANT`     | `String`        |
| `BITMAP`      | `String`        |
| `GEOMETRY`    | `String`        |
| `GEOGRAPHY`   | `String`        |

Note: `VARIANT` is a json encoded string. Example:

```sql
CREATE TABLE example (
    data VARIANT
);
INSERT INTO example VALUES ('{"a": 1, "b": "hello"}');
```

```rust
let row = conn.query("SELECT * FROM example LIMIT 1").first().await.unwrap();
let (data,): (String,) = row.unwrap().try_into().unwrap();
let value: serde_json::Value = serde_json::from_str(&data).unwrap();
println!("{:?}", value);
```

## Migration from Old API

If you're upgrading from an older version, here's how to migrate:

```rust
// Old API
conn.exec("INSERT INTO test VALUES (?)", params![1]).await?;
conn.query_all("SELECT * FROM test WHERE id = ?", params![1]).await?;

// Builder API
conn.exec("INSERT INTO test VALUES (?)").bind(params![1]).await?;
conn.query("SELECT * FROM test WHERE id = ?").bind(params![1]).all().await?;
```

Replace `.one()` with `.first()`. It returns `None` for an empty result and
stops at the first row otherwise, with or without bound parameters. It does
not check for additional rows or errors on later pages. Use `.all()` or
consume `.iter()` to completion if you need to catch those errors.

Replace `conn.query_row(sql)`, `conn.query_all(sql)`, `conn.query_iter(sql)`,
`conn.query_iter_ext(sql)` with `conn.query(sql).first()`, `.all()`, `.iter()`,
and `.iter_with_stats()`, respectively. Use `Connection` directly instead of
`conn.inner()`. For example, use `conn.query(sql).iter().await?` instead of
`conn.inner().query_iter(sql).await?`.

The `conn` and `rest_api` modules are now private. Import `ConnectionInfo` and
`Reader` from `databend_driver` instead of `databend_driver::conn`. Use
`RowIterator` or `RowStatsIterator` for results instead of `rest_api::RestAPIRows`.
Import `QueryBuilder`, `ExecBuilder`, `RowIterator` and `RowStatsIterator` from
`databend_driver`. The iterators are no longer in `databend_driver_core::rows`.

`query(sql)` and `query_as::<T>(sql)` return `QueryBuilder<'_, Row>` and
`QueryBuilder<'_, T>` respectively. Replace `query(sql).cursor_as::<T>()` with
`query_as::<T>(sql)` and choose `.first()`, `.all()` or `.iter()` before awaiting.
`RowIterator<T>` replaces `QueryCursor<T>` and implements `Stream<Item = Result<T>>`.
Use `rows.next().await.transpose()?` for the next `Option<T>`. `query_id()`,
`schema()` and `close()` work on both typed and untyped streams.

`RowIterator<T>` and `RowStatsIterator` implement `futures_core::stream::FusedStream`.
After `close()` or the first `None`, `is_terminated()` is true and every subsequent
`next().await` returns `None`. Closing again is harmless. Metadata remains available.
An individual `Some(Err(_))` is not EOF.

For untyped queries, replace `.iter_ext()` with `.iter_with_stats()`.
Use `stream.filter_rows()` instead of `stream.filter_rows().await?` to discard
progress updates. `RowIterator::try_collect()` remains available.

Use `conn.insert::<Book>("books")?` without `.await`. Construction validates the
table name and writable fields locally. Keep `.await` on `write()` and `end()`.
`end()` sends one statement per row, so a failure can leave earlier rows committed.
