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

const { Transform } = require("node:stream");
const { finished, pipeline } = require("node:stream/promises");

const assert = require("assert");
const { Given, When, Then } = require("@cucumber/cucumber");
const util = require("util");
const sleep = util.promisify(setTimeout);

let DB_VERSION = process.env.DB_VERSION;
if (DB_VERSION) {
  DB_VERSION = DB_VERSION.split(".").map(Number);
} else {
  DB_VERSION = [100, 0, 0];
}

let DRIVER_VERSION = process.env.DRIVER_VERSION;
if (DRIVER_VERSION) {
  DRIVER_VERSION = DRIVER_VERSION.split(".").map(Number);
} else {
  DRIVER_VERSION = [100, 0, 0];
}

function compareVersions(left, right) {
  const length = Math.max(left.length, right.length);
  for (let i = 0; i < length; i++) {
    const leftPart = left[i] ?? 0;
    const rightPart = right[i] ?? 0;
    if (leftPart > rightPart) {
      return 1;
    }
    if (leftPart < rightPart) {
      return -1;
    }
  }
  return 0;
}

process.env.DATABEND_DRIVER_HEARTBEAT_INTERVAL_SECONDS = "1";
process.env.RUST_LOG = "warn,databend_driver=debug,databend_client=debug";

const { Client } = require("../index.js");

const dsn = process.env.TEST_DATABEND_DSN
  ? process.env.TEST_DATABEND_DSN
  : "databend://root:@localhost:8000/default?sslmode=disable";

const POINT_GEOJSON = '{"type": "Point", "coordinates": [60,37]}';
const POINT_WKT = "POINT(60 37)";
const POINT_WKB = Buffer.from("01010000000000000000004E400000000000804240", "hex");

Given("A new Databend Driver Client", async function () {
  this.client = new Client(dsn);
  const conn = await this.client.getConn();
  if (!conn) {
    assert.fail("No connection returned");
  }
  this.conn = conn;
  // Initially no query ID
  assert.equal(this.conn.lastQueryId(), null);

  await conn.exec("set timezone='Asia/Shanghai'");
});

Then("Select string {string} should be equal to {string}", async function (input, output) {
  const row = await this.conn.queryRow(`SELECT '${input}'`);
  const value = row.values()[0];
  assert.equal(output, value);
});

Then("Select params binding", async function () {
  if (compareVersions(DRIVER_VERSION, [0, 35, 0]) >= 0) {
    for (const [sql, params] of [
      ["SELECT ?, ?", [1]],
      ["SELECT :id", { id: 1, unused: 2 }],
      ["SELECT 1", [8, 4]],
      ["SELECT $1, ?", [1]],
    ]) {
      await assert.rejects(this.conn.queryRow(sql, params), (err) => {
        assert.equal(err.sqlState, "22023", err.message);
        assert.equal(err.attempts, 0);
        assert.equal(err.queryId, undefined);
        return true;
      });
    }

    // BigInt parameters stay exact; values beyond 64 bits bind as decimal text.
    const big = [9007199254740993n, -9223372036854775808n, 18446744073709551615n, 2n ** 100n];
    assert.equal(
      this.conn.formatSql("SELECT ?, ?, ?, ?", big),
      "SELECT 9007199254740993, -9223372036854775808, 18446744073709551615, '1267650600228229401496703205376'",
    );
    const row = await this.conn.queryRow("SELECT ?, ?, ?, ?", big);
    assert.deepStrictEqual(row.values(), [big[0], big[1], big[2], String(big[3])]);
    assert.equal(this.conn.formatSql("SELECT ?, ?", [0n, [0n, -1n]]), "SELECT 0, [0, -1]");
    assert.deepStrictEqual((await this.conn.queryRow("SELECT ?::BIGINT", [0n])).values(), [0n]);
    assert.throws(() => this.conn.formatSql("SELECT ?", [2n ** 128n]), /128-bit/);
  }

  for (const empty of [[], {}]) {
    assert.deepEqual((await this.conn.queryAll("SELECT 1", empty))[0].values(), [1]);
    assert.equal(this.conn.formatSql("SELECT (", empty), "SELECT (");
  }
  assert.equal(this.conn.formatSql("SELECT $1 FROM @s WHERE $1 > :min", { min: 3 }), "SELECT $1 FROM @s WHERE $1 > 3");
  assert.equal(this.conn.formatSql("SELECT ?", [[]]), "SELECT []");
  {
    const floats = [NaN, Infinity, -Infinity, null];
    assert.equal(this.conn.formatSql("SELECT ?, ?, ?, ?", floats), "SELECT 'NaN', 'inf', '-inf', NULL");
    const row = await this.conn.queryRow("SELECT ?, ?, ?, ?", floats);
    assert.deepEqual(row.values(), ["NaN", "inf", "-inf", null]);
    assert.equal(this.conn.formatSql("SELECT ?", [[0.5, NaN]]), "SELECT [0.5, 'NaN']");
    const nested = await this.conn.queryRow("SELECT as_string(get(?, 'score'))", [{ score: NaN }]);
    assert.deepEqual(nested.values(), ["NaN"]);
  }
  {
    const date = new Date("2025-01-01T12:00:00.123+05:30");
    const expected = "2025-01-01 06:30:00.123000+00:00";
    assert.equal(this.conn.formatSql("SELECT :ts", { ts: date }), `SELECT '${expected}'`);
    assert.throws(() => this.conn.formatSql("SELECT ?", [new Date(NaN)]), /Invalid Date/);
    const row = await this.conn.queryRow("SELECT ?, to_timestamp(?)", [date, date]);
    assert.deepEqual(row.values(), [expected, date]);
  }

  {
    const row = await this.conn.queryRow("SELECT $1, $2, $3, $4", (params = [3, false, 4, "55"]));
    assert.deepEqual(row.values(), [3, false, 4, "55"]);
  }

  {
    const row = await this.conn.queryRow("SELECT :a, :b, :c, :d", (params = { a: 3, b: false, c: 4, d: "55" }));
    assert.deepEqual(row.values(), [3, false, 4, "55"]);
  }

  {
    const row = await this.conn.queryRow("SELECT ?, ?, ?, ?", [3, false, 4, "55"]);
    assert.deepEqual(row.values(), [3, false, 4, "55"]);
  }
});

Then("Select types should be expected native types", async function () {
  // BOOLEAN
  {
    const row = await this.conn.queryRow("SELECT true, false");
    assert.deepEqual(row.values(), [true, false]);
  }

  // TINYINT
  {
    const row = await this.conn.queryRow("SELECT 1::TINYINT, 2::TINYINT");
    assert.deepEqual(row.values(), [1, 2]);
  }

  // SMALLINT
  {
    const row = await this.conn.queryRow("SELECT 1::SMALLINT, 2::SMALLINT");
    assert.deepEqual(row.values(), [1, 2]);
  }

  // INT
  {
    const row = await this.conn.queryRow("SELECT 1::INT, 2::INT");
    assert.deepEqual(row.values(), [1, 2]);
  }

  // BIGINT
  {
    const row = await this.conn.queryRow(
      "SELECT 14294967295::BIGINT, 1::BIGINT, 9007199254740993::BIGINT, -9007199254740993::BIGINT",
    );
    if (compareVersions(DRIVER_VERSION, [0, 35, 0]) >= 0) {
      // Strict: a Number equals a BigInt loosely, even after rounding.
      assert.deepStrictEqual(row.values(), [14294967295n, 1n, 9007199254740993n, -9007199254740993n]);
    } else {
      assert.deepEqual(row.values().slice(0, 2), [14294967295n, 1n]);
    }
  }

  // FLOAT
  {
    const row = await this.conn.queryRow("SELECT ?::FLOAT, ?::FLOAT", (params = [1.11, 2.22]));
    assert.deepEqual(
      row.values().map((v) => v.toFixed(2)),
      [1.11, 2.22],
    );
  }

  // DOUBLE
  {
    const row = await this.conn.queryRow("SELECT 1.11::DOUBLE, 2.22::DOUBLE");
    assert.deepEqual(
      row.values().map((v) => v.toFixed(2)),
      [1.11, 2.22],
    );
  }

  // Decimal
  {
    const row = await this.conn.queryRow(`SELECT 15.7563::Decimal(8,4), 2.0+3.0`);
    assert.deepEqual(row.values(), ["15.7563", "5.0"]);
  }

  // DATE
  {
    const row = await this.conn.queryRow("SELECT to_date('2020-01-01'), to_date('2020-01-02')");
    assert.deepEqual(row.values(), [new Date("2020-01-01"), new Date("2020-01-02")]);
  }

  // TIMESTAMP
  {
    const row = await this.conn.queryRow(
      "SELECT to_datetime('2020-01-01 12:34:56.789'), to_datetime('2020-01-02 12:34:56.789')",
    );
    assert.deepEqual(row.values(), [new Date("2020-01-01T04:34:56.789Z"), new Date("2020-01-02T04:34:56.789Z")]);
  }

  // VARCHAR
  {
    const row = await this.conn.queryRow("SELECT 'xyz', 'abc'");
    assert.deepEqual(row.values(), ["xyz", "abc"]);
  }

  // BINARY
  {
    const row = await this.conn.queryRow("select to_binary('xyz')");
    assert.deepEqual(row.values(), [Buffer.from("xyz")]);
  }

  // ARRAY
  {
    const row = await this.conn.queryRow(`SELECT [10::Decimal(15,2), 1.1+2.3]`);
    assert.deepEqual(row.values(), [["10.00", "3.40"]]);
  }

  // TUPLE
  {
    const row = await this.conn.queryRow(`SELECT (10, '20', to_datetime('2024-04-16 12:34:56.789'))`);
    assert.deepEqual(row.values(), [[10, "20", new Date("2024-04-16T04:34:56.789Z")]]);
  }

  // MAP
  {
    const row = await this.conn.queryRow(`SELECT {'xx':to_date('2020-01-01')}`);
    assert.deepEqual(row.values(), [{ xx: new Date("2020-01-01") }]);
  }

  // Variant as String
  {
    const value =
      '{"customer_id": 123, "order_id": 1001, "items": [{"name": "Shoes", "price": 59.99}, {"name": "T-shirt", "price": 19.99}]}';
    const row = await this.conn.queryRow(`SELECT parse_json('${value}')`);
    assert.deepEqual(
      row.values()[0],
      '{"customer_id":123,"items":[{"name":"Shoes","price":59.99},{"name":"T-shirt","price":19.99}],"order_id":1001}',
    );
  }

  // Variant as Object
  {
    const value =
      '{"customer_id": 123, "order_id": 1001, "items": [{"name": "Shoes", "price": 59.99}, {"name": "T-shirt", "price": 19.99}]}';
    const row = await this.conn.queryRow(`SELECT parse_json('${value}')`);
    row.setOpts({ variantAsObject: true });
    assert.deepEqual(row.values()[0], {
      customer_id: 123,
      order_id: 1001,
      items: [
        { name: "Shoes", price: 59.99 },
        { name: "T-shirt", price: 19.99 },
      ],
    });
  }

  // Variant as param
  {
    const value = [3, "15", { aa: 3 }];
    const row = await this.conn.queryRow(`SELECT ?, ?, ?`, (params = value));
    row.setOpts({ variantAsObject: true });
    assert.deepEqual(row.values(), [
      3,
      "15",
      {
        aa: 3,
      },
    ]);
  }

  // TimestampTz
  if (!(compareVersions(DRIVER_VERSION, [0, 30, 3]) > 0 && compareVersions(DB_VERSION, [1, 2, 836]) >= 0)) {
    const row = await this.conn.queryRow(`SELECT to_datetime_tz('2024-04-16 12:34:56.789 +0800'))`);
    assert.deepEqual(row.values(), [new Date("2024-04-16 04:34:56.789Z")]);
  }

  if (compareVersions(DRIVER_VERSION, [0, 33, 7]) > 0 && compareVersions(DB_VERSION, [1, 2, 894]) > 0) {
    {
      const row = await this.conn.queryRow("SELECT st_point(60,37)");
      assert.deepEqual(row.values(), [POINT_GEOJSON]);
    }

    {
      const row = await this.conn.queryRow("settings(geometry_output_format='WKT') SELECT st_point(60,37)");
      assert.deepEqual(row.values(), [POINT_WKT]);
    }

    {
      const row = await this.conn.queryRow("settings(geometry_output_format='WKB') SELECT st_point(60,37)");
      assert.deepEqual(row.values(), [POINT_WKB]);
    }
  }
});

Then("Select numbers should iterate all rows", async function () {
  // iter
  {
    let rows = await this.conn.queryIter("SELECT number FROM numbers(5)");

    let schema = rows.schema();
    const fields = schema.fields();
    assert.equal(fields[0].name, "number");
    assert.equal(fields[0].dataType, "UInt64");

    let ret = [];
    let row = await rows.next();
    while (row) {
      ret.push(row.values()[0]);
      row = await rows.next();
    }
    const expected = [0, 1, 2, 3, 4];
    assert.deepEqual(ret, expected);
  }

  // iter as async iterator
  {
    let rows = await this.conn.queryIter("SELECT number FROM numbers(5)");
    let ret = [];
    for await (const row of rows) {
      ret.push(row.values()[0]);
    }
    const expected = [0, 1, 2, 3, 4];
    assert.deepEqual(ret, expected);
  }

  // async iter return with field names
  {
    let rows = await this.conn.queryIter("SELECT number as n FROM numbers(5)");
    let ret = [];
    for await (const row of rows) {
      ret.push(row.data());
    }
    const expected = [{ n: 0 }, { n: 1 }, { n: 2 }, { n: 3 }, { n: 4 }];
    assert.deepEqual(ret, expected);
  }

  // pipeline transform rows as stream
  {
    let rows = await this.conn.queryIter("SELECT number FROM numbers(5)");
    const ret = [];
    const stream = rows.stream();
    const transformer = new Transform({
      readableObjectMode: true,
      writableObjectMode: true,
      transform(row, _, callback) {
        ret.push(row.values()[0]);
        callback();
      },
    });
    await pipeline(stream, transformer);
    await finished(stream);
    const expected = [0, 1, 2, 3, 4];
    assert.deepEqual(ret, expected);
  }
});

When("Create a test table", async function () {
  await this.conn.exec("DROP TABLE IF EXISTS test");
  await this.conn.exec(`CREATE TABLE test (
		i64 Int64,
		u64 UInt64,
		f64 Float64,
		s   String,
		s2  String,
		d   Date,
		t   DateTime
    );`);
});

Then("Insert and Select should be equal", async function () {
  await this.conn.exec(`INSERT INTO test VALUES
    (-1, 1, 1.0, '\\'', NULL, '2011-03-06', '2011-03-06 06:20:00'),
    (-2, 2, 2.0, '"', '', '2012-05-31', '2012-05-31 11:20:00'),
    (-3, 3, 3.0, '\\\\', 'NULL', '2016-04-04', '2016-04-04 11:30:00')`);
  const rows = await this.conn.queryIter("SELECT * FROM test");
  const ret = [];
  for await (const row of rows) {
    ret.push(row.values());
  }
  const expected = [
    [-1, 1, 1.0, "'", null, new Date("2011-03-06"), new Date("2011-03-05T22:20:00Z")],
    [-2, 2, 2.0, '"', "", new Date("2012-05-31"), new Date("2012-05-31T03:20:00Z")],
    [-3, 3, 3.0, "\\", "NULL", new Date("2016-04-04"), new Date("2016-04-04T03:30:00Z")],
  ];
  assert.deepEqual(ret, expected);
});

Then("Stream load and Select should be equal", async function () {
  const values = [
    ["-1", "1", "1.0", "'", "\\N", "2011-03-06", "2011-03-06T06:20:00Z"],
    ["-2", "2", "2.0", '"', "", "2012-05-31", "2012-05-31T11:20:00Z"],
    ["-3", "3", "3.0", "\\", "NULL", "2016-04-04", "2016-04-04T11:30:00Z"],
  ];
  const progress = await this.conn.streamLoad(`INSERT INTO test VALUES`, values);
  assert.equal(progress.writeRows, 3);

  const rows = await this.conn.queryIter("SELECT * FROM test");
  const ret = [];
  for await (const row of rows) {
    ret.push(row.values());
  }
  const expected = [
    [-1, 1, 1.0, "'", null, new Date("2011-03-06"), new Date("2011-03-06T06:20:00Z")],
    [-2, 2, 2.0, '"', null, new Date("2012-05-31"), new Date("2012-05-31T11:20:00Z")],
    [-3, 3, 3.0, "\\", "NULL", new Date("2016-04-04"), new Date("2016-04-04T11:30:00Z")],
  ];
  assert.deepEqual(ret, expected);
});

Then("Load file with Stage and Select should be equal", async function () {
  const progress = await this.conn.loadFile(
    `INSERT INTO test VALUES from @_databend_load file_format=(type=csv)`,
    "tests/data/test.csv",
    "stage",
  );
  assert.equal(progress.writeRows, 3);

  const rows = await this.conn.queryIter("SELECT * FROM test");
  const ret = [];
  for await (const row of rows) {
    ret.push(row.values());
  }
  const expected = [
    [-1, 1, 1.0, "'", null, new Date("2011-03-06"), new Date("2011-03-05T22:20:00Z")],
    [-2, 2, 2.0, '"', "", new Date("2012-05-31"), new Date("2012-05-31T03:20:00Z")],
    [-3, 3, 3.0, "\\", "NULL", new Date("2016-04-04"), new Date("2016-04-04T03:30:00Z")],
  ];
  assert.deepEqual(ret, expected);
});

Then("Load file with Streaming and Select should be equal", async function () {
  const progress = await this.conn.loadFile(
    `INSERT INTO test VALUES from @_databend_load file_format=(type=csv)`,
    "tests/data/test.csv",
    "streaming",
  );
  assert.equal(progress.writeRows, 3);

  const rows = await this.conn.queryIter("SELECT * FROM test");
  const ret = [];
  for await (const row of rows) {
    ret.push(row.values());
  }
  const expected = [
    [-1, 1, 1.0, "'", null, new Date("2011-03-06"), new Date("2011-03-05T22:20:00Z")],
    [-2, 2, 2.0, '"', "", new Date("2012-05-31"), new Date("2012-05-31T03:20:00Z")],
    [-3, 3, 3.0, "\\", "NULL", new Date("2016-04-04"), new Date("2016-04-04T03:30:00Z")],
  ];
  assert.deepEqual(ret, expected);
});

Then("Temp table is cleaned up when conn is dropped", async function () {
  await this.conn.exec(`create or replace temp table temp_1(a int)`);
  await this.conn.exec(`INSERT INTO temp_1 VALUES (1),(2)`);

  const rows = await this.conn.queryIter("SELECT * FROM temp_1");
  const ret = [];
  for await (const row of rows) {
    ret.push(row.values());
  }
  assert.deepEqual(ret, [[1], [2]]);
  await this.conn.exec(`drop table temp_1`);
});

Then("last_query_id should return query ID after execution", async function () {
  // Execute a query
  await this.conn.queryRow("SELECT 1");

  // Should have a query ID now
  const queryId1 = this.conn.lastQueryId();
  assert.notEqual(queryId1, null);
  assert.equal(typeof queryId1, "string");
  assert(queryId1.length > 0);

  // Execute another query
  await this.conn.queryRow("SELECT 2");

  // Should have a different query ID
  const queryId2 = this.conn.lastQueryId();
  assert.notEqual(queryId2, null);
  assert.equal(typeof queryId2, "string");
  assert.notEqual(queryId1, queryId2);

  // Test with queryIter
  await this.conn.queryIter("SELECT number FROM numbers(3)");
  const queryId3 = this.conn.lastQueryId();
  assert.notEqual(queryId3, null);
  assert.notEqual(queryId2, queryId3);

  // Test with exec
  await this.conn.exec("SELECT 42");
  const queryId4 = this.conn.lastQueryId();
  assert.notEqual(queryId4, null);
  assert.notEqual(queryId3, queryId4);
});

Then("SQL error should report code, SQLSTATE and query ID", async function () {
  // The properties are added after 0.34.3. Older servers send no SQLSTATE;
  // the driver maps it from the error code, so 42P01 holds for both.
  if (compareVersions(DRIVER_VERSION, [0, 35, 0]) < 0) {
    return "skipped";
  }
  try {
    await this.conn.exec("SELECT * FROM missing_table_for_error_attributes");
    assert.fail("expected an unknown table error");
  } catch (err) {
    assert.equal(err.errorCode, 1025, err.message);
    assert.equal(err.sqlState, "42P01", err.message);
    assert.equal(err.code, "42P01", err.message);
    assert.ok(err.queryId, err.message);
    assert.equal(err.attempts, 1, err.message);
  }
});

Then("killQuery should return error for non-existent query ID", async function () {
  // Test API signature
  assert.equal(typeof this.conn.killQuery, "function", "killQuery should be a function");

  // Test killing non-existent query with valid UUID format
  const nonExistentQueryId = "12345678-1234-1234-1234-123456789012";

  await assert.rejects(this.conn.killQuery(nonExistentQueryId), (err) => {
    assert.ok(err instanceof Error && err.message.length > 0);
    if (compareVersions(DRIVER_VERSION, [0, 35, 0]) >= 0 && compareVersions(DB_VERSION, [1, 2, 966]) >= 0) {
      assert.equal(err.errorCode, 1053, err.message);
      assert.equal(err.sqlState, "42704", err.message);
    }
    return true;
  });
});

Then("killQuery from another connection should cancel the query", { timeout: 60000 }, async function () {
  // Killing a query started by another connection runs `KILL QUERY`, which
  // needs databend#21058 on the server and the driver change after 0.34.3.
  if (!(compareVersions(DRIVER_VERSION, [0, 35, 0]) >= 0 && compareVersions(DB_VERSION, [1, 2, 966]) >= 0)) {
    return "skipped";
  }
  // DB_VERSION is unset outside the compatibility matrix; check the server itself.
  const serverVersion = (await this.conn.version()).match(/v(\d+)\.(\d+)\.(\d+)/);
  if (!serverVersion || compareVersions(serverVersion.slice(1).map(Number), [1, 2, 965]) <= 0) {
    return "skipped";
  }
  // Get the first response while the query is registered but still sleeping.
  // A single-row query avoids having to drain buffered results after KILL.
  const client = new Client(`${dsn}${dsn.includes("?") ? "&" : "?"}wait_time_secs=1`);
  const target = await client.getConn();
  try {
    const rows = await target.queryIter("SELECT sleep(30)");
    try {
      const queryId = target.lastQueryId();
      assert.ok(queryId, "expected the sleeping query's server-side ID");
      const other = await this.client.getConn();
      try {
        await other.killQuery(queryId);
        assert.equal(other.lastQueryId(), null, "KILL must not change lastQueryId");
        // RowIterator.next() resolves to an Error on a query failure.
        const result = await rows.next();
        assert.ok(result instanceof Error, "expected cancellation instead of a row or EOF");
        // databend#21326 replaced AbortedQuery (1043) with QueryKilled (1150).
        assert.match(result.message, /\[(?:1043|1150)\]Query canceled by KILL/);
      } finally {
        await other.close();
      }
    } finally {
      rows.close();
    }
  } finally {
    await target.close();
  }
});

Then("Query should not timeout", { timeout: 60000 }, async function () {
  if (!(compareVersions(DRIVER_VERSION, [0, 30, 3]) > 0 && compareVersions(DB_VERSION, [1, 2, 709]) >= 0)) {
    return "skipped";
  }
  const page_size = 10000;

  const client = new Client(
    `${dsn}${dsn.includes("?") ? "&" : "?"}wait_time_secs=3&max_rows_per_page=${page_size}&max_rows_in_buffer=20000`,
  );

  const conn = await client.getConn();
  // Allow for heartbeat scheduling and network latency, but expire before the 10s pause ends.
  await conn.exec("set http_handler_result_timeout_secs=6");
  const row = await conn.queryRow("show settings like 'http_handler_result_timeout_secs'");
  assert.equal(row.values()[1], "6");

  const sql = "select * from numbers(300000)";
  const rows = await conn.queryIter(sql);

  for (let i = 0; i < page_size; i++) {
    const row = await rows.next();
    assert.ok(row && !(row instanceof Error), `Expected row before pause at ${i}: ${row}`);
  }

  await sleep(10000);

  for (let i = 0; i < page_size * 10; i++) {
    const row = await rows.next();
    assert.ok(row && !(row instanceof Error), `Expected row after pause at ${i}: ${row}`);
  }
  rows.close();
  await conn.close();
});

Then("Drop result set should close it", async function () {
  if (compareVersions(DRIVER_VERSION, [0, 30, 3]) < 0) {
    return "skipped";
  }
  const dbName = "drop_result_set_js";
  const n = (1n << 50n) + 1n;

  const conn = await this.client.getConn();

  await conn.exec(`create or replace database ${dbName}`);
  await conn.exec(`use ${dbName}`);

  const sql = `select * from numbers(${n.toString()})`;
  let rows = await conn.queryIter(sql);

  const firstRow = await rows.next();
  assert.notEqual(firstRow, null);

  await new Promise((resolve) => setTimeout(resolve, 1000));

  const processSql = `select count(1) from system.processes where database = '${dbName}'`;
  const processResult = await this.conn.queryRow(processSql);
  assert.equal(processResult.values()[0], 1, `processResult = ${processResult.values()}`);

  rows.close();

  await new Promise((resolve) => setTimeout(resolve, 1000));

  const finalResult = await this.conn.queryRow(processSql);
  const finalCount = finalResult.values()[0];
  assert.equal(finalCount, 0, `processResult = ${finalCount}`);
});
