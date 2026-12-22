# Copyright 2021 Datafuse Labs
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import asyncio
import os
import gc
import time
from datetime import datetime, date, timedelta, timezone
from decimal import Decimal

from behave import given, when, then
import unittest

os.environ["DATABEND_DRIVER_HEARTBEAT_INTERVAL_SECONDS"] = "1"
os.environ.setdefault(
    "RUST_LOG",
    "warn",
)
os.environ.setdefault("RUST_BACKTRACE", "1")
import databend_driver

tc = unittest.TestCase()
NOW = int(time.time())
DB_VERSION = os.getenv("DB_VERSION")
if DB_VERSION is not None:
    DB_VERSION = tuple(map(int, DB_VERSION.split(".")))
else:
    DB_VERSION = (100, 0, 0)

DRIVER_VERSION = os.getenv("DRIVER_VERSION")
if DRIVER_VERSION is not None:
    DRIVER_VERSION = tuple(map(int, DRIVER_VERSION.split(".")))
else:
    DRIVER_VERSION = (100, 0, 0)

POINT_GEOJSON = '{"type": "Point", "coordinates": [60,37]}'
POINT_WKT = "POINT(60 37)"
POINT_WKB = bytes.fromhex("01010000000000000000004E400000000000804240")

if DRIVER_VERSION > (0, 30, 3):
    default_tzinfo = timezone.utc
else:
    default_tzinfo = None


@given("A new Databend Driver Client")
async def _(context):
    dsn = os.getenv(
        "TEST_DATABEND_DSN",
        "databend://root:root@localhost:8000/?sslmode=disable",
    )
    if os.getenv("QUERY_RESULT_FORMAT") == "arrow":
        dsn += "&query_result_format=arrow"
    client = databend_driver.AsyncDatabendClient(dsn)
    context.conn = await client.get_conn()
    context.client = client
    context.dsn = dsn


@when("Create a test table")
async def _(context):
    await context.conn.exec("DROP TABLE IF EXISTS test")
    await context.conn.exec(
        """
        CREATE TABLE test (
            i64 Int64,
            u64 UInt64,
            f64 Float64,
            s   String,
            s2  String,
            d   Date,
            t   DateTime
        )
        """
    )


@then("Select string {input} should be equal to {output}")
async def _(context, input, output):
    row = await context.conn.query_row("SELECT ?", input)
    value = row.values()[0]
    assert output == value, f"output: {output}"


@then("Select params binding")
async def _(context):
    # Test with positional parameters
    row = await context.conn.query_row("SELECT ?, ?, ?, ?", (3, False, 4, "55"))
    assert row.values() == (3, False, 4, "55"), f"output: {row.values()}"

    # Test with named parameters
    row = await context.conn.query_row(
        "SELECT :a, :b, :c, :d", {"a": 3, "b": False, "c": 4, "d": "55"}
    )
    assert row.values() == (3, False, 4, "55"), f"output: {row.values()}"

    # Test with positional parameters again
    row = await context.conn.query_row("SELECT ?, ?, ?, ?", (3, False, 4, "55"))
    assert row.values() == (3, False, 4, "55"), f"output: {row.values()}"


@then("Select types should be expected native types")
async def _(context):
    # Binary
    row = await context.conn.query_row("select to_binary(?)", "xyz")
    assert row.values() == (b"xyz",), f"Binary: {row.values()}"

    # Array
    row = await context.conn.query_row("select to_binary(?)", ["xyz"])
    assert row.values() == (b"xyz",), f"Binary: {row.values()}"

    # Tuple
    row = await context.conn.query_row("select to_binary(?)", params=("xyz"))
    assert row.values() == (b"xyz",), f"Binary: {row.values()}"

    # Interval
    row = await context.conn.query_row("select to_interval('1 hours')")
    assert row.values() == (timedelta(hours=1),), f"Interval: {row.values()}"

    # Decimal
    row = await context.conn.query_row("SELECT 15.7563::Decimal(8,4), 2.0+3.0")
    assert row.values() == (
        Decimal("15.7563"),
        Decimal("5.0"),
    ), f"Decimal: {row.values()}"

    if DRIVER_VERSION >= (0, 33, 1):  # quote change to `"`
        # Array
        row = await context.conn.query_row("select [10::Decimal(15,2), 1.1+2.3]")
        assert row.values() == ([Decimal("10.00"), Decimal("3.40")],), (
            f"Array: {row.values()}"
        )

        # Map
        row = await context.conn.query_row("select {'xx':to_date('2020-01-01')}")
        assert row.values() == ({"xx": date(2020, 1, 1)},), f"Map: {row.values()}"

        # Tuple
        row = await context.conn.query_row(
            "select (10, '20', to_datetime('2024-04-16 12:34:56.789'))"
        )
        assert row.values() == (
            (
                10,
                "20",
                datetime(2024, 4, 16, 12, 34, 56, 789000, tzinfo=default_tzinfo),
            ),
        ), f"Tuple: {row.values()}"

    if DRIVER_VERSION > (0, 33, 7) and DB_VERSION > (1, 2, 894):
        row = await context.conn.query_row("SELECT st_point(60,37)")
        assert row.values()[0] == POINT_GEOJSON, f"geography: {row.values()}"

        row = await context.conn.query_row(
            "settings(geometry_output_format='WKT') SELECT st_point(60,37)"
        )
        assert row.values()[0] == POINT_WKT, f"geography: {row.values()}"

        row = await context.conn.query_row(
            "settings(geometry_output_format='WKB') SELECT st_point(60,37)"
        )
        assert row.values()[0] == POINT_WKB, f"geography: {row.values()}"


@then("Select numbers should iterate all rows")
async def _(context):
    rows = await context.conn.query_iter("SELECT number FROM numbers(5)")
    ret = [row.values()[0] for row in rows]
    expected = [0, 1, 2, 3, 4]
    assert ret == expected, f"ret: {ret}"


@then("Insert and Select should be equal")
async def _(context):
    await context.conn.exec(
        r"""
        INSERT INTO test VALUES
            (-1, 1, 1.0, '\'', NULL, '2011-03-06', '2011-03-06 06:20:00'),
            (-2, 2, 2.0, '"', '', '2012-05-31', '2012-05-31 11:20:00'),
            (-3, 3, 3.0, '\\', 'NULL', '2016-04-04', '2016-04-04 11:30:00')
        """
    )
    rows = await context.conn.query_iter("SELECT * FROM test")
    ret = [row.values() for row in rows]
    expected = [
        (
            -1,
            1,
            1.0,
            "'",
            None,
            date(2011, 3, 6),
            datetime(2011, 3, 6, 6, 20, tzinfo=default_tzinfo),
        ),
        (
            -2,
            2,
            2.0,
            '"',
            "",
            date(2012, 5, 31),
            datetime(2012, 5, 31, 11, 20, tzinfo=default_tzinfo),
        ),
        (
            -3,
            3,
            3.0,
            "\\",
            "NULL",
            date(2016, 4, 4),
            datetime(2016, 4, 4, 11, 30, tzinfo=default_tzinfo),
        ),
    ]
    assert ret == expected, f"ret: {ret}"


@then("Stream load and Select should be equal")
async def _(context):
    values = [
        ["-1", "1", "1.0", "'", "\\N", "2011-03-06", "2011-03-06T06:20:00Z"],
        ["-2", "2", "2.0", '"', "", "2012-05-31", "2012-05-31T11:20:00Z"],
        ["-3", "3", "3.0", "\\", "NULL", "2016-04-04", "2016-04-04T11:30:00Z"],
    ]
    progress = await context.conn.stream_load("INSERT INTO test VALUES", values)
    assert progress.write_rows == 3, f"progress.write_rows: {progress.write_rows}"

    rows = await context.conn.query_iter("SELECT * FROM test")
    ret = [row.values() for row in rows]
    expected = [
        (
            -1,
            1,
            1.0,
            "'",
            None,
            date(2011, 3, 6),
            datetime(2011, 3, 6, 6, 20, tzinfo=default_tzinfo),
        ),
        (
            -2,
            2,
            2.0,
            '"',
            None,
            date(2012, 5, 31),
            datetime(2012, 5, 31, 11, 20, tzinfo=default_tzinfo),
        ),
        (
            -3,
            3,
            3.0,
            "\\",
            "NULL",
            date(2016, 4, 4),
            datetime(2016, 4, 4, 11, 30, tzinfo=default_tzinfo),
        ),
    ]
    assert ret == expected, f"ret: {ret}"


async def test_load_file(context, load_method):
    # The load method argument replaced format_options/copy_options in v0.28.0.
    if DRIVER_VERSION < (0, 28, 0):
        context.scenario.skip("load_file requires driver >= 0.28.0")
        return

    if DRIVER_VERSION >= (0, 28, 3) and DB_VERSION >= (1, 2, 792):
        await context.conn.exec("CREATE OR REPLACE DATABASE db1")
        await context.conn.exec("use db1")

    await context.conn.exec(
        """
        CREATE OR REPLACE TABLE test1 (
            i64 Int64,
            u64 UInt64,
            f64 Float64,
            s   String,
            s2  String,
            d   Date,
            t   DateTime
        )
        """
    )
    progress = await context.conn.load_file(
        "INSERT INTO test1 VALUES from @_databend_load file_format = (type=csv)",
        "tests/data/test.csv",
        load_method,
    )
    assert progress.write_rows == 3, (
        f"{load_method} progress.write_rows: {progress.write_rows}"
    )

    rows = await context.conn.query_iter("SELECT * FROM test1")
    ret = [row.values() for row in rows]

    quoted_empty = "" if DB_VERSION >= (1, 2, 866) else None

    expected = [
        (
            -1,
            1,
            1.0,
            "'",
            None,
            date(2011, 3, 6),
            datetime(2011, 3, 6, 6, 20, tzinfo=default_tzinfo),
        ),
        (
            -2,
            2,
            2.0,
            '"',
            quoted_empty,
            date(2012, 5, 31),
            datetime(2012, 5, 31, 11, 20, tzinfo=default_tzinfo),
        ),
        (
            -3,
            3,
            3.0,
            "\\",
            "NULL",
            date(2016, 4, 4),
            datetime(2016, 4, 4, 11, 30, tzinfo=default_tzinfo),
        ),
    ]
    tc.assertEqual(ret, expected, load_method)


@then("Load file with Stage and Select should be equal")
async def _(context):
    await test_load_file(context, "stage")


@then("Load file with Streaming and Select should be equal")
async def _(context):
    await test_load_file(context, "streaming")


@then("Temp table is cleaned up when conn is dropped")
async def _(context):
    await test_temp_table(context, 1)
    if DRIVER_VERSION > (0, 30, 3):
        await test_temp_table(context, 0)


async def test_temp_table(context, by_close):
    conn = await context.client.get_conn()

    db_name = f"temp_table_async_io_{by_close}_{NOW}"
    await conn.exec(f"create or replace database {db_name}")
    await conn.exec(f"use {db_name}")

    for i in range(10):
        await conn.exec(f"create or replace temp table temp_{i}(a int)")
        await conn.exec(f"INSERT INTO temp_{i} VALUES (1),({i})")
        rows = await conn.query_iter(f"SELECT * FROM temp_{i}")
        ret = [row.values() for row in rows]
        expected = [(1,), (i,)]
        assert ret == expected, f"ret: {ret}"

    await conn.exec("DROP TABLE temp_1")

    sql = f"SELECT COUNT(*) FROM system.temporary_tables where database = '{db_name}'"
    # use conn which is stickied to the node
    rows = await conn.query_iter(sql)
    temp_table_count = list(rows)[0].values()[0]
    assert temp_table_count == 9, f"temp_table_count before close = {temp_table_count}"

    if by_close:
        await conn.close()
    else:
        del conn
        gc.collect()
        await asyncio.sleep(1)

    # check 3 nodes behind nginx
    for _ in range(3):
        rows = await context.conn.query_iter(sql)
        temp_table_count = list(rows)[0].values()[0]
        assert temp_table_count == 0, (
            f"temp_table_count after close = {temp_table_count}, by_close={by_close}"
        )


@then("last_query_id should return query ID after execution")
async def _(context):
    if DRIVER_VERSION < (0, 28, 3):
        context.scenario.skip("last_query_id requires driver >= 0.28.3")
        return

    # Initially no query ID
    assert context.conn.last_query_id() is None, "Initially should have no query ID"

    # Execute a query
    await context.conn.query_row("SELECT 1")

    # Should have a query ID now
    query_id1 = context.conn.last_query_id()
    assert query_id1 is not None, "Should have a query ID after query execution"
    assert isinstance(query_id1, str), "Query ID should be a string"
    assert len(query_id1) > 0, "Query ID should not be empty"

    # Execute another query
    await context.conn.query_row("SELECT 2")

    # Should have a different query ID
    query_id2 = context.conn.last_query_id()
    assert query_id2 is not None, "Should have a query ID after second query execution"
    assert isinstance(query_id2, str), "Query ID should be a string"
    assert query_id1 != query_id2, "Query IDs should be different"

    # Test with queryIter
    rows = await context.conn.query_iter("SELECT number FROM numbers(3)")
    list(rows)  # Consume the iterator
    query_id3 = context.conn.last_query_id()
    assert query_id3 is not None, "Should have a query ID after queryIter execution"
    assert query_id2 != query_id3, "Query IDs should be different"

    # Test with exec
    await context.conn.exec("SELECT 42")
    query_id4 = context.conn.last_query_id()
    assert query_id4 is not None, "Should have a query ID after exec execution"
    assert query_id3 != query_id4, "Query IDs should be different"


@then("SQL error should report code, SQLSTATE and query ID")
async def _(context):
    # The attributes are added after 0.34.3. Older servers send no SQLSTATE;
    # the driver maps it from the error code, so 42P01 holds for both.
    if DRIVER_VERSION < (0, 35, 0):
        context.scenario.skip("Error attributes require driver >= 0.35.0")
        return
    try:
        await context.conn.exec("SELECT * FROM missing_table_for_error_attributes")
    except databend_driver.Error as err:
        assert err.code == 1025, err
        assert err.sqlstate == "42P01", err
        assert err.query_id, err
        assert err.attempts == 1, err
        assert isinstance(err, databend_driver.ProgrammingError), err
    else:
        raise AssertionError("expected an unknown table error")


@then("killQuery should return error for non-existent query ID")
async def _(context):
    if DRIVER_VERSION < (0, 28, 3):
        context.scenario.skip("kill_query requires driver >= 0.28.3")
        return

    # Test API signature
    assert hasattr(context.conn, "kill_query"), "kill_query should be a method"
    assert callable(getattr(context.conn, "kill_query")), (
        "kill_query should be callable"
    )

    # Test killing non-existent query with valid UUID format
    non_existent_query_id = "12345678-1234-1234-1234-123456789012"

    with tc.assertRaises(Exception) as caught:
        await context.conn.kill_query(non_existent_query_id)
    err = caught.exception
    assert isinstance(err.args[0], str) and err.args[0]
    if DRIVER_VERSION >= (0, 35, 0) and DB_VERSION >= (1, 2, 966):
        assert isinstance(err, databend_driver.Error), err
        assert (err.code, err.sqlstate) == (1053, "42704"), err


@then("killQuery from another connection should cancel the query")
async def _(context):
    # Killing a query started by another connection runs `KILL QUERY`, which
    # needs databend#21058 on the server and the driver change after 0.34.3.
    if not (DRIVER_VERSION >= (0, 35, 0) and DB_VERSION >= (1, 2, 966)):
        context.scenario.skip(
            "Cross-connection KILL requires driver >= 0.35.0 and server >= 1.2.966"
        )
        return
    # DB_VERSION is unset outside the compatibility matrix; check the server itself.
    import re

    server = re.search(r"v(\d+)\.(\d+)\.(\d+)", await context.conn.version())
    if server is None or tuple(map(int, server.groups())) <= (1, 2, 965):
        context.scenario.skip("Cross-connection KILL requires server >= 1.2.966")
        return

    # Get the first response while the query is registered but still sleeping.
    # A single-row query avoids having to drain buffered results after KILL.
    separator = "&" if "?" in context.dsn else "?"
    client = databend_driver.AsyncDatabendClient(
        f"{context.dsn}{separator}wait_time_secs=1"
    )
    target = await client.get_conn()
    try:
        rows = await target.query_iter("SELECT sleep(30)")
        try:
            query_id = target.last_query_id()
            assert query_id, "expected the sleeping query's server-side ID"
            other = await context.client.get_conn()
            try:
                await other.kill_query(query_id)
                assert other.last_query_id() is None, (
                    "KILL must not change last_query_id"
                )
                # databend#21326 replaced AbortedQuery (1043) with QueryKilled (1150).
                with tc.assertRaisesRegex(
                    Exception, r"\[(?:1043|1150)\]Query canceled by KILL"
                ):
                    await asyncio.wait_for(rows.__anext__(), timeout=10)
            finally:
                await other.close()
        finally:
            rows.close()
    finally:
        await target.close()


@then("Query should not timeout")
async def _(context):
    if not (DRIVER_VERSION > (0, 30, 3) and DB_VERSION >= (1, 2, 709)):
        context.scenario.skip("Heartbeat unsupported by driver or server")
        return

    separator = "&" if "?" in context.dsn else "?"
    dsn = f"{context.dsn}{separator}wait_time_secs=3&max_rows_per_page=10000&max_rows_in_buffer=20000"
    client = databend_driver.AsyncDatabendClient(dsn)

    N = 10000
    conn = await client.get_conn()
    # Allow for heartbeat scheduling and network latency, but expire before the 10s pause ends.
    await conn.exec("set http_handler_result_timeout_secs=6")

    sql = "select * from numbers(300000)"
    rows = await conn.query_iter(sql)
    for i in range(N):
        assert await rows.__anext__() is not None
    await asyncio.sleep(10)
    for i in range(N * 10):
        assert await rows.__anext__() is not None


@then("Drop result set should close it")
async def _(context):
    if DRIVER_VERSION <= (0, 30, 3):
        context.scenario.skip("Result set cleanup unsupported by driver")
        return
    db_name = "drop_result_set_conn"
    n = (1 << 50) + 1
    conn = await context.client.get_conn()
    await conn.exec(f"create or replace database {db_name}")
    await conn.exec(f"use {db_name}")
    sql = f"select * from numbers({n})"
    rows = await conn.query_iter(sql)
    assert await rows.__anext__() is not None
    time.sleep(1)
    sql = f"select count(1) from system.processes where database ='{db_name}'"
    assert (await context.conn.query_row(sql))[0] == 1

    rows.close()
    del rows
    gc.collect()
    time.sleep(1)
    n = (await context.conn.query_row(sql))[0]
    assert n == 0, n
