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

import os
import gc
from datetime import datetime, date, timedelta, timezone
from decimal import Decimal
from enum import Enum
import time
from time import sleep
import unittest

from behave import given, when, then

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


class IntId(int, Enum):
    """`str()` of these members is a label such as `IntId.MAX`."""

    MAX = 2**63
    LARGE = 2**64


class MaskedInt(int):
    """An int whose display text is a different, valid number."""

    def __str__(self):
        return "0"

    __repr__ = __str__


if DRIVER_VERSION > (0, 30, 3):
    default_tzinfo = timezone.utc
else:
    default_tzinfo = None


@given("A new Databend Driver Client")
def _(context):
    dsn = os.getenv(
        "TEST_DATABEND_DSN",
        "databend://root:root@localhost:8000/?sslmode=disable",
    )
    if os.getenv("QUERY_RESULT_FORMAT") == "arrow":
        dsn += "&query_result_format=arrow"
    client = databend_driver.BlockingDatabendClient(dsn)
    context.conn = client.get_conn()
    context.client = client
    context.dsn = dsn


@when("Create a test table")
def _(context):
    context.conn.exec("DROP TABLE IF EXISTS test")
    context.conn.exec(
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
def _(context, input, output):
    row = context.conn.query_row(f"SELECT '{input}'")
    value = row.values()[0]
    assert output == value, f"output: {output}"


@then("Select params binding")
def _(context):
    if DRIVER_VERSION >= (0, 35, 0):
        for sql, params in [
            ("SELECT ?, ?", [1]),
            ("SELECT :id", {"id": 1, "unused": 2}),
            ("SELECT 1", [8, 4]),
            ("SELECT $1, ?", [1]),
        ]:
            with tc.assertRaises(databend_driver.Error) as caught:
                context.conn.query_row(sql, params)
            err = caught.exception
            assert (err.sqlstate, err.attempts, err.query_id) == ("22023", 0, None), err

        for empty in ([], (), {}):
            assert context.conn.query_all("SELECT 1", empty)[0].values() == (1,)
            # No local parsing when there is nothing to bind.
            assert context.conn.format_sql("SELECT (", empty) == "SELECT ("
        assert (
            context.conn.format_sql("SELECT $1 FROM @s WHERE $1 > :min", {"min": 3})
            == "SELECT $1 FROM @s WHERE $1 > 3"
        )

        # Exact numeric parameters: integers beyond 64 bits and finite Decimals
        # that fit DECIMAL(76, s) bind as JSON numbers with every digit, rendered
        # as numeric literals.
        exact = [
            Decimal("12345678901234567.89"),
            Decimal("-1E-30"),
            Decimal("1E+3"),
            Decimal("1E-76"),
            Decimal("9" * 76),
            # Trailing fractional zeros are dropped only when needed to fit.
            Decimal("9" * 76 + ".0"),
            Decimal("1.0E-76"),
            2**64 - 1,
            -(2**70),
            -(10**75),
            IntId.MAX,
            IntId.LARGE,
            MaskedInt(-(2**70)),
            MaskedInt(5),
        ]
        assert context.conn.format_sql(
            "SELECT " + ", ".join("?" * len(exact)), exact
        ) == (
            "SELECT 12345678901234567.89, -0.000000000000000000000000000001, 1000, 0."
            + "0" * 75
            + "1, "
            + "9" * 76
            + ", "
            + "9" * 76
            + ", 0."
            + "0" * 75
            + "1, 18446744073709551615, -1180591620717411303424, -1"
            + "0" * 75
            + ", 9223372036854775808, 18446744073709551616, -1180591620717411303424, 5"
        )
        # Values that cannot be exact in DECIMAL(76) convert through float as
        # before, without expanding 1E-1000000000 to a billion digits.
        inexact = [
            Decimal("NaN"),
            Decimal("-Infinity"),
            Decimal("1E-1000000000"),
            Decimal("-1.23E+80"),
            Decimal("0E-1000000"),
            Decimal("9" * 77),
            Decimal("9" * 77 + ".0"),
            Decimal("1.0E-77"),
            10**80,
        ]
        assert context.conn.format_sql(
            "SELECT " + ", ".join("?" * len(inexact)), inexact
        ) == ("SELECT 'NaN', '-inf', 0.0, -1.23e+80, 0.0, 1e+77, 1e+77, 1e-77, 1e+80")
        # Server-side binding currently turns fractional and out-of-range JSON
        # numbers into DOUBLE, so check the exact values with client-side binding.
        separator = "&" if "?" in context.dsn else "?"
        client = databend_driver.BlockingDatabendClient(
            f"{context.dsn}{separator}server_side_params=disable"
        )
        conn = client.get_conn()
        row = conn.query_row("SELECT " + ", ".join("?" * len(exact)), exact)
        conn.close()
        assert row.values() == tuple(
            int(v) if isinstance(v, int) else v for v in exact
        ), f"Exact numeric params: {row.values()}"

    # Test with positional parameters
    row = context.conn.query_row("SELECT ?, ?, ?, ?", (3, False, 4, "55"))
    assert row.values() == (3, False, 4, "55"), f"output: {row.values()}"

    # Test with named parameters
    row = context.conn.query_row(
        "SELECT :a, :b, :c, :d", {"a": 3, "b": False, "c": 4, "d": "55"}
    )
    assert row.values() == (3, False, 4, "55"), f"output: {row.values()}"

    row = context.conn.query_row("SELECT ?", 4)
    assert row.values() == (4,), f"output: {row.values()}"

    if DRIVER_VERSION >= (0, 35, 0):
        floats = [float("nan"), float("inf"), float("-inf"), None]
        assert (
            context.conn.format_sql("SELECT ?, ?, ?, ?", floats)
            == "SELECT 'NaN', 'inf', '-inf', NULL"
        )
        row = context.conn.query_row("SELECT ?, ?, ?, ?", floats)
        assert row.values() == ("NaN", "inf", "-inf", None)

        local = datetime(2025, 1, 1, 12, 0, 0, 123456)
        aware = local.replace(tzinfo=timezone(timedelta(hours=5, minutes=30)))
        expected = (
            "2025-01-01",
            "2025-01-01 12:00:00.123456",
            "2025-01-01 12:00:00.123456+05:30",
        )
        row = context.conn.query_row("SELECT ?, ?, ?", [local.date(), local, aware])
        assert row.values() == expected, row.values()
        assert (
            context.conn.format_sql("SELECT :ts", {"ts": aware})
            == f"SELECT '{expected[2]}'"
        )

    # Test with positional parameters again
    row = context.conn.query_row("SELECT ?, ?, ?, ?", (3, False, 4, "55"))
    assert row.values() == (3, False, 4, "55"), f"output: {row.values()}"


@then("Select types should be expected native types")
def _(context):
    # Binary
    row = context.conn.query_row("select to_binary('xyz')")
    assert row.values() == (b"xyz",), f"Binary: {row.values()}"

    # Older drivers decode a one-microsecond interval as one millisecond.
    if DRIVER_VERSION >= (0, 28, 0):
        # Interval
        row = context.conn.query_row("select to_interval('1 microseconds')")
        assert row.values() == (timedelta(microseconds=1),), f"Interval: {row.values()}"

    # Decimal
    row = context.conn.query_row("SELECT 15.7563::Decimal(8,4), 2.0+3.0")
    assert row.values() == (
        Decimal("15.7563"),
        Decimal("5.0"),
    ), f"Decimal: {row.values()}"

    # Array
    row = context.conn.query_row("select [10::Decimal(15,2), 1.1+2.3]")
    assert row.values() == ([Decimal("10.00"), Decimal("3.40")],), (
        f"Array: {row.values()}"
    )

    import sys

    if (
        DRIVER_VERSION > (0, 30, 3)
        and DB_VERSION > (1, 2, 836)
        and sys.version_info.minor >= 8
    ):
        tz = "Asia/Shanghai"
        if sys.version_info.minor >= 9:
            from zoneinfo import ZoneInfo

            tz_expected = ZoneInfo(tz)
        else:
            tz_expected = timezone(timedelta(hours=8))
        context.conn.exec(f"set timezone='{tz}'")
        row = context.conn.query_row("select to_datetime('2024-04-16 12:34:56.789')")
        exp = datetime(2024, 4, 16, 12, 34, 56, 789000, tzinfo=tz_expected)
        assert row.values()[0] == exp, f"datetime(session level tz): {row.values()}"
        context.conn.exec("set timezone='UTC'")

        if DB_VERSION >= (1, 2, 839):
            row = context.conn.query_row(
                f"settings(timezone='{tz}') select to_datetime('2024-04-16 12:34:56.789')"
            )
            assert row.values()[0] == exp, f"datetime(query level tz): {row.values()}"

            row = context.conn.query_row(
                f"settings(timezone='{tz}') select to_datetime('2024-04-16 12:34:56.789'), 10"
            )
            assert row.values()[0] == exp, (
                f"datetime in Tuple: {row.values()[0]} != {exp}"
            )

        tz_expected = timezone(timedelta(hours=6))
        row = context.conn.query_row(
            f"settings(timezone='{tz}') select to_timestamp_tz('2024-04-16 12:34:56.789 +0600')"
        )
        exp = datetime(2024, 4, 16, 12, 34, 56, 789000, tzinfo=tz_expected)
        exp_bug = datetime(2024, 4, 16, 18, 34, 56, 789000, tzinfo=tz_expected)
        if (
            DB_VERSION >= (1, 2, 840)
            and not os.getenv("QUERY_RESULT_FORMAT") == "arrow"
        ) or (
            DB_VERSION >= (1, 2, 844) and os.getenv("QUERY_RESULT_FORMAT") == "arrow"
        ):
            assert row.values()[0] == exp, f"timestamp_tz: {row.values()[0]} {exp}"
        else:
            assert row.values()[0] == exp_bug, (
                f"timestamp_tz: {row.values()[0]} {exp_bug}"
            )

    if DRIVER_VERSION > (0, 33, 7) and DB_VERSION > (1, 2, 894):
        row = context.conn.query_row("SELECT st_point(60,37)")
        assert row.values()[0] == POINT_GEOJSON, f"geography: {row.values()}"
        row = context.conn.query_row(
            "settings(geometry_output_format='WKT') SELECT st_point(60,37)"
        )
        assert row.values()[0] == POINT_WKT, f"geography: {row.values()}"
        row = context.conn.query_row(
            "settings(geometry_output_format='WKB') SELECT st_point(60,37)"
        )
        assert row.values()[0] == POINT_WKB, f"geography: {row.values()}"

    if DRIVER_VERSION >= (0, 33, 1):  # quote change to `"`
        # Map
        row = context.conn.query_row("select {'xx':to_date('2020-01-01')}")
        assert row.values() == ({"xx": date(2020, 1, 1)},), f"Map: {row.values()}"

        # Tuple
        row = context.conn.query_row(
            "select (10, '20', to_datetime('2024-04-16 12:34:56.789'))"
        )
        assert row.values() == (
            (
                10,
                "20",
                datetime(2024, 4, 16, 12, 34, 56, 789000, tzinfo=default_tzinfo),
            ),
        ), f"Tuple: {row.values()}"


@then("Select numbers should iterate all rows")
def _(context):
    rows = context.conn.query_iter("SELECT number FROM numbers(5)")
    ret = [row.values()[0] for row in rows]
    expected = [0, 1, 2, 3, 4]
    assert ret == expected, f"ret: {ret}"


@then("Insert and Select should be equal")
def _(context):
    context.conn.exec(
        r"""
        INSERT INTO test VALUES
            (-1, 1, 1.0, '\'', NULL, '2011-03-06', '2011-03-06 06:20:00'),
            (-2, 2, 2.0, '"', '', '2012-05-31', '2012-05-31 11:20:00'),
            (-3, 3, 3.0, '\\', 'NULL', '2016-04-04', '2016-04-04 11:30:00')
        """
    )
    rows = context.conn.query_iter("SELECT * FROM test")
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
def _(context):
    values = [
        ["-1", "1", "1.0", "'", "\\N", "2011-03-06", "2011-03-06T06:20:00Z"],
        ["-2", "2", "2.0", '"', "", "2012-05-31", "2012-05-31T11:20:00Z"],
        ["-3", "3", "3.0", "\\", "NULL", "2016-04-04", "2016-04-04T11:30:00Z"],
    ]
    progress = context.conn.stream_load("INSERT INTO test VALUES", values)
    assert progress.write_rows == 3, f"progress.write_rows: {progress.write_rows}"

    rows = context.conn.query_iter("SELECT * FROM test")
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


def test_load_file(context, load_method):
    # The load method argument replaced format_options/copy_options in v0.28.0.
    if DRIVER_VERSION < (0, 28, 0):
        context.scenario.skip("load_file requires driver >= 0.28.0")
        return

    if DRIVER_VERSION >= (0, 28, 3) and DB_VERSION >= (1, 2, 792):
        context.conn.exec("CREATE OR REPLACE DATABASE db1")
        context.conn.exec("use db1")
    context.conn.exec(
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
    progress = context.conn.load_file(
        "INSERT INTO test1 VALUES FROM @_databend_load file_format = (type=csv)",
        "tests/data/test.csv",
    )
    assert progress.write_rows == 3, (
        f"{load_method} progress.write_rows: {progress.write_rows}"
    )

    rows = context.conn.query_iter("SELECT * FROM test1")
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
def _(context):
    test_load_file(context, "stage")


@then("Load file with Streaming and Select should be equal")
def _(context):
    test_load_file(context, "streaming")


@then("Temp table is cleaned up when conn is dropped")
def _(context):
    test_temp_table(context, 1)
    if DRIVER_VERSION > (0, 30, 3):
        test_temp_table(context, 0)


def test_temp_table(context, by_close):
    conn = context.client.get_conn()
    db_name = f"temp_table_blocking_{by_close}_{NOW}"
    conn.exec(f"create or replace database {db_name}")
    conn.exec(f"use {db_name}")
    for i in range(10):
        conn.exec(f"create or replace temp table temp_{i}(a int)")
        conn.exec(f"INSERT INTO temp_{i} VALUES (1),({i})")
        rows = conn.query_iter(f"SELECT * FROM temp_{i}")
        ret = [row.values() for row in rows]
        expected = [(1,), (i,)]
        assert ret == expected, f"ret: {ret}, expected: {expected}"

    conn.exec("DROP TABLE temp_1")

    # use conn which is stickied to the node
    sql = f"SELECT COUNT(*) FROM system.temporary_tables where database = '{db_name}'"
    rows = conn.query_iter(sql)
    temp_table_count = list(rows)[0].values()[0]
    assert temp_table_count == 9, f"temp_table_count before close = {temp_table_count}"

    if by_close:
        conn.close()
    else:
        del conn
        gc.collect()
        sleep(1)

    # check 3 nodes behind nginx
    for _ in range(3):
        rows = context.conn.query_iter(sql)
        temp_table_count = list(rows)[0].values()[0]
        assert temp_table_count == 0, (
            f"temp_table_count after close = {temp_table_count}, by_close={by_close}"
        )


@then("last_query_id should return query ID after execution")
def _(context):
    if DRIVER_VERSION < (0, 28, 3):
        context.scenario.skip("last_query_id requires driver >= 0.28.3")
        return

    # Initially no query ID
    assert context.conn.last_query_id() is None, "Initially should have no query ID"

    # Execute a query
    context.conn.query_row("SELECT 1")

    # Should have a query ID now
    query_id1 = context.conn.last_query_id()
    assert query_id1 is not None, "Should have a query ID after query execution"
    assert isinstance(query_id1, str), "Query ID should be a string"
    assert len(query_id1) > 0, "Query ID should not be empty"

    # Execute another query
    context.conn.query_row("SELECT 2")

    # Should have a different query ID
    query_id2 = context.conn.last_query_id()
    assert query_id2 is not None, "Should have a query ID after second query execution"
    assert isinstance(query_id2, str), "Query ID should be a string"
    assert query_id1 != query_id2, "Query IDs should be different"

    # Test with queryIter
    rows = context.conn.query_iter("SELECT number FROM numbers(3)")
    list(rows)  # Consume the iterator
    query_id3 = context.conn.last_query_id()
    assert query_id3 is not None, "Should have a query ID after queryIter execution"
    assert query_id2 != query_id3, "Query IDs should be different"

    # Test with exec
    context.conn.exec("SELECT 42")
    query_id4 = context.conn.last_query_id()
    assert query_id4 is not None, "Should have a query ID after exec execution"
    assert query_id3 != query_id4, "Query IDs should be different"


@then("SQL error should report code, SQLSTATE and query ID")
def _(context):
    # The attributes are added after 0.34.3. Older servers send no SQLSTATE;
    # the driver maps it from the error code, so 42P01 holds for both.
    if DRIVER_VERSION < (0, 35, 0):
        context.scenario.skip("Error attributes require driver >= 0.35.0")
        return
    try:
        context.conn.exec("SELECT * FROM missing_table_for_error_attributes")
    except databend_driver.Error as err:
        assert err.code == 1025, err
        assert err.sqlstate == "42P01", err
        assert err.query_id, err
        assert err.attempts == 1, err
        assert isinstance(err, databend_driver.ProgrammingError), err
    else:
        raise AssertionError("expected an unknown table error")


@then("killQuery should return error for non-existent query ID")
def _(context):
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
        context.conn.kill_query(non_existent_query_id)
    err = caught.exception
    assert isinstance(err.args[0], str) and err.args[0]
    if DRIVER_VERSION >= (0, 35, 0) and DB_VERSION >= (1, 2, 966):
        assert isinstance(err, databend_driver.Error), err
        assert (err.code, err.sqlstate) == (1053, "42704"), err


@then("killQuery from another connection should cancel the query")
def _(context):
    # Killing a query started by another connection runs `KILL QUERY`, which
    # needs databend#21058 on the server and the driver change after 0.34.3.
    if not (DRIVER_VERSION >= (0, 35, 0) and DB_VERSION >= (1, 2, 966)):
        context.scenario.skip(
            "Cross-connection KILL requires driver >= 0.35.0 and server >= 1.2.966"
        )
        return
    # DB_VERSION is unset outside the compatibility matrix; check the server itself.
    import re

    server = re.search(r"v(\d+)\.(\d+)\.(\d+)", context.conn.version())
    if server is None or tuple(map(int, server.groups())) <= (1, 2, 965):
        context.scenario.skip("Cross-connection KILL requires server >= 1.2.966")
        return
    # Get the first response while the query is registered but still sleeping.
    # A single-row query avoids having to drain buffered results after KILL.
    separator = "&" if "?" in context.dsn else "?"
    client = databend_driver.BlockingDatabendClient(
        f"{context.dsn}{separator}wait_time_secs=1"
    )
    target = client.get_conn()
    try:
        rows = target.query_iter("SELECT sleep(30)")
        try:
            query_id = target.last_query_id()
            assert query_id, "expected the sleeping query's server-side ID"
            other = context.client.get_conn()
            try:
                other.kill_query(query_id)
                assert other.last_query_id() is None, (
                    "KILL must not change last_query_id"
                )
                # databend#21326 replaced AbortedQuery (1043) with QueryKilled (1150).
                with tc.assertRaisesRegex(
                    Exception, r"\[(?:1043|1150)\]Query canceled by KILL"
                ):
                    next(rows)
            finally:
                other.close()
        finally:
            rows.close()
    finally:
        target.close()


@then("Query should not timeout")
def _(context):
    if not (DRIVER_VERSION > (0, 30, 3) and DB_VERSION >= (1, 2, 709)):
        context.scenario.skip("Heartbeat unsupported by driver or server")
        return

    separator = "&" if "?" in context.dsn else "?"
    dsn = f"{context.dsn}{separator}wait_time_secs=3&max_rows_per_page=10000&max_rows_in_buffer=20000"
    client = databend_driver.BlockingDatabendClient(dsn)

    N = 10000
    conn = client.get_conn()
    # Allow for heartbeat scheduling and network latency, but expire before the 10s pause ends.
    conn.exec("set http_handler_result_timeout_secs=6")

    sql = "select * from numbers(300000)"
    rows = conn.query_iter(sql)
    for i in range(N):
        assert next(rows) is not None
    time.sleep(10)
    for i in range(N * 10):
        assert next(rows) is not None


@then("Drop result set should close it")
def _(context):
    if DRIVER_VERSION <= (0, 30, 3):
        context.scenario.skip("Result set cleanup unsupported by driver")
        return
    db_name = "drop_result_set_conn"
    dsn = "databend://root:@localhost:8000/?sslmode=disable"

    client = databend_driver.BlockingDatabendClient(dsn)
    n = (1 << 50) + 1
    conn = client.get_conn()
    conn.exec(f"create or replace database {db_name}")
    conn.exec(f"use {db_name}")
    sql = f"select * from numbers({n})"
    rows = conn.query_iter(sql)
    assert next(rows) is not None
    time.sleep(1)
    sql = f"select count(1) from system.processes where database ='{db_name}'"
    assert context.conn.query_row(sql)[0] == 1

    # cursor.close()
    del rows
    gc.collect()
    time.sleep(1)

    assert context.conn.query_row(sql)[0] == 0
