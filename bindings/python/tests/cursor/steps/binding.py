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

from behave import given, when, then

os.environ["DATABEND_DRIVER_HEARTBEAT_INTERVAL_SECONDS"] = "1"
os.environ.setdefault(
    "RUST_LOG",
    "warn",
)
os.environ.setdefault("RUST_BACKTRACE", "1")
import databend_driver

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
    context.client = client
    context.dsn = dsn
    context.cursor = client.cursor()


@when("Create a test table")
def _(context):
    context.cursor.execute("DROP TABLE IF EXISTS test")
    context.cursor.execute(
        """
        CREATE TABLE test (
            i64 Int64,
            u64 UInt64,
            f64 Float64,
            s   String,
            s2  String,
            d   Date,
            t   DateTime,
            v   Variant
        )
        """
    )


@then("Select params binding")
def _(context):
    context.cursor.execute("SELECT ?, ?, ?, ?, ?", (3, False, 4, "55", None))
    row = context.cursor.fetchone()
    assert row.values() == (3, False, 4, "55", None), f"output: {row.values()}"

    # Test with named parameters
    context.cursor.execute(
        "SELECT :a, :b, :c, :d, :e",
        {"a": 3, "b": False, "c": 4, "d": "55", "e": None},
    )
    row = context.cursor.fetchone()
    assert row.values() == (3, False, 4, "55", None), f"output: {row.values()}"

    context.cursor.execute("SELECT ?", 4)
    row = context.cursor.fetchone()
    assert row.values() == (4,), f"output: {row.values()}"

    # Test with positional parameters again
    context.cursor.execute("SELECT ?, ?, ?, ?, ?", (3, False, 4, "55", None))
    row = context.cursor.fetchone()
    assert row.values() == (3, False, 4, "55", None), f"output: {row.values()}"


@then("Select string {input} should be equal to {output}")
def _(context, input, output):
    context.cursor.execute(f"SELECT '{input}'")
    row = context.cursor.fetchone()

    # getitem
    assert output == row[0], f"output: {output}"

    # iter
    val = next(row)
    assert val == output, f"val: {val}"


@then("Select types should be expected native types")
def _(context):
    # Binary
    context.cursor.execute("select to_binary('xyz')")
    row = context.cursor.fetchone()
    expected = (b"xyz",)
    assert row.values() == expected, f"Binary: {row.values()}"

    # Interval
    context.cursor.execute("select to_interval('1 days')")
    row = context.cursor.fetchone()
    expected = (timedelta(1),)
    assert row.values() == expected, f"Interval: {row.values()}"

    # Decimal
    context.cursor.execute("SELECT 15.7563::Decimal(8,4), 2.0+3.0")
    row = context.cursor.fetchone()
    expected = (Decimal("15.7563"), Decimal("5.0"))
    assert row.values() == expected, f"Decimal: {row.values()}"

    # Array
    context.cursor.execute("select [10::Decimal(15,2), 1.1+2.3]")
    row = context.cursor.fetchone()
    expected = ([Decimal("10.00"), Decimal("3.40")],)
    assert row.values() == expected, f"Array: {row.values()}"

    if DRIVER_VERSION >= (0, 33, 1):  # quote change to `"`
        # Map
        context.cursor.execute("select {'xx':to_date('2020-01-01')}")
        row = context.cursor.fetchone()
        expected = ({"xx": date(2020, 1, 1)},)
        assert row.values() == expected, f"Map: {row.values()}"

        # Tuple
        context.cursor.execute(
            "select (10, '20', to_datetime('2024-04-16 12:34:56.789'))"
        )
        row = context.cursor.fetchone()
        expected = (
            (
                10,
                "20",
                datetime(2024, 4, 16, 12, 34, 56, 789000, tzinfo=default_tzinfo),
            ),
        )
        assert row.values() == expected, f"Tuple: {row.values()}"

    if DRIVER_VERSION > (0, 33, 7) and DB_VERSION > (1, 2, 894):
        context.cursor.execute("SELECT st_point(60,37)")
        row = context.cursor.fetchone()
        assert row.values()[0] == POINT_GEOJSON, f"geography: {row.values()}"

        context.cursor.execute(
            "settings(geometry_output_format='WKT') SELECT st_point(60,37)"
        )
        row = context.cursor.fetchone()
        assert row.values()[0] == POINT_WKT, f"geography: {row.values()}"

        context.cursor.execute(
            "settings(geometry_output_format='WKB') SELECT st_point(60,37)"
        )
        row = context.cursor.fetchone()
        assert row.values()[0] == POINT_WKB, f"geography: {row.values()}"


@then("Select numbers should iterate all rows")
def _(context):
    context.cursor.execute("SELECT number FROM numbers(5)")

    rows = context.cursor.fetchmany(3)
    ret = [row[0] for row in rows]
    expected = [0, 1, 2]
    assert ret == expected, f"ret: {ret}"

    rows = context.cursor.fetchmany(3)
    ret = [row[0] for row in rows]
    expected = [3, 4]
    assert ret == expected, f"ret: {ret}"


@then("Insert and Select should be equal")
def _(context):
    if DRIVER_VERSION <= (0, 30, 3):
        context.scenario.skip("Cursor insert unsupported by driver")
        return
    context.cursor.execute(
        r"""
        INSERT INTO test VALUES
            (-1, 1, 1.0, '\'', NULL, '2011-03-06', '2011-03-06 06:20:00', {'a': 1}),
            (-2, 2, 2.0, '"', '', '2012-05-31', '2012-05-31 11:20:00', {'a': 2}),
            (-3, 3, 3.0, '\\', 'NULL', '2016-04-04', '2016-04-04 11:30:00', {'a': 3})
        """
    )
    if DRIVER_VERSION > (0, 34, 2):
        assert context.cursor.rowcount == 3
        assert context.cursor.stats.write_rows == 3
    expected = [
        (
            -1,
            1,
            1.0,
            "'",
            None,
            date(2011, 3, 6),
            datetime(2011, 3, 6, 6, 20, tzinfo=default_tzinfo),
            '{"a":1}',
        ),
        (
            -2,
            2,
            2.0,
            '"',
            "",
            date(2012, 5, 31),
            datetime(2012, 5, 31, 11, 20, tzinfo=default_tzinfo),
            '{"a":2}',
        ),
        (
            -3,
            3,
            3.0,
            "\\",
            "NULL",
            date(2016, 4, 4),
            datetime(2016, 4, 4, 11, 30, tzinfo=default_tzinfo),
            '{"a":3}',
        ),
    ]

    # fetchall
    context.cursor.execute("SELECT * FROM test")
    if DRIVER_VERSION > (0, 34, 2):
        assert context.cursor.rowcount == -1
        assert context.cursor.stats.write_rows == 0

    rows = context.cursor.fetchall()
    ret = [row.values() for row in rows]
    assert ret == expected, f"ret: {ret}"

    if DRIVER_VERSION > (0, 34, 2):
        assert context.cursor.rowcount == -1

    desc = context.cursor.description
    assert desc is not None

    # fetchmany
    context.cursor.execute("SELECT * FROM test")
    rows = context.cursor.fetchmany(3)
    ret = [row.values() for row in rows]
    assert ret == expected, f"ret: {ret}"

    # iter
    context.cursor.execute("SELECT * FROM test")
    ret = [row.values() for row in context.cursor]
    assert ret == expected, f"ret: {ret}"

    if DRIVER_VERSION > (0, 34, 2):
        context.cursor.execute("UPDATE test SET s = s")
        assert context.cursor.rowcount == 3
        assert context.cursor.stats.write_rows == 3

        context.cursor.execute("UPDATE test SET s = s WHERE false")
        assert context.cursor.rowcount == 0
        assert context.cursor.stats.write_rows == 0

        context.cursor.execute(
            r"""
            REPLACE INTO test ON (i64) VALUES
                (-1, 1, 1.0, 'replaced', NULL, '2011-03-06', '2011-03-06 06:20:00', {'a': 1})
            """
        )
        assert context.cursor.rowcount == 1
        assert context.cursor.stats.write_rows == 1


@then("Stream load and Select should be equal")
def _(context):
    # Skip dictionary parameters for old driver versions that don't support them
    values = []
    if DRIVER_VERSION <= (0, 30, 3):
        context.scenario.skip("Dictionary parameters unsupported by driver")
        return
    else:
        # For new versions, use actual dict objects
        values = [
            [-1, 1, 1.0, "'", None, "2011-03-06", "2011-03-06T06:20:00Z", {"a": 1}],
            (-2, "2", 2.0, '"', "", "2012-05-31", "2012-05-31T11:20:00Z", {"a": 2}),
            [
                "-3",
                3,
                3.0,
                "\\",
                "NULL",
                "2016-04-04",
                "2016-04-04T11:30:00Z",
                {"a": 3},
            ],
        ]
    if DRIVER_VERSION >= (0, 35, 0):
        values[0][5] = date(2011, 3, 6)
        values[0][6] = datetime(
            2011, 3, 6, 11, 50, tzinfo=timezone(timedelta(hours=5, minutes=30))
        )
    count = context.cursor.executemany("INSERT INTO test VALUES", values)
    assert count == 3, f"count: {count}"
    if DRIVER_VERSION > (0, 34, 2):
        assert context.cursor.rowcount == 3
        assert context.cursor.stats.write_rows == 3

    context.cursor.execute("SELECT * FROM test")
    rows = context.cursor.fetchall()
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
            '{"a":1}',
        ),
        (
            -2,
            2,
            2.0,
            '"',
            None,
            date(2012, 5, 31),
            datetime(2012, 5, 31, 11, 20, tzinfo=default_tzinfo),
            '{"a":2}',
        ),
        (
            -3,
            3,
            3.0,
            "\\",
            "NULL",
            date(2016, 4, 4),
            datetime(2016, 4, 4, 11, 30, tzinfo=default_tzinfo),
            '{"a":3}',
        ),
    ]
    assert ret == expected, f"ret: {ret}"

    if DRIVER_VERSION >= (0, 35, 0):
        # CSV loading keeps Decimal digits too.
        exact = [Decimal("12345678901234567.890123456789"), Decimal("-1E-20")]
        context.cursor.execute(
            "CREATE OR REPLACE TABLE cursor_decimal_params (d DECIMAL(38, 20))"
        )
        try:
            context.cursor.executemany(
                "INSERT INTO cursor_decimal_params VALUES", [[d] for d in exact]
            )
            context.cursor.execute(
                "SELECT d FROM cursor_decimal_params ORDER BY d DESC"
            )
            got = [row.values()[0] for row in context.cursor.fetchall()]
            assert got == exact, f"Decimal executemany: {got}"

            # Integer subclasses load their value, not their display text.
            ints = [IntId.MAX, IntId.LARGE, MaskedInt(-(2**70)), MaskedInt(5)]
            context.cursor.execute(
                "CREATE OR REPLACE TABLE cursor_decimal_params (d DECIMAL(38, 0))"
            )
            context.cursor.executemany(
                "INSERT INTO cursor_decimal_params VALUES", [[n] for n in ints]
            )
            context.cursor.execute(
                "SELECT d FROM cursor_decimal_params ORDER BY d DESC"
            )
            got = [row.values()[0] for row in context.cursor.fetchall()]
            want = sorted((Decimal(int(n)) for n in ints), reverse=True)
            assert got == want, f"int executemany: {got}"
        finally:
            context.cursor.execute("DROP TABLE IF EXISTS cursor_decimal_params")


@then("Temp table is cleaned up when conn is dropped")
def _(context):
    test_temp_table(context, 1)
    if DRIVER_VERSION > (0, 30, 3):
        test_temp_table(context, 0)


def test_temp_table(context, by_close):
    cursor = context.client.cursor()
    db_name = f"temp_table_cursor_{by_close}_{NOW}"
    cursor.execute(f"create or replace database {db_name}")
    cursor.execute(f"use {db_name}")
    for i in range(10):
        cursor.execute(f"create or replace temp table temp_{i}(a int)")
        cursor.execute(f"INSERT INTO temp_{i} VALUES (1),({i})")
        cursor.execute(f"SELECT * FROM temp_{i}")
        rows = cursor.fetchall()
        ret = [row.values() for row in rows]
        expected = [(1,), (i,)]
        assert ret == expected, f"ret: {ret}"

    cursor.execute("DROP TABLE temp_1")

    # use cursor which is stickied to the node
    sql = f"SELECT COUNT(*) FROM system.temporary_tables where database = '{db_name}'"
    cursor.execute(sql)
    rows = cursor.fetchall()
    temp_table_count = list(rows)[0].values()[0]
    assert temp_table_count == 9, f"temp_table_count before close = {temp_table_count}"

    if by_close:
        cursor.close()
    else:
        del cursor
        gc.collect()
        time.sleep(1)

    # check 3 nodes behind nginx
    for _ in range(3):
        context.cursor.execute(sql)
        rows = context.cursor.fetchall()
        temp_table_count = list(rows)[0].values()[0]
        assert temp_table_count == 0, (
            f"temp_table_count after close = {temp_table_count}, by_close={by_close}"
        )


@then("Load file with Stage and Select should be equal")
@then("Load file with Streaming and Select should be equal")
@then("last_query_id should return query ID after execution")
@then("killQuery should return error for non-existent query ID")
@then("killQuery from another connection should cancel the query")
def _(context):
    context.scenario.skip("Connection-only API, not available on a cursor")


@then("SQL error should report code, SQLSTATE and query ID")
def _(context):
    if DRIVER_VERSION < (0, 35, 0):
        context.scenario.skip("Error attributes require driver >= 0.35.0")
        return
    try:
        context.cursor.execute("SELECT * FROM missing_table_for_error_attributes")
    except databend_driver.ProgrammingError as err:
        assert err.code == 1025, err
        assert err.sqlstate == "42P01", err
        assert err.query_id, err
        assert err.attempts == 1, err
    else:
        raise AssertionError("expected an unknown table error")


@then("Query should not timeout")
def _(context):
    if not (DRIVER_VERSION > (0, 30, 3) and DB_VERSION >= (1, 2, 709)):
        context.scenario.skip("Heartbeat unsupported by driver or server")
        return

    separator = "&" if "?" in context.dsn else "?"
    dsn = f"{context.dsn}{separator}wait_time_secs=3&max_rows_per_page=10000&max_rows_in_buffer=20000"
    client = databend_driver.BlockingDatabendClient(dsn)

    N = 10000
    cursor = client.cursor()
    # Allow for heartbeat scheduling and network latency, but expire before the 10s pause ends.
    cursor.execute("set http_handler_result_timeout_secs=6")

    sql = "select * from numbers(300000)"
    cursor.execute(sql)
    batch = cursor.fetchmany(N)
    assert len(batch) == N
    time.sleep(10)
    for i in range(3):
        batch = cursor.fetchmany(N)
        assert len(batch) == N


@then("Drop result set should close it")
def _(context):
    if DRIVER_VERSION <= (0, 30, 3):
        context.scenario.skip("Result set cleanup unsupported by driver")
        return
    db_name = "drop_result_set_cursor"
    n = (1 << 50) + 1
    sql = f"select * from numbers({n})"
    cursor = context.client.cursor()
    cursor.execute(f"create or replace database {db_name}")
    cursor.execute(f"use {db_name}")
    cursor.execute(sql)
    n = (1 << 50) + 2
    sql = f"select * from numbers({n})"
    cursor.execute(sql)
    time.sleep(1)
    sql = f"select count(1) from system.processes where database ='{db_name}'"
    context.cursor.execute(sql)
    assert context.cursor.fetchone()[0] == 1

    # cursor.close()
    del cursor
    gc.collect()
    time.sleep(1)

    context.cursor.execute(sql)
    n = context.cursor.fetchone()[0]
    assert n == 0, n
