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

"""Type-check consumer code against the installed wheel, without a server."""

from typing import Any, assert_type

from databend_driver import (
    AsyncDatabendConnection,
    BlockingDatabendConnection,
    BlockingDatabendCursor,
    Error,
    Row,
    ServerStats,
)


def check_cursor(cursor: BlockingDatabendCursor) -> None:
    assert_type(
        cursor.description,
        list[
            tuple[str, str, int | None, int | None, int | None, int | None, bool | None]
        ]
        | None,
    )
    sql = "INSERT INTO test VALUES (?, ?, ?, ?, ?, ?, ?)"
    row = (1, 1, 1.0, "hello", "world", "2021-01-01", "2021-01-01 00:00:00")
    cursor.execute(sql, row)
    cursor.execute("SELECT ?", 1)
    cursor.execute("INSERT INTO test", values=row)
    batch = [row, row]
    assert_type(
        cursor.executemany(sql="INSERT INTO test", seq_of_parameters=batch), int | None
    )
    if cursor.stats is not None:
        assert_type(cursor.stats.spill_file_nums, int)


async def check_connections(
    conn: BlockingDatabendConnection, async_conn: AsyncDatabendConnection, error: Error
) -> None:
    assert_type(error.code, int | None)
    assert_type(error.query_id, str | None)
    row = conn.query_row("SELECT 1")
    assert_type(row, Row | None)
    if row is not None:
        assert_type(row.__dict__(), dict[str, Any])
    assert_type(await async_conn.query_row("SELECT 1"), Row | None)
    sql = "INSERT INTO test"
    assert_type(conn.stream_load(sql, [["1"]], method="stage"), ServerStats)
    assert_type(
        await async_conn.stream_load(sql, [["1"]], method="streaming"), ServerStats
    )
    conn.load_file(sql, fp="test.csv", format_options={"type": "CSV"}, copy_options={})
    await async_conn.load_file(sql, fp="test.csv", method=None)
