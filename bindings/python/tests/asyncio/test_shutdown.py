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

"""Exercise the asyncio bridge at interpreter shutdown, without a server."""

import atexit
import asyncio
import os
import sys
import threading
import time

shutdown_started = threading.Event()
delivery_returning = threading.Event()


def verify_delivery_drained():
    # atexit ignores exceptions. A subprocess must fail if the worker was
    # allowed to outlive the driver's shutdown hook (or the hook is missing).
    if not delivery_returning.is_set():
        print(
            "Interpreter exited before the async delivery was drained",
            file=sys.stderr,
            flush=True,
        )
        os._exit(1)


def main():
    # The compat matrix runs these tests against published drivers. The drain
    # hook first ships in the release after 0.34.3.
    driver_version = os.getenv("DRIVER_VERSION")
    if driver_version is not None and tuple(map(int, driver_version.split("."))) <= (
        0,
        34,
        3,
    ):
        print(f"Skipping: driver {driver_version} has no interpreter-exit drain")
        return

    atexit.register(verify_delivery_drained)
    from databend_driver import AsyncDatabendClient

    # atexit hooks run in reverse order. The driver's hook should run after
    # this signal and before verify_delivery_drained.
    atexit.register(shutdown_started.set)

    async def call_driver():
        loop = asyncio.get_running_loop()
        call_soon_threadsafe = loop.call_soon_threadsafe

        def hold_delivery(callback, *args, **kwargs):
            handle = call_soon_threadsafe(callback, *args, **kwargs)
            # Let the loop consume the result and exit before this worker
            # returns from call_soon_threadsafe.
            if shutdown_started.wait(10):
                time.sleep(0.1)
                delivery_returning.set()
            return handle

        loop.call_soon_threadsafe = hold_delivery
        try:
            await AsyncDatabendClient("databend-invalid://localhost").get_conn()
        except Exception as exc:
            if "Unsupported scheme" not in str(exc):
                raise
        else:
            raise AssertionError("expected the unsupported DSN scheme to fail")

    asyncio.run(call_driver())


if __name__ == "__main__":
    main()
