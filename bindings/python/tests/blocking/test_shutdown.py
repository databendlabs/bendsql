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

"""A blocking call in an exit hook that runs after the driver's, without a server."""

import atexit
import os
import sys


def call_driver():
    from databend_driver import BlockingDatabendClient, Error

    try:
        BlockingDatabendClient("databend-invalid://localhost").get_conn()
    except Error as err:
        # atexit ignores exceptions, including an AttributeError here: fail
        # the process instead.
        attributes = (getattr(err, "sqlstate", None), getattr(err, "attempts", None))
        if attributes != ("22023", 0):
            print(
                f"error attributes {attributes}: {err!r}", file=sys.stderr, flush=True
            )
            os._exit(1)
    else:
        print("expected the unsupported DSN scheme to fail", file=sys.stderr)
        os._exit(1)


def main():
    # The compat matrix runs these tests against published drivers. The
    # attributes first ship in the release after 0.34.3.
    driver_version = os.getenv("DRIVER_VERSION")
    if driver_version is not None and tuple(map(int, driver_version.split("."))) <= (
        0,
        34,
        3,
    ):
        print(f"Skipping: driver {driver_version} has no error attributes")
        return

    # atexit hooks run in reverse order: registered before the import, this
    # one runs after the driver's exit hook.
    atexit.register(call_driver)
    import databend_driver  # noqa: F401


if __name__ == "__main__":
    main()
