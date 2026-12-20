#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Runs the connector service with a clock that is PGH_CLOCK_OFFSET seconds ahead of the host, or behind it when negative."""

import os
import sys
from datetime import datetime, timedelta, timezone

from freezegun import freeze_time

offset = float(os.environ["PGH_CLOCK_OFFSET"])
freeze_time(datetime.now(timezone.utc) + timedelta(seconds=offset), tick=True).start()

from connectors.service_cli import main  # noqa: E402

if __name__ == "__main__":
    print(  # noqa: T201
        f"clock of this service: {datetime.now(timezone.utc).isoformat()} ({offset:+.0f} s)",
        flush=True,
    )
    sys.exit(main())
