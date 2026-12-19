#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 18: the lease of the streaming job with a service whose clock is wrong.

python s18.py [offset seconds] [takeover seconds]

Two services on one connector, one of them with a clock that is `offset` seconds ahead and then
behind. Needs an Elasticsearch with the streaming job endpoints, which sets the end of the lease
and says whether it has passed. While the owner reports, the other service must not take the job,
and after the owner is killed it must take it when the lease ends by the clock of Elasticsearch.
"""

import asyncio
import sys
import time
from datetime import datetime, timezone

from f import Rig
from h import Service, check, log, run, section, wait_for

OFFSET = int(sys.argv[1]) if len(sys.argv) > 1 else 300
TAKEOVER = int(sys.argv[2]) if len(sys.argv) > 2 else 30
SETTINGS = f"  streaming_takeover_timeout: {TAKEOVER}\n"
# The owner renews the lease with every report, and the other service polls every 2 seconds.
EARLY, LATE = 8, 15


def parse(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


async def round_(rig, label, owner_offset, other_offset):
    section(
        f"{label}: owner {owner_offset:+d} s, other service {other_offset:+d} s, takeover {TAKEOVER} s"
    )
    connector = rig.connector

    def service(name, offset):
        env = {"PGH_CLOCK_OFFSET": str(offset)} if offset else None
        return Service(
            f"{rig.service.name}-{name}", [rig.cid], service_extra=SETTINGS, env=env
        )

    owner = service(f"{label}-owner", owner_offset).start()

    async def _running():
        doc = await connector.streaming_job()
        return doc if doc and doc["status"] == "in_progress" else None

    doc = await wait_for("the owner to stream", _running, 180)
    other = service(f"{label}-other", other_offset).start()
    stop = rig.writers(2, pause=0.1)
    try:
        watched = 2 * TAKEOVER + 20
        await asyncio.sleep(watched)
        current = await connector.streaming_job()
        check(
            current["worker_id"] == doc["worker_id"]
            and current["write_epoch"] == doc["write_epoch"],
            f"{label}: the owner kept the job for {watched} s next to a service whose clock is off "
            f"(worker {current['worker_id'][:8]}, epoch {current['write_epoch']})",
        )
        check(
            not other.grep("Taking over a streaming sync"),
            f"{label}: the other service did not try to take the job while the owner reported",
        )
        since = other.log_size()
        before = await connector.streaming_job()
        killed, killed_at = time.monotonic(), datetime.now(timezone.utc)
        owner.kill()

        async def _taken():
            job = await connector.streaming_job()
            return (
                job
                if job["status"] == "in_progress"
                and job["worker_id"] != before["worker_id"]
                else None
            )

        taken = await wait_for("the other service to take over", _taken, OFFSET + 180)
        took = time.monotonic() - killed
        lease_left = (parse(before["lease_expires_at"]) - killed_at).total_seconds()
        check(
            lease_left - EARLY <= took <= TAKEOVER + LATE,
            f"{label}: the other service took over {took:.1f} s after the kill, the lease had {lease_left:.1f} s left by the clock of Elasticsearch "
            f"(a takeover by the clock of the service would be about {max(lease_left - other_offset + owner_offset, 0):.0f} s)",
        )
        check(
            taken["write_epoch"] > before["write_epoch"],
            f"{label}: the takeover has a higher write epoch ({before['write_epoch']} -> {taken['write_epoch']})",
        )
        attempts = len(other.grep("Taking over a streaming sync", since))
        refused = len(other.grep("Another worker holds the streaming sync", since))
        log(f"{label}: 'Taking over' logged {attempts} times, refused {refused} times")
        check(refused == 0, f"{label}: no claim was sent before the lease ended")
    finally:
        await stop()
    await rig.clean(f"{label}: after the takeover", timeout=300)
    await connector.one_streaming_job(label)
    other.stop()
    await asyncio.sleep(3)


async def main():
    rig = Rig("skew", service_extra=SETTINGS)
    await rig.start()
    try:
        await rig.first_sync()
        # The services of the rounds replace the one of the rig.
        rig.service.stop()
        await asyncio.sleep(3)
        await round_(rig, "ahead", 0, OFFSET)
        await round_(rig, "behind", 0, -OFFSET)
        await round_(rig, "owner-ahead", OFFSET, 0)
        await round_(rig, "owner-behind", -OFFSET, 0)
        rig.check_monitor("clock skew")
    finally:
        await rig.stop()


if __name__ == "__main__":
    asyncio.run(run(main))
