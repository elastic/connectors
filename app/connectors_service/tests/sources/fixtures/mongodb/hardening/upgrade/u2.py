#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scheduled full sync on the upgraded connector, and what the upgrade changed on the connector document."""

import json

import harness as h
import u1


def main():
    state = u1.load_state()["plain"]
    conn = u1.conn_of("plain")
    now = u1.raw_connector(conn)
    old = state["connector"]
    changed = {
        k: (old.get(k), now.get(k))
        for k in old
        if old.get(k) != now.get(k) and k not in ("last_synced", "sync_cursor")
    }
    h.log(json.dumps(changed, default=str)[:1500])
    service = u1.new_service("sched", [conn.id]).start(truncate_log=True)
    try:
        before = {j["id"] for j in conn.jobs("full")}
        h.es.update(
            index=".elastic-connectors",
            id=conn.id,
            doc={"scheduling": {"full": {"enabled": True, "interval": "0 * * * * ?"}}},
            refresh=True,
        )
        conn.coll.insert_one({"_id": "sku-new", "k": "snew", "v": 0})
        conn.coll.delete_one({"_id": "sku-0"})
        job = h.wait_for(
            "a scheduled full sync",
            lambda: [
                j
                for j in conn.jobs("full")
                if j["id"] not in before and j["status"] in ("completed", "error")
            ],
            240,
            interval=2,
        )[0]
        h.es.update(
            index=".elastic-connectors",
            id=conn.id,
            doc={"scheduling": {"full": {"enabled": False}}},
            refresh=True,
        )
        diff = h.check(conn)
        h.record(
            "up.scheduled_full_sync",
            job["status"] == "completed"
            and job["trigger_method"] == "scheduled"
            and diff.ok,
            job=job["status"],
            trigger=job["trigger_method"],
            diff=diff.summary(),
            deleted=job.get("deleted_document_count"),
            connector_fields_changed_by_upgrade=sorted(changed),
            sync_cursor_keys=sorted(
                (u1.raw_connector(conn).get("sync_cursor") or {}).keys()
            ),
        )
    finally:
        h.es.update(
            index=".elastic-connectors",
            id=conn.id,
            doc={"scheduling": {"full": {"enabled": False}}},
            refresh=True,
        )
        service.stop()


main()
