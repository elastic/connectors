#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Can a natural-order read be resumed by record id? python m3_recordid.py <url>"""

import sys

from pymongo import MongoClient

c = MongoClient(sys.argv[1])
db = c["m3"]
coll = db["c"]
coll.drop()
coll.insert_many([{"_id": f"k{i:05d}", "n": i} for i in range(5000)])
print("version", c.server_info()["version"])
first = list(coll.find(hint=[("$natural", 1)], show_record_id=True, limit=3))
print("showRecordId:", [(d["_id"], d["$recordId"]) for d in first])
rid = first[-1]["$recordId"]
for label, cmd in (
    (
        "min $recordId",
        {
            "find": "c",
            "hint": {"$natural": 1},
            "min": {"$recordId": rid},
            "limit": 2,
            "showRecordId": True,
        },
    ),
    (
        "filter $recordId",
        {
            "find": "c",
            "hint": {"$natural": 1},
            "filter": {"$recordId": {"$gt": rid}},
            "limit": 2,
            "showRecordId": True,
        },
    ),
    (
        "$_requestResumeToken",
        {
            "find": "c",
            "hint": {"$natural": 1},
            "batchSize": 2,
            "$_requestResumeToken": True,
        },
    ),
):
    try:
        r = db.command(cmd)
        cur = r["cursor"]
        print(
            label,
            "-> OK",
            [(d.get("_id"), d.get("$recordId")) for d in cur["firstBatch"]],
            "token",
            cur.get("postBatchResumeToken"),
            "cursor",
            cur["id"],
        )
        if cur["id"]:
            db.command({"killCursors": "c", "cursors": [cur["id"]]})
        if label.startswith("$_request") and cur.get("postBatchResumeToken"):
            tok = cur["postBatchResumeToken"]
            r2 = db.command(
                {
                    "find": "c",
                    "hint": {"$natural": 1},
                    "batchSize": 2,
                    "$_requestResumeToken": True,
                    "$_resumeAfter": tok,
                }
            )
            print(
                "$_resumeAfter -> OK",
                [d["_id"] for d in r2["cursor"]["firstBatch"]],
                r2["cursor"].get("postBatchResumeToken"),
            )
            if r2["cursor"]["id"]:
                db.command({"killCursors": "c", "cursors": [r2["cursor"]["id"]]})
            # the record the token names is deleted
            coll.delete_one({"_id": "k00001"})
            try:
                r3 = db.command(
                    {
                        "find": "c",
                        "hint": {"$natural": 1},
                        "batchSize": 2,
                        "$_requestResumeToken": True,
                        "$_resumeAfter": tok,
                    }
                )
                print(
                    "$_resumeAfter a deleted record -> OK",
                    [d["_id"] for d in r3["cursor"]["firstBatch"]],
                )
            except Exception as e:
                print("$_resumeAfter a deleted record -> ERROR", str(e)[:200])
    except Exception as e:
        print(label, "-> ERROR", str(e)[:220])
