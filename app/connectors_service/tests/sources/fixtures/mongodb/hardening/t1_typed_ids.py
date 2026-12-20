#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""The setting `typed_document_ids`: off for connectors of the released code, on for new ones, and both directions of changing it.

    python t1_typed_ids.py [old] [keep] [refuse] [new] [long] [off] [again] [on] [onkill] [--n 300] [--docs 20000] [--delay 0.5]

old      the released code (MDBH_OLD_DIR) syncs three collections
keep     the service of this checkout on such a connector: the setting is off, two full syncs keep the released ids
refuse   streaming on it is refused and leaves the index alone
new      a new connector gets the setting on, full sync and streaming on ids of mixed types
long     ids over 512 bytes under streaming, on the connector of `new`
off      the setting turned off while that connector streams, then a full sync
again    the setting turned on again
on       the setting turned on for a connector with data of the released code, the full sync polled every 0.5 s
onkill   the same with the service killed twice during the read

Without arguments every step runs in this order. The MongoDB container is removed after the last step, `onkill`, unless
`--keep` is given. `--n` sizes the collection of `new`, `--docs` the ones of `on` and `onkill`,
`--delay` is the pause per chunk that `on` and `onkill` slow the read with.
"""

import datetime as dt
import hashlib
import json
import os
import subprocess
import sys
import time
import uuid

import harness as h
from bson import Binary, Decimal128, Int64, MaxKey, MinKey, ObjectId, Timestamp
from released_ids import ReleasedDiff, typed_id

OLD_DIR = os.environ.get("MDBH_OLD_DIR")
PORT = h.port(41)
MONGO = f"{h.PREFIX}-t1-mongo"
STATE = os.path.join(h.WORK, "run", "t1_state.json")
STEPS = ("old", "keep", "refuse", "new", "long", "off", "again", "on", "onkill")
TYPED = "typed_document_ids"
LABEL = "Document ids with the BSON type"
SLOW = {"chunk_size": 100, "max_concurrency": 1}
TYPED_ID = typed_id(h.expected_id)
LONG = "x" * 513
LONG_MD5 = hashlib.md5(LONG.encode()).hexdigest()  # noqa: S324
LONG_TYPED = "hash:" + hashlib.sha256(LONG.encode()).hexdigest()
TWO_BYTE = "é" * 257


def arg(name, default, kind=int):
    return kind(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


class OldService(h.Service):
    """`elastic-ingest` of the released code in its own virtual environment."""

    def start(self, truncate_log=False):
        if not OLD_DIR:
            msg = "MDBH_OLD_DIR has to name app/connectors_service of a checkout of the released code, with its .venv"
            raise SystemExit(msg)
        self.log_file = open(self.log_path, "w" if truncate_log else "a")
        self.process = subprocess.Popen(
            [os.path.join(OLD_DIR, ".venv/bin/elastic-ingest"), "-c", self.config],
            stdout=self.log_file,
            stderr=subprocess.STDOUT,
            cwd=OLD_DIR,
            env={**os.environ, "ALLOW_ES_VERSION_MISMATCH": "true"},
        )
        return self


def new_service(name, ids, **kwargs):
    return h.Service(
        f"t1-{name}", ids, env={"ALLOW_ES_VERSION_MISMATCH": "true"}, **kwargs
    )


def topology():
    t = h.Topology(
        MONGO,
        f"mongodb://localhost:{PORT}/?directConnection=true",
        [MONGO],
        direct=True,
    )
    t.port = PORT
    t.connect()
    return t


def conn_of(name, t=None):
    return h.Conn(f"{h.PREFIX}-t1-{name}", t or topology(), "t1", name)


def load_state():
    with open(STATE) as f:
        return json.load(f)


# ---------------------------------------------------------------- data

SHAPES = [
    ("oid", ObjectId("65f0c0ffee0000000000abcd")), ("hex24", "65f0c0ffee0000000000abcd"), ("plain", "order-17"),
    ("plain_digits", "123"), ("prefixed_int", "int:1"), ("prefixed_string", "string:x"), ("prefixed_date", "date:1577836800000"),
    ("int", 1), ("int7", 7), ("str7", "7"), ("long", Int64(2**40)), ("double", 1.5), ("double_whole", 3.0),
    ("date", dt.datetime(2020, 1, 1)), ("date_text", "2020-01-01T00:00:00"), ("date_ms", dt.datetime(2021, 3, 4, 5, 6, 7, 123000)),
    ("uuid", Binary.from_uuid(uuid.UUID("12345678-1234-5678-1234-567812345678"))), ("uuid_text", "12345678-1234-5678-1234-567812345678"),
    ("bin0", Binary(b"abc", 0)), ("bin128", Binary(b"xyz", 128)), ("object", {"tenant": 7, "key": "k1"}),
    ("object_date", {"at": dt.datetime(2021, 5, 5)}), ("decimal", Decimal128("2.50")), ("timestamp", Timestamp(5, 1)),
    ("true", True), ("minkey", MinKey()), ("maxkey", MaxKey()), ("long_string", LONG), ("long_md5", LONG_MD5),
    ("zero", 0), ("false", False), ("null", None), ("empty", ""),
]  # fmt: skip


def seed_shapes(coll, count):
    coll.drop()
    coll.insert_many([{"_id": i, "k": k, "v": 0} for k, i in SHAPES])
    coll.insert_many([{"_id": ObjectId(), "k": f"o{n}", "v": 0} for n in range(count)])
    coll.insert_many([{"_id": f"s-{n}", "k": f"s{n}", "v": 0} for n in range(count)])


def seed_switch(coll, count):
    """Numbers and dates, whose ids change with the setting, ObjectIds, which keep theirs, and one string that reads like a typed id."""
    coll.drop()
    for start in range(0, count, 5000):
        coll.insert_many(
            [
                {"_id": n, "k": f"i{n}", "v": 0, "pad": "x" * 200}
                for n in range(start + 1, min(start + 5000, count) + 1)
            ]
        )
    coll.insert_many(
        [{"_id": ObjectId(), "k": f"o{n}", "v": 0} for n in range(count // 15)]
    )
    coll.insert_many(
        [
            {
                "_id": dt.datetime(2020, 1, 1) + dt.timedelta(seconds=n),
                "k": f"d{n}",
                "v": 0,
            }
            for n in range(count // 20)
        ]
    )
    coll.insert_one({"_id": "int:1", "k": "s_int1", "v": 0})


def seed_mixed(coll, n):
    """Numbers next to the strings of their digits and next to strings that read like their typed ids, and the other id types."""
    coll.drop()
    part = max(n // 10, 6)
    docs = [{"_id": j, "k": f"i{j}", "v": 0} for j in range(1, n + 1)]
    docs += [{"_id": str(j), "k": f"s{j}", "v": 0} for j in range(1, n + 1)]
    docs += [{"_id": f"int:{j}", "k": f"p{j}", "v": 0} for j in range(1, n // 3 + 1)]
    docs += [{"_id": j + 0.5, "k": f"f{j}", "v": 0} for j in range(1, part + 1)]
    docs += [{"_id": ObjectId(), "k": f"o{j}", "v": 0} for j in range(n)]
    docs += [
        {"_id": dt.datetime(2020, 1, 1) + dt.timedelta(hours=j), "k": f"d{j}", "v": 0}
        for j in range(part)
    ]
    docs += [
        {"_id": Binary.from_uuid(uuid.UUID(int=j + 1)), "k": f"u{j}", "v": 0}
        for j in range(part)
    ]
    docs += [{"_id": {"tenant": j, "key": "k"}, "k": f"e{j}", "v": 0} for j in range(part)]  # fmt: skip
    docs += [
        {"_id": i, "k": k, "v": 0}
        for k, i in (
            ("null", None), ("false", False), ("true", True), ("zero", 0), ("empty", ""), ("long", Int64(2**40)),
            ("decimal", Decimal128("0.25")), ("timestamp", Timestamp(5, 1)), ("bin0", Binary(b"abc", 0)),
            ("hex24", "65f0c0ffee0000000000abcd"), ("oid", ObjectId("65f0c0ffee0000000000abcd")),
            ("date_text", "2020-01-01T00:00:00"), ("minkey", MinKey()), ("maxkey", MaxKey()),
        )
    ]  # fmt: skip
    coll.insert_many(docs)


# ---------------------------------------------------------------- index and job helpers


def index_meta(index):
    """id -> (version, seq_no, source), to see what was written."""
    out = {}
    if not h.es.indices.exists(index=index):
        return out
    h.es.indices.refresh(index=index)
    pit = h.es.open_point_in_time(index=index, keep_alive="2m")["id"]
    search_after = None
    try:
        while True:
            page = h.es.search(
                pit={"id": pit, "keep_alive": "2m"},
                size=5000,
                sort=["_shard_doc"],
                search_after=search_after,
                version=True,
                seq_no_primary_term=True,
            )["hits"]["hits"]
            if not page:
                break
            for hit in page:
                out[hit["_id"]] = (hit["_version"], hit["_seq_no"], hit["_source"])
            search_after = page[-1]["sort"]
    finally:
        h.es.close_point_in_time(id=pit)
    return out


def index_by_k(index):
    """k -> ids of the index documents with that `k`."""
    by_k = {}
    for doc_id, (_, _, source) in index_meta(index).items():
        by_k.setdefault(source.get("k"), []).append(doc_id)
    return by_k


def changes(before, after):
    """What differs between two results of `index_meta`."""
    return {
        "written": sorted(set(after) - set(before))[:5],
        "removed": sorted(set(before) - set(after))[:5],
        "rewritten": sorted(i for i in set(before) & set(after) if before[i] != after[i])[:5],
    }  # fmt: skip


def released_check(conn):
    """The index against the collection under released ids."""
    docs = list(conn.coll.find({}))
    index = {i: source for i, (_, _, source) in index_meta(conn.index).items()}
    return ReleasedDiff(docs, index)


def typed_check(conn, timeout=0, label=""):
    if timeout:
        return h.wait_converged(conn, timeout, id_of=TYPED_ID, label=label)
    return h.check(conn, id_of=TYPED_ID)


def typed_value(conn):
    doc = h.es.get(index=".elastic-connectors", id=conn.id)["_source"]
    return ((doc.get("configuration") or {}).get(TYPED) or {}).get("value")


def set_typed(conn, value):
    h.api("PUT", f"/_connector/{conn.id}/_configuration", {"values": {TYPED: value}})


def stored_states(conn):
    """The state every stream has in the cursor of the connector, which is where a full sync leaves a position."""
    return [s.get("state") for s in conn.position() or []]


def job_view(job):
    if job is None:
        return None
    return {
        "status": job.get("status"),
        "error": (job.get("error") or "")[:300] or None,
        "position": job.get("position"),
        "restart": {
            k: str(v)[:300]
            for k, v in (job.get("restart") or {}).items()
            if k in ("count", "last_error")
        },
        "streams": {
            name: {
                "snapshot": s.get("snapshot"),
                "status": s.get("status"),
                "error": (s.get("error") or "")[:200] or None,
            }
            for name, s in (job.get("streams") or {}).items()
        },
        "indexed": job.get("indexed_document_count"),
        "deleted": job.get("deleted_document_count"),
        "events": [
            f"{e.get('from')}->{e.get('to')}: {(e.get('reason') or '')[:160]}"
            for e in (job.get("events") or [])[-6:]
        ],
    }


def names_setting(job):
    """Where the streaming job names the setting as the reason it does not run."""
    if job is None:
        return {}
    texts = {
        "error": job.get("error"),
        "restart.last_error": (job.get("restart") or {}).get("last_error"),
        "events": " | ".join(e.get("reason") or "" for e in job.get("events") or []),
        "streams": " | ".join(
            str(s.get("error") or "") for s in (job.get("streams") or {}).values()
        ),
    }
    return {
        where: text[:300]
        for where, text in texts.items()
        if text and (LABEL in text or TYPED in text)
    }


def watch_streaming(conn, seconds, interval=1.0):
    """Polls the streaming job. Returns the statuses it had and by how much its counters of written documents grew."""
    statuses, written, last = [], 0, None
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        job = conn.streaming_job()
        status = job["status"] if job else None
        if not statuses or statuses[-1] != status:
            statuses.append(status)
        if job:
            count = (job.get("indexed_document_count") or 0) + (
                job.get("deleted_document_count") or 0
            )
            # The counters start again with every generation of the job.
            if last is not None and count > last:
                written += count - last
            last = count
        time.sleep(interval)
    return statuses, written


def wait_streaming(conn, timeout=180):
    try:
        h.wait_for(
            f"the streaming job of {conn.id} to run",
            lambda: (conn.streaming_job() or {}).get("status") == "in_progress",
            timeout,
        )
    except TimeoutError:
        return False
    return True


def exists(conn, doc_id):
    return bool(h.es.exists(index=conn.index, id=doc_id))


def k_of(conn, doc_id):
    hit = h.es.options(ignore_status=404).get(index=conn.index, id=doc_id)
    return hit["_source"].get("k") if hit.get("found") else None


# ---------------------------------------------------------------- released code


def old():
    h.docker_rm(MONGO)
    t = h.start_single(MONGO, PORT)
    docs = arg("--docs", 20000)
    conns = {name: conn_of(name, t) for name in ("zoo", "sw", "swk")}
    seed_shapes(conns["zoo"].coll, arg("--n", 300))
    seed_switch(conns["sw"].coll, docs)
    seed_switch(conns["swk"].coll, docs)
    for c in conns.values():
        c.reset()
    service = OldService(
        "t1-old",
        [c.id for c in conns.values()],
        service={"max_concurrent_content_syncs": 3},
    ).start(truncate_log=True)
    try:
        for c in conns.values():
            c.configure(wait=False)
        for c in conns.values():
            c.wait_connected()
        jobs = {name: c.create_job("full") for name, c in conns.items()}
        for name, c in conns.items():
            job = c.wait_job(jobs[name], ("completed", "error"), 900)
            assert job["status"] == "completed", (name, job.get("error"))
    finally:
        service.stop()
    state = {}
    for name, c in conns.items():
        diff = released_check(c)
        doc = h.es.get(index=".elastic-connectors", id=c.id)["_source"]
        state[name] = {
            "old_ids": index_by_k(c.index),
            "ids": sorted(index_meta(c.index)),
        }
        h.record(
            f"t1.old.{name}",
            diff.ok and TYPED not in doc["configuration"],
            oracle=diff.summary(),
            never_indexed=sorted(diff.never_indexed),
            shared_ids=diff.shared[:8],
            setting_in_configuration=TYPED in doc["configuration"],
            sync_cursor=doc.get("sync_cursor"),
        )
    with open(STATE, "w") as f:
        json.dump(state, f, default=str)


# ---------------------------------------------------------------- a connector of the released code


def keep():
    """The setting is added as off and two full syncs keep every released id. The job of the first one is from before the service started."""
    state = load_state()["zoo"]
    conn = conn_of("zoo")
    before = index_meta(conn.index)
    job_id = conn.create_job("full")
    had_setting = TYPED in conn.job(job_id)["connector"]["configuration"]
    service = new_service("keep", [conn.id]).start(truncate_log=True)
    try:
        started = time.monotonic()
        h.wait_for(
            "the setting on the connector",
            lambda: typed_value(conn) is not None,
            120,
            0.2,
        )
        value = typed_value(conn)
        h.record(
            "t1.keep.setting_is_off",
            value is False and conn.doc()["status"] == "connected",
            value=value,
            seconds=round(time.monotonic() - started, 1),
            status=conn.doc()["status"],
        )
        for attempt, name in enumerate(("first", "second")):
            if attempt:
                job_id = conn.create_job("full")
            job = conn.wait_job(job_id, ("completed", "error", "canceled"), 600)
            after = index_meta(conn.index)
            diff = released_check(conn)
            h.record(
                f"t1.keep.{name}_full_sync",
                job["status"] == "completed"
                and diff.ok
                and set(after) == set(before) == set(state["ids"])
                and not job.get("deleted_document_count")
                and not any(stored_states(conn))
                and typed_value(conn) is False,
                job=job["status"],
                error=(job.get("error") or "")[:200],
                job_created_without_the_setting=not had_setting
                if not attempt
                else None,
                oracle=diff.summary(),
                ids=(len(before), len(after)),
                **{k: v for k, v in changes(before, after).items() if k != "rewritten"},
                deleted=job.get("deleted_document_count"),
                stored_states=stored_states(conn),
                setting=typed_value(conn),
            )
        # The released code fails a sync on this id, so it is not in the collection the released code read.
        conn.coll.insert_one({"_id": {}, "k": "empty_object", "v": 0})
        job = conn.full_sync(expect=("completed", "error"))
        after = index_meta(conn.index)
        h.record(
            "t1.keep.empty_object_id",
            job["status"] == "completed" and set(after) == set(before),
            job=job["status"],
            error=(job.get("error") or "")[:300],
            **{k: v for k, v in changes(before, after).items() if k != "rewritten"},
        )
        conn.coll.delete_one({"_id": {}})
    finally:
        service.stop()


def refuse():
    """Streaming with the setting off: the job never applies a change and says why, with and without a selection."""
    conn = conn_of("zoo")
    coll = conn.coll
    service = new_service("refuse", [conn.id]).start(truncate_log=True)
    try:
        h.wait_for("the setting", lambda: typed_value(conn) is False, 120)
        for round_, name in enumerate(("flag", "selected")):
            before = index_meta(conn.index)
            if name == "selected":
                conn.select("streaming")
            conn.set_keep_alive(True)
            time.sleep(5)
            coll.update_one({"k": "int"}, {"$inc": {"v": 1}})
            coll.update_one({"k": "oid"}, {"$inc": {"v": 1}})
            coll.update_one({"k": "date"}, {"$inc": {"v": 1}})
            coll.insert_one({"_id": 4242 + round_, "k": f"inserted{round_}", "v": 0})
            coll.insert_one({"_id": f"new-{round_}", "k": f"new{round_}", "v": 0})
            coll.delete_one({"k": f"s{round_}"})
            coll.delete_one({"k": "int7" if round_ == 0 else "object"})
            statuses, written = watch_streaming(conn, 40)
            job = conn.streaming_job()
            after = index_meta(conn.index)
            said = names_setting(job)
            h.record(
                f"t1.refuse.{name}",
                after == before
                and "in_progress" not in statuses[-1:]
                and not written
                and (job or {}).get("position") is None
                and bool(said),
                index_unchanged=after == before,
                **changes(before, after),
                statuses=statuses,
                counted_as_written=written,
                names_the_setting_in=said,
                log=service.log_grep(LABEL, 2),
                job=job_view(job),
            )
            if name == "flag":
                conn.set_keep_alive(False)
                time.sleep(8)
        # A full sync while streaming is on and the stream is selected: released ids, no position, and still no stream.
        sync = conn.full_sync()
        statuses, written = watch_streaming(conn, 20)
        job = conn.streaming_job()
        diff = released_check(conn)
        h.record(
            "t1.refuse.full_sync_after",
            diff.ok
            and k_of(conn, "7") == "str7"
            and not any(stored_states(conn))
            and "in_progress" not in statuses
            and not written
            and (job or {}).get("position") is None,
            oracle=diff.summary(),
            id_7_holds=k_of(conn, "7"),
            deleted=sync.get("deleted_document_count"),
            stored_states=stored_states(conn),
            streaming_statuses=statuses,
            names_the_setting_in=names_setting(job),
            log=service.log_grep(LABEL, 2),
            job=job_view(job),
        )
        conn.set_keep_alive(False)
        h.es.update(
            index=".elastic-connectors",
            id=conn.id,
            doc={"selected_streams": None},
            refresh=True,
        )
        time.sleep(8)
    finally:
        conn.set_keep_alive(False)
        service.stop()


# ---------------------------------------------------------------- a new connector


def new():
    """A connector made with `PUT _connector` gets the setting on. Full sync under writes, then streaming, on ids of mixed types."""
    n = max(arg("--n", 300), 12)
    conn = conn_of("new")
    seed_mixed(conn.coll, n)
    conn.reset()
    service = new_service("new", [conn.id]).start(truncate_log=True)
    try:
        h.wait_for(
            "the configuration", lambda: conn.doc()["status"] == "needs_configuration", 300
        )  # fmt: skip
        field = h.es.get(index=".elastic-connectors", id=conn.id)["_source"][
            "configuration"
        ].get(TYPED)
        h.record(
            "t1.new.setting_is_on",
            bool(field) and field.get("value") is True,
            value=(field or {}).get("value"),
            properties=sorted(field or {}),
        )
        conn.configure(streaming=True)
        conn.select("streaming")
        writer = h.Writer(conn.coll, rate=100, seed=3)
        writer.start()
        job = conn.full_sync()
        streams = wait_streaming(conn)
        time.sleep(3)
        applied = writer.stop()
        diff = typed_check(conn, 120, "new full sync and streaming")
        start = ((conn.streaming_job() or {}).get("streams") or {}).get(conn.stream)
        state = ((start or {}).get("start_position") or {}).get("state") or {}
        h.record(
            "t1.new.full_sync_and_streaming",
            bool(diff and diff.ok) and streams and "resume_token" in state,
            job=job["status"],
            streaming=streams,
            oracle=diff and diff.summary(),
            start_position=sorted(state),
            applied=applied,
        )

        coll = conn.coll
        coll.delete_one({"_id": 1})
        coll.delete_one({"_id": "2"})
        coll.replace_one({"_id": 3}, {"k": "i3", "v": 30})
        coll.update_one({"_id": "3"}, {"$set": {"v": 31}})
        coll.update_one({"_id": "int:5"}, {"$set": {"v": 50}})
        coll.delete_one({"_id": "int:6"})
        coll.insert_one({"_id": 1.0, "k": "one_double", "v": 0})
        coll.insert_one({"_id": "double:1.0", "k": "s_double", "v": 0})
        coll.delete_one({"_id": 0})
        coll.delete_one({"_id": ""})
        coll.update_one({"_id": None}, {"$set": {"v": 9}})
        started = time.monotonic()
        diff = typed_check(conn, 90, "new streaming on mixed ids")
        ids = {
            "1": exists(conn, "1"), "int:1": exists(conn, "int:1"), "2": exists(conn, "2"), "int:2": exists(conn, "int:2"),
            "int:6": exists(conn, "int:6"), "string:int:6": exists(conn, "string:int:6"),
            "double:1.0": exists(conn, "double:1.0"), "string:double:1.0": exists(conn, "string:double:1.0"),
            "int:0": exists(conn, "int:0"), "string:": exists(conn, "string:"), "null:": exists(conn, "null:"),
        }  # fmt: skip
        expected = {
            "1": True, "int:1": False, "2": False, "int:2": True, "int:6": True, "string:int:6": False,
            "double:1.0": True, "string:double:1.0": True, "int:0": False, "string:": False, "null:": True,
        }  # fmt: skip
        h.record(
            "t1.new.streaming_operations",
            bool(diff and diff.ok)
            and ids == expected
            and k_of(conn, "1") == "s1"
            and k_of(conn, "int:6") == "i6"
            and k_of(conn, "double:1.0") == "one_double",
            oracle=diff and diff.summary(),
            seconds=round(time.monotonic() - started, 1),
            ids=ids,
            wrong={k: v for k, v in ids.items() if expected[k] != v},
            job=(conn.streaming_job() or {}).get("status"),
        )
    finally:
        service.stop()


def long():
    """Ids over 512 bytes next to the strings they could be taken for, inserted, updated and deleted under streaming."""
    conn = conn_of("new")
    coll = conn.coll
    values = {
        "long": LONG,
        "its_md5": LONG_MD5,
        "its_typed_id": LONG_TYPED,
        "two_byte": TWO_BYTE,
    }
    ids = {k: TYPED_ID(v) for k, v in values.items()}
    service = new_service("long", [conn.id]).start(truncate_log=True)
    try:
        streams = wait_streaming(conn)
        coll.delete_many({"_id": {"$in": list(values.values())}})
        typed_check(conn, 60, "long before")
        coll.insert_many(
            [{"_id": v, "k": f"long_{k}", "v": 0} for k, v in values.items()]
        )
        diff = typed_check(conn, 90, "long insert")
        present = {k: k_of(conn, i) for k, i in ids.items()}
        h.record(
            "t1.long.insert",
            streams
            and bool(diff and diff.ok)
            and len(set(ids.values())) == 4
            and present == {k: f"long_{k}" for k in ids},
            streaming=streams,
            oracle=diff and diff.summary(),
            ids={k: i[:80] for k, i in ids.items()},
            holds=present,
            id_bytes={k: len(str(v).encode()) for k, v in values.items()},
        )
        for n, value in enumerate(values.values()):
            coll.update_one({"_id": value}, {"$set": {"v": n + 1}})
        diff = typed_check(conn, 90, "long update")
        got = {
            k: (h.es.get(index=conn.index, id=i)["_source"].get("v"))
            for k, i in ids.items()
            if exists(conn, i)
        }
        h.record(
            "t1.long.update",
            bool(diff and diff.ok) and got == {k: n + 1 for n, k in enumerate(values)},
            oracle=diff and diff.summary(),
            values=got,
        )
        coll.delete_one({"_id": LONG})
        diff = typed_check(conn, 90, "long delete")
        present = {k: k_of(conn, i) for k, i in ids.items()}
        h.record(
            "t1.long.delete",
            bool(diff and diff.ok)
            and present == {k: None if k == "long" else f"long_{k}" for k in ids},
            oracle=diff and diff.summary(),
            holds=present,
        )
        # Back for the step that turns the setting off: with released ids it shares a document with the string of its MD5.
        coll.insert_one({"_id": LONG, "k": "long_long", "v": 5})
        typed_check(conn, 90, "long again")
    finally:
        service.stop()


def off():
    """The setting turned off while the connector streams: the stream stops and says why, the index waits for a full sync, which writes released ids."""
    conn = conn_of("new")
    coll = conn.coll
    service = new_service("off", [conn.id]).start(truncate_log=True)
    try:
        streams = wait_streaming(conn)
        typed_check(conn, 60, "off before")
        before = index_meta(conn.index)
        position_before = (conn.streaming_job() or {}).get("position")
        set_typed(conn, False)
        try:
            h.wait_for(
                "the streaming job to stop",
                lambda: (conn.streaming_job() or {}).get("status") != "in_progress",
                90,
            )
        except TimeoutError:
            pass
        coll.update_one({"k": "i10"}, {"$inc": {"v": 1}})
        coll.insert_one({"_id": 880001, "k": "off_inserted", "v": 0})
        coll.delete_one({"k": "s11"})
        statuses, written = watch_streaming(conn, 40)
        job = conn.streaming_job()
        after = index_meta(conn.index)
        said = names_setting(job)
        h.record(
            "t1.off.streaming_stops",
            streams
            and after == before
            and statuses[-1] != "in_progress"
            and not written
            and job.get("position") is None
            and bool(said),
            was_streaming=streams,
            had_position=position_before is not None,
            index_unchanged=after == before,
            **changes(before, after),
            statuses=statuses,
            counted_as_written=written,
            names_the_setting_in=said,
            log=service.log_grep(LABEL, 2),
            job=job_view(job),
        )

        sync = conn.full_sync()
        diff = released_check(conn)
        ids = set(index_meta(conn.index))
        typed_left = sorted(ids - diff.expected_ids)
        statuses, written = watch_streaming(conn, 20)
        job = conn.streaming_job()
        h.record(
            "t1.off.full_sync",
            diff.ok
            and not typed_left
            and LONG_MD5 in diff.shared
            and not any(stored_states(conn))
            and job.get("position") is None
            and "in_progress" not in statuses
            and not written,
            oracle=diff.summary(),
            typed_ids_left=typed_left[:5],
            long_string_shares_with_its_md5=LONG_MD5 in diff.shared,
            deleted=sync.get("deleted_document_count"),
            indexed=sync.get("indexed_document_count"),
            stored_states=stored_states(conn),
            streaming_statuses=statuses,
            job=job_view(job),
        )
    finally:
        service.stop()


def again():
    """The setting turned on again: no stream before a full sync, then full sync and streaming converge."""
    conn = conn_of("new")
    coll = conn.coll
    service = new_service("again", [conn.id]).start(truncate_log=True)
    try:
        h.wait_for("the connector", lambda: typed_value(conn) is False, 60)
        before = index_meta(conn.index)
        set_typed(conn, True)
        coll.update_one({"k": "i12"}, {"$inc": {"v": 1}})
        statuses, written = watch_streaming(conn, 25)
        after = index_meta(conn.index)
        h.record(
            "t1.again.no_stream_before_full_sync",
            after == before and "in_progress" not in statuses and not written,
            index_unchanged=after == before,
            **changes(before, after),
            statuses=statuses,
            job=job_view(conn.streaming_job()),
        )
        released = set(before)
        sync = conn.full_sync()
        diff = typed_check(conn, 60, "again full sync")
        left = sorted(set(index_meta(conn.index)) - set(h.mongo_state(coll, TYPED_ID)))
        h.record(
            "t1.again.full_sync",
            bool(diff and diff.ok) and not left,
            oracle=diff and diff.summary(),
            released_ids_left=left[:5],
            released_ids_deleted=len(released - set(index_meta(conn.index))),
            deleted=sync.get("deleted_document_count"),
        )
        streams = wait_streaming(conn)
        coll.insert_one({"_id": 880002, "k": "again_number", "v": 0})
        coll.insert_one({"_id": "880002", "k": "again_string", "v": 0})
        coll.update_one({"k": "i12"}, {"$inc": {"v": 1}})
        coll.delete_one({"k": "i13"})
        coll.delete_one({"k": "s14"})
        diff = typed_check(conn, 90, "again streaming")
        h.record(
            "t1.again.streaming",
            streams
            and bool(diff and diff.ok)
            and exists(conn, "int:880002")
            and exists(conn, "880002")
            and exists(conn, "13")
            and exists(conn, "int:14"),
            started_by_itself=streams,
            oracle=diff and diff.summary(),
            job=job_view(conn.streaming_job()),
        )
    finally:
        conn.set_keep_alive(False)
        service.stop()


# ---------------------------------------------------------------- the setting turned on for released data

# A string that reads like the typed id of another document is missing while the full sync is between the two, see the limits in docs/cdc/mongodb.md.
COLLISIONS = ("s_int1",)


def poll_presence(conn, old_ids, new_ids, until, interval=0.5):
    """Polls the index until `until()`: every document has to be there under its old or its new id at every poll.

    Returns (seconds, old, new, both, missing) per poll, the most that were missing and the polls in which a collision was.
    """
    timeline, worst, collision_polls = [], 0, 0
    started = time.monotonic()
    while True:
        done = until()
        by_k = index_by_k(conn.index)
        present_old = present_new = both = missing = 0
        sample = []
        for k, new_id in new_ids.items():
            ids = by_k.get(k, [])
            if k in COLLISIONS:
                collision_polls += not ids
                continue
            has_new = new_id in ids
            has_old = any(i in ids for i in old_ids.get(k, []) if i != new_id) or (
                new_id in old_ids.get(k, []) and has_new
            )
            present_new += has_new
            present_old += has_old
            both += has_new and has_old
            if not ids:
                missing += 1
                sample.append(k)
        worst = max(worst, missing)
        timeline.append(
            (round(time.monotonic() - started, 1), present_old, present_new, both, missing)
        )  # fmt: skip
        if missing:
            h.log(f"MISSING at {timeline[-1]}: {sample[:5]}")
        if done:
            return timeline, worst, collision_polls
        time.sleep(interval)


def slow_read():
    delay = arg("--delay", 0.5, float)
    code = (
        "import asyncio\n"
        "import connectors.sources.mongo.datasource as d\n"
        "_chunk_after = d.MongoDataSource._chunk_after\n"
        "async def _slow(self, *a, **k):\n"
        f"    await asyncio.sleep({delay})\n"
        "    return await _chunk_after(self, *a, **k)\n"
        "d.MongoDataSource._chunk_after = _slow\n"
    )
    return f"exec({code!r})"


def switch_on(name, kills):
    state = load_state()[name]
    conn = conn_of(name)
    coll = conn.coll
    if kills:
        h.IDLE_SECONDS = "60"
    service = new_service(
        name, [conn.id], bulk=SLOW, checkpoint_interval=2, patch=slow_read()
    ).start(truncate_log=True)
    try:
        h.wait_for("the setting", lambda: typed_value(conn) is False, 120)
        # The released service writes `suspended` over a job that completed when it is stopped at that moment, and the job runs again.
        h.wait_for(
            "a full sync the released service left to end",
            lambda: (
                not [
                    j
                    for j in conn.jobs("full")
                    if j["status"] in ("pending", "suspended", "in_progress")
                ]
            ),
            300,
        )
        before = index_meta(conn.index)
        conn.set_keep_alive(True)
        set_typed(conn, True)
        time.sleep(3)
        coll.update_one({"k": "i20"}, {"$inc": {"v": 1}})
        coll.update_one({"k": "o1"}, {"$inc": {"v": 1}})
        statuses, written = watch_streaming(conn, 30)
        after = index_meta(conn.index)
        job = conn.streaming_job()
        h.record(
            f"t1.{name}.no_stream_before_full_sync",
            after == before
            and set(before) == set(state["ids"])
            and "in_progress" not in statuses
            and not written,
            index_unchanged=after == before,
            **changes(before, after),
            statuses=statuses,
            job=job_view(job),
        )

        new_ids = {d["k"]: TYPED_ID(d["_id"]) for d in coll.find({}, {"k": 1})}
        old_ids = state["old_ids"]
        old_all = set(sum(old_ids.values(), []))
        changed = [k for k, i in new_ids.items() if old_ids.get(k) != [i]]
        total = len(new_ids) - len(COLLISIONS)
        detail = {}
        job_id = conn.create_job("full")
        for n in range(kills):
            threshold = int(len(changed) * (0.25, 0.6)[n])
            h.wait_for(
                "new ids in the index",
                lambda threshold=threshold: (
                    h.es.count(
                        index=conn.index, query={"exists": {"field": "_sync_snapshot"}}
                    )["count"]
                    >= threshold
                ),
                600,
                interval=0.3,
            )
            try:
                # A kill before the first saved position shows nothing about continuing.
                h.wait_for(
                    "a saved position",
                    lambda: (
                        (conn.doc().get("sync_cursor") or {}).get("checkpoint") or {}
                    ).get("snapshot"),
                    5,
                    0.2,
                )
            except TimeoutError:
                pass
            service.kill()
            ids_now = set(index_meta(conn.index))
            cursor = (conn.doc().get("sync_cursor") or {}).get("checkpoint") or {}
            saved = json.dumps(cursor.get("snapshot"), default=str)[:300]
            detail[f"kill{n}"] = {
                "old_ids_missing": len(old_all - ids_now),
                "new_ids": len(ids_now - old_all),
                "saved_snapshot": saved,
            }
            h.log(f"{name}: kill {n} {detail[f'kill{n}']}")
            service.start()
            if n == 0:
                job = conn.wait_job(job_id, ("error", "canceled", "completed"), 400)
                detail["job_after_kill"] = job["status"]
                job_id = conn.create_job("full")
        timeline, worst, collision_polls = poll_presence(
            conn,
            old_ids,
            new_ids,
            lambda: conn.job(job_id)["status"] in ("completed", "error", "canceled"),
            interval=1 if kills else 0.5,
        )
        job = conn.job(job_id)
        if job["status"] != "completed":
            detail["job_at_the_end_of_the_polls"] = (
                job["status"],
                (job.get("error") or "")[:200],
            )
            job = conn.full_sync(timeout=900)
        old_removed_early = [t for t in timeline if t[1] < timeline[0][1] and t[2] < total]  # fmt: skip
        diff = typed_check(conn)
        leftovers = sorted(set(index_meta(conn.index)) - set(new_ids.values()))
        h.record(
            f"t1.{name}.full_sync",
            job["status"] == "completed"
            and worst == 0
            and not old_removed_early
            and diff.ok
            and not leftovers
            and all(d["old_ids_missing"] == 0 for k, d in detail.items() if k.startswith("kill")),
            job=job["status"],
            **detail,
            polls=len(timeline),
            most_missing_at_a_poll=worst,
            polls_without_the_colliding_string=collision_polls,
            changed=len(changed),
            old_removed_before_new_complete=old_removed_early[:3],
            timeline_sample=timeline[:: max(len(timeline) // 10, 1)] + timeline[-2:],
            oracle=diff.summary(),
            leftovers=leftovers[:5],
            deleted=job.get("deleted_document_count"),
            resumed=service.log_count("Continuing the full sync"),
        )  # fmt: skip

        streams = wait_streaming(conn)
        coll.insert_one({"_id": 777777, "k": "seven_number", "v": 0})
        coll.insert_one({"_id": "777777", "k": "seven_string", "v": 0})
        coll.update_one({"k": "i21"}, {"$inc": {"v": 1}})
        coll.delete_one({"k": "i22"})
        coll.delete_one({"k": "d3"})
        diff = typed_check(conn, 90, f"{name} streaming")
        h.record(
            f"t1.{name}.streaming",
            streams
            and bool(diff and diff.ok)
            and k_of(conn, "int:777777") == "seven_number"
            and k_of(conn, "777777") == "seven_string"
            and not exists(conn, "22"),
            started_by_itself=streams,
            oracle=diff and diff.summary(),
            job=job_view(conn.streaming_job()),
        )
    finally:
        h.IDLE_SECONDS = None
        conn.set_keep_alive(False)
        service.stop()


def on():
    switch_on("sw", kills=0)


def onkill():
    switch_on("swk", kills=2)


if __name__ == "__main__":
    chosen = [a for a in sys.argv[1:] if a in STEPS] or STEPS
    try:
        for step in chosen:
            h.log(f"---- {step}")
            globals()[step]()
    finally:
        if "--keep" not in sys.argv and chosen[-1] == STEPS[-1]:
            h.docker_rm(MONGO)
