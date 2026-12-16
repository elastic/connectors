#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""In process, against the live cluster, with real API keys: what the key of a connector may do on the dead letter
data stream, the two-key proof, names that are taken, a shared data stream, document level security."""

import asyncio
import json
import logging

from elasticsearch import AsyncElasticsearch
from harness import (
    DLQ_PRIVILEGES,
    ES_URL,
    check,
    connector_key,
    connector_role,
    es,
    fleet_like_key,
    install_template,
    log,
    remove_dead_letter,
    run,
)

from connectors.access_control import es_access_control_query
from connectors.dead_letter import DeadLetterQueue, DeadLetterSettings, template_name

logger = logging.getLogger("s4")
logging.basicConfig(level=logging.WARNING, format="   log: %(message)s")
logging.getLogger("elastic_transport").setLevel(logging.ERROR)


def entry(doc_id):
    return {
        "id": doc_id,
        "operation": "index",
        "stream": "t",
        "status": 400,
        "type": "document_parsing_exception",
        "reason": "no",
        "at": "2026-12-16T12:00:00+00:00",
    }


def queue(key, connector_id, index, retention="7d", name=None):
    return DeadLetterQueue(
        {"host": ES_URL, "api_key": key},
        connector_id,
        f"job-{connector_id}",
        index,
        DeadLetterSettings(True, retention, 100000, name),
        logger,
    )


async def write(q, *docs):
    for number, doc in enumerate(docs):
        q.offer(entry(f"{q._connector_id}-{number}"), doc)
    if not docs:
        q.start()
        await asyncio.sleep(0)
    await q.close()
    return q


async def attempt(key, method, path, body=None):
    async with AsyncElasticsearch(ES_URL, api_key=key) as client:
        response = await client.options(ignore_status=(400, 403, 404)).perform_request(
            method,
            path,
            body=body,
            headers={"accept": "application/json", "content-type": "application/json"},
        )
        if "error" in response.body:
            return f"{response.meta.status} {response.body['error']['type']}"
        return response.meta.status


async def privileges(key, name):
    async with AsyncElasticsearch(ES_URL, api_key=key) as client:
        response = await client.security.has_privileges(
            cluster=["manage_index_templates"],
            index=[
                {
                    "names": [name],
                    "privileges": [
                        *DLQ_PRIVILEGES,
                        "auto_configure",
                        "read",
                        "delete_index",
                    ],
                }
            ],
        )
    return dict((response["index"][name] | response["cluster"]).items())


async def main():
    quiet = es.options(ignore_status=(400, 404))
    await quiet.indices.delete_index_template(name="dlq-user-template")
    for name in (
        "search-a-dlq",
        "search-b-dlq",
        "search-w-dlq",
        "content-x-dlq",
        "shared-dlq",
    ):
        await remove_dead_letter(name)
    for name in ("search-a-taken", "search-a-alias"):
        await quiet.indices.delete_index_template(name=template_name(name))
    for index in ("search-a", "search-b", "search-a-taken", "search-a-real"):
        await quiet.indices.delete(index=index)

    log("--- 1. the gap: what the API key Kibana creates has on <index>-dlq")
    log("role descriptor: " + json.dumps(connector_role("search-a")))
    stock_a = await connector_key("search-a")
    granted = await privileges(stock_a, "search-a-dlq")
    log(f"has_privileges on search-a-dlq: {granted}")
    check(
        not any(granted.values()),
        "stock key: no privilege on search-a-dlq and no manage_index_templates",
    )
    q = await write(queue(stock_a, "a", "search-a"), {"n": 1})
    check(
        q.failed_count == 1
        and "create_doc" in q.error
        and '"names": ["search-a-dlq"]' in q.error,
        "stock key: the entry is counted as failed and the error has the role descriptor lines",
    )
    log(f"   error: {q.error}")
    q = await write(queue(stock_a, "a", "search-a"))
    check(
        q.error is not None and q.failed_count == 0,
        "stock key: the missing privilege is reported at the start of a job, before any rejection",
    )
    check(
        await attempt(stock_a, "PUT", "/_data_stream/search-a-dlq")
        == "403 security_exception",
        "stock key: PUT _data_stream/search-a-dlq is refused",
    )
    check(
        await attempt(
            stock_a,
            "PUT",
            f"/_index_template/{template_name('search-a-dlq')}",
            {"index_patterns": ["search-a-dlq"], "data_stream": {}},
        )
        == "403 security_exception",
        "stock key: PUT _index_template is refused",
    )

    log("--- 2. fleet-server account of Elasticsearch 9 (emulated)")
    fleet = await fleet_like_key("content-x")
    granted = await privileges(fleet, "content-x-dlq")
    log(f"has_privileges on content-x-dlq: {granted}")
    q = await write(queue(fleet, "x", "content-x"), {"n": 1})
    check(
        q.failed_count == 0 and q.written_count == 1
        if granted["create_doc"] and granted["manage_index_templates"]
        else q.failed_count == 1,
        f"fleet-like: written {q.written_count}, failed {q.failed_count}",
    )
    log(f"   error: {q.error}")
    await install_template("content-x-dlq")
    q = await write(queue(fleet, "x", "content-x", retention="5d"), {"n": 1})
    check(
        q.written_count == 1
        and q.failed_count == 0
        and "stays at 7d" in (q.error or ""),
        f"fleet-like with the template installed: appends, can't set the retention (written {q.written_count})",
    )
    log(f"   error: {q.error}")

    log("--- 3. key with the index privileges, template installed by an administrator")
    log(
        "role descriptor: "
        + json.dumps(connector_role("search-a", dead_letter="search-a-dlq"))
    )
    key_a = await connector_key("search-a", dead_letter="search-a-dlq")
    key_b = await connector_key("search-b", dead_letter="search-b-dlq")
    log(
        f"has_privileges of key A on search-a-dlq: {await privileges(key_a, 'search-a-dlq')}"
    )
    q = await write(queue(key_a, "a", "search-a"), {"n": 1})
    check(
        q.failed_count == 1
        and "manage_index_templates" in q.error
        and template_name("search-a-dlq") in q.error,
        "no template: reported with the template name and the cluster privilege",
    )
    await install_template("search-a-dlq")
    await install_template("search-b-dlq")
    qa = await write(
        queue(key_a, "a", "search-a", retention="3d"),
        {"secret": "of a"},
        {"secret": "of a, 2"},
    )
    qb = await write(queue(key_b, "b", "search-b"), {"secret": "of b"})
    check(
        (qa.written_count, qa.failed_count, qa.error) == (2, 0, None),
        "key A appends to search-a-dlq",
    )
    check(
        (qb.written_count, qb.failed_count, qb.error) == (1, 0, None),
        "key B appends to search-b-dlq",
    )
    stream = (
        await es.indices.get_data_stream(name="search-a-dlq", expand_wildcards="all")
    )["data_streams"][0]
    check(
        stream["lifecycle"]["data_retention"] == "3d"
        and not stream["hidden"]
        and stream["template"] == template_name("search-a-dlq"),
        f"key A set the retention: {stream['lifecycle']}",
    )

    log("--- 4. two keys: A on the data stream of B")
    await es.indices.refresh(index="search-*-dlq", expand_wildcards="all")
    results = {
        "search": await attempt(
            key_a, "POST", "/search-b-dlq/_search", {"query": {"match_all": {}}}
        ),
        "search with wildcard": await attempt(
            key_a,
            "POST",
            "/search-*-dlq/_search?expand_wildcards=all",
            {"query": {"match_all": {}}},
        ),
        "count": await attempt(key_a, "GET", "/search-b-dlq/_count"),
        "get data stream": await attempt(key_a, "GET", "/_data_stream/search-b-dlq"),
        "append": await attempt(
            key_a, "POST", "/search-b-dlq/_doc", {"@timestamp": "2026-12-16T00:00:00Z"}
        ),
        "delete": await attempt(key_a, "DELETE", "/_data_stream/search-b-dlq"),
        "search backing indices": await attempt(
            key_a,
            "POST",
            "/.ds-search-b-dlq-*/_search?expand_wildcards=all",
            {"query": {"match_all": {}}},
        ),
    }
    log(f"key A on search-b-dlq: {results}")
    check(
        all(
            str(v).startswith("403")
            for k, v in results.items()
            if "wildcard" not in k and "backing" not in k
        ),
        "key A can't search, count, describe, append to or delete the data stream of B",
    )
    async with AsyncElasticsearch(ES_URL, api_key=key_a) as client:
        for path in ("search-*-dlq", ".ds-search-b-dlq-*", "*"):
            response = await client.options(ignore_status=(403, 404)).search(
                index=path, expand_wildcards="all", size=100
            )
            hits = [
                h["_source"].get("connector_id")
                for h in response.get("hits", {}).get("hits", [])
                if "dlq" in h["_index"]
            ]
            check(
                "b" not in hits,
                f"key A sees no entry of B through '{path}' ({response.meta.status}, dead letter hits {hits})",
            )
    own = {
        "search": await attempt(
            key_a, "POST", "/search-a-dlq/_search", {"query": {"match_all": {}}}
        ),
        "delete": await attempt(key_a, "DELETE", "/_data_stream/search-a-dlq"),
        "overwrite": await attempt(
            key_a, "PUT", "/search-a-dlq/_doc/1", {"@timestamp": "2026-12-16T00:00:00Z"}
        ),
    }
    log(f"key A on its own search-a-dlq: {own}")
    check(
        str(own["search"]).startswith("403") and str(own["delete"]).startswith("403"),
        "key A can't read or delete its own data stream either, it only appends",
    )
    stock_b = await connector_key("search-b")
    check(
        str(
            await attempt(
                stock_b, "POST", "/search-a-dlq/_search", {"query": {"match_all": {}}}
            )
        ).startswith("403"),
        "a stock key of another connector can't read search-a-dlq",
    )

    log("--- 5. who reads: roles on the content index")
    await es.indices.create(index="search-a")
    for role, names, sees in (
        ("dlq-pattern-reader", ["search-*"], True),
        ("dlq-exact-reader", ["search-a"], False),
    ):
        await es.security.put_role(
            name=role, indices=[{"names": names, "privileges": ["read"]}]
        )
        await es.security.put_user(username=role, password="dlqreader1", roles=[role])
        async with AsyncElasticsearch(
            ES_URL, basic_auth=(role, "dlqreader1")
        ) as reader:
            named = await reader.options(ignore_status=403).search(index="search-a-dlq")
            wildcard = await reader.options(ignore_status=403).search(index="search-*")
            can = "hits" in named
            in_wildcard = [
                h["_index"]
                for h in wildcard.get("hits", {}).get("hits", [])
                if "dlq-" in h["_index"] and h["_index"].startswith(".ds-")
            ]
            check(
                can == sees,
                f"a user with read on {names} {'can' if can else 'can not'} read search-a-dlq by name",
            )
            check(
                bool(in_wildcard) == sees,
                f"a search of that user over search-* returns {'the' if in_wildcard else 'no'} dead letter entries, the data stream is visible ({len(in_wildcard)} hits)",
            )
        await es.security.delete_user(username=role)
        await es.security.delete_role(name=role)

    log(
        "--- 6. a key that also has manage_index_templates installs the template itself"
    )
    log(
        "role descriptor: "
        + json.dumps(
            connector_role("search-w", dead_letter="search-w-dlq", templates=True)
        )
    )
    wide = await connector_key("search-w", dead_letter="search-w-dlq", templates=True)
    q = await write(queue(wide, "w", "search-w", retention="2d"), {"n": 1})
    check(
        (q.written_count, q.failed_count, q.error) == (1, 0, None),
        "wide key: template installed, data stream created, entry written",
    )
    template = (
        await es.indices.get_index_template(name=template_name("search-w-dlq"))
    )["index_templates"][0]["index_template"]
    check(
        template["index_patterns"] == ["search-w-dlq"] and template["priority"] == 1000,
        f"wide key: template pattern {template['index_patterns']}, priority {template['priority']}",
    )
    refused = await es.options(ignore_status=400).indices.delete_index_template(
        name=template_name("search-w-dlq")
    )
    check(
        "error" in refused.body,
        f"Elasticsearch refuses to delete the template while the data stream exists: {str(refused.body.get('error', {}).get('reason'))[:160]}",
    )

    log(
        "--- 6b. the data stream is removed while a job runs, a template of a user wins"
    )
    q = queue(wide, "w", "search-w")
    q.offer(entry("w-1"), {"n": 1})
    await asyncio.sleep(1)
    await es.indices.delete_data_stream(name="search-w-dlq", expand_wildcards="all")
    q.offer(entry("w-2"), {"n": 2})
    await asyncio.sleep(1)
    q.offer(entry("w-3"), {"n": 3})
    await q.close()
    stream = (
        await es.indices.get_data_stream(name="search-w-dlq", expand_wildcards="all")
    )["data_streams"]
    check(
        q.written_count == 2 and q.failed_count == 1 and len(stream) == 1,
        f"removed data stream: the write in between fails ({q.failed_count}), no write creates it, the queue creates it again (written {q.written_count})",
    )
    await remove_dead_letter("search-w-dlq")
    await es.indices.put_index_template(
        name="dlq-user-template",
        index_patterns=["search-w-*"],
        priority=2000,
        data_stream={},
        template={"mappings": {"properties": {"x": {"type": "keyword"}}}},
    )
    q = await write(queue(wide, "w", "search-w"), {"n": 1})
    exists = await es.options(ignore_status=404).indices.get_data_stream(
        name="search-w-dlq", expand_wildcards="all"
    )
    check(
        q.failed_count == 1
        and "higher priority" in (q.error or "")
        and not exists.get("data_streams"),
        "a template of a user with a higher priority: reported, no data stream created",
    )
    log(f"   error: {q.error}")
    await es.indices.delete_index_template(name="dlq-user-template")
    await remove_dead_letter("search-w-dlq")

    log("--- 7. names that are taken")
    await es.indices.create(index="search-a-taken")
    await es.indices.create(index="search-a-real", aliases={"search-a-alias": {}})
    for name in ("search-a-taken", "search-a-alias"):
        key = await connector_key("search-a", dead_letter=name, templates=True)
        q = await write(queue(key, "a", "search-a", name=name), {"n": 1})
        check(
            q.failed_count == 1 and q.written_count == 0 and q.error is not None,
            f"'{name}' is an index or alias: refused and reported",
        )
        log(f"   error: {q.error[:330]}")
    for name in (".elastic-connectors-dlq", "search-a", ".search-acl-filter-search-a"):
        q = await write(queue(wide, "a", "search-a", name=name), {"n": 1})
        check(
            q.failed_count == 1 and q.error is not None,
            f"'{name}' is refused: {q.error[:150]}",
        )

    log("--- 8. two connectors on one data stream")
    await remove_dead_letter("shared-dlq")
    await install_template("shared-dlq")
    shared_a = await connector_key("search-a", dead_letter="shared-dlq")
    shared_b = await connector_key("search-b", dead_letter="shared-dlq")
    qa = await write(queue(shared_a, "a", "search-a", name="shared-dlq"), {"n": 1})
    qb = await write(queue(shared_b, "b", "search-b", name="shared-dlq"), {"n": 1})
    await es.indices.refresh(index="shared-dlq", expand_wildcards="all")
    buckets = (
        await es.search(
            index="shared-dlq", size=0, aggs={"c": {"terms": {"field": "connector_id"}}}
        )
    )["aggregations"]["c"]["buckets"]
    check(
        {b["key"]: b["doc_count"] for b in buckets} == {"a": 1, "b": 1}
        and qa.error is None
        and qb.error is None,
        f"both append, entries are told apart by connector_id: {buckets}",
    )

    log("--- 9. document level security")
    q = await write(
        queue(key_a, "a", "search-a", retention="3d"),
        {"title": "for alice", "_allow_access_control": ["user:alice"]},
        {
            "title": "for bob",
            "body": "x" * 500000,
            "_allow_access_control": ["user:bob"],
        },
    )
    check(q.written_count == 2, "entries with access control written")
    await es.indices.refresh(index="search-a-dlq", expand_wildcards="all")
    for identity, expected in (("user:alice", 1), ("user:bob", 1), ("user:carol", 0)):
        restricted = await es.security.create_api_key(
            name=f"dls-{identity}",
            role_descriptors={
                "dls": {
                    "index": [
                        {"names": ["search-a-dlq"], "privileges": ["read"]}
                        | es_access_control_query([identity])
                    ]
                }
            },
        )
        async with AsyncElasticsearch(ES_URL, api_key=restricted["encoded"]) as client:
            hits = (await client.search(index="search-a-dlq", size=100))["hits"]["hits"]
        restricted_hits = [
            h["_source"]["document"]["title"]
            for h in hits
            if "_allow_access_control" in h["_source"]
        ]
        check(
            len(restricted_hits) == expected and len(hits) == expected + 2,
            f"a key restricted to {identity} with the query of the content index sees {restricted_hits} and the 2 entries without access control",
        )

    from connectors.dead_letter import template_name as name_of

    for name in (
        "search-a-dlq",
        "search-b-dlq",
        "search-w-dlq",
        "content-x-dlq",
        "shared-dlq",
    ):
        await remove_dead_letter(name)
    for name in ("search-a-taken", "search-a-alias"):
        await quiet.indices.delete_index_template(name=name_of(name))
    for index in ("search-a", "search-a-taken", "search-a-real"):
        await quiet.indices.delete(index=index)


asyncio.run(run(main))
