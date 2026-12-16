#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""In process, against the live cluster: who sees which dead letter entry through document level security."""

import asyncio
import logging

from elasticsearch import AsyncElasticsearch
from harness import (
    ES_URL,
    check,
    connector_key,
    es,
    install_template,
    log,
    remove_dead_letter,
    run,
)

from connectors.access_control import es_access_control_query
from connectors.dead_letter import DeadLetterQueue, DeadLetterSettings

logging.basicConfig(level=logging.WARNING, format="   log: %(message)s")
logging.getLogger("elastic_transport").setLevel(logging.ERROR)
NAME = "search-acl-dlq"
LONG = "user:alice-with-a-very-long-name@example.com"
ERROR = {
    "type": "document_parsing_exception",
    "reason": "failed to parse field [n]. Preview of field's value: 'secret value'",
}


def entry(doc_id, operation="index"):
    return {
        "id": doc_id,
        "operation": operation,
        "stream": "t",
        "status": 400,
        "type": ERROR["type"],
        "reason": ERROR["reason"],
        "at": "2026-12-16T12:00:00+00:00",
    }


async def main():
    await remove_dead_letter(NAME)
    await install_template(NAME)
    key = await connector_key("search-acl", dead_letter=NAME)
    queue = DeadLetterQueue(
        {"host": ES_URL, "api_key": key},
        "acl",
        "job-acl",
        "search-acl",
        DeadLetterSettings(True, "7d", 20),
        logging.getLogger("s8"),
    )
    documents = {
        "alice": {
            "_allow_access_control": ["user:alice"],
            "n": "secret value",
            "body": "x" * 500_000,
        },
        "long": {
            "_allow_access_control": [LONG, "group:engineering-leads"],
            "n": "secret value",
        },
        "bob": {"_allow_access_control": ["user:bob"], "n": "secret value"},
        "oversize": {
            "_allow_access_control": ["user:alice", "user:" + "x" * 40_000],
            "n": "secret value",
        },
        "many": {
            "_allow_access_control": ["user:alice"]
            + [f"user:{n:0990d}" for n in range(1100)],
            "n": "secret value",
        },
        "public": {"n": "secret value"},
    }
    for doc_id, document in documents.items():
        queue.offer(entry(doc_id), document, ERROR)
    queue.offer(entry("deleted", "delete"), None, ERROR)
    await queue.close()
    check(
        (queue.written_count, queue.failed_count, queue.withheld_count) == (7, 0, 2),
        f"7 entries written, 2 of them withheld for their access control (written {queue.written_count}, failed {queue.failed_count}, withheld {queue.withheld_count})",
    )
    await es.indices.refresh(index=NAME)

    everything = {
        h["_source"]["document_id"]: h["_source"]
        for h in (await es.search(index=NAME, size=100))["hits"]["hits"]
    }
    check(
        set(everything) == {*documents, "deleted"},
        f"a reader without document level security sees all 7 entries ({sorted(everything)})",
    )
    check(
        everything["long"]["_allow_access_control"]
        == [LONG, "group:engineering-leads"],
        "with a 20 byte cap the identities are stored whole",
    )
    check(
        everything["alice"]["document_truncated"]
        and everything["alice"]["document"]["_allow_access_control"] == ["user:alice"],
        "the cut document keeps its identities",
    )
    for doc_id, reason in (
        ("oversize", "access_control_too_large"),
        ("many", "access_control_too_large"),
        ("deleted", "no_document"),
    ):
        source = everything[doc_id]
        check(
            source.get("document_withheld") == reason
            and "document" not in source
            and source["reason"] is None
            and source["_allow_access_control"] == ["dead_letter:withheld"]
            and "secret" not in str(source),
            f"'{doc_id}' is stored without document and without the text of Elasticsearch ({source.get('document_withheld')})",
        )

    expected = {
        "user:alice": {"alice", "public"},
        LONG: {"long", "public"},
        "group:engineering-leads": {"long", "public"},
        "user:bob": {"bob", "public"},
        "user:carol": {"public"},
        "user:al": {"public"},
        "user:alice-with": {"public"},
        "group:engineering-": {"public"},
    }
    for number, (identity, sees) in enumerate(expected.items()):
        restricted = await es.security.create_api_key(
            name=f"s8-{number}",
            role_descriptors={
                "dls": {
                    "index": [
                        {"names": [NAME], "privileges": ["read"]}
                        | es_access_control_query([identity])
                    ]
                }
            },
        )
        async with AsyncElasticsearch(ES_URL, api_key=restricted["encoded"]) as client:
            hits = (await client.search(index=NAME, size=100))["hits"]["hits"]
            by_id = (
                await client.search(
                    index=NAME,
                    query={"terms": {"document_id": ["oversize", "many", "deleted"]}},
                )
            )["hits"]["total"]["value"]
        seen = {h["_source"]["document_id"] for h in hits}
        check(
            seen == sees and by_id == 0,
            f"a key restricted to '{identity[:50]}' sees {sorted(seen)} and none of the withheld entries",
        )
    log(
        "RESULT access control: 8 restricted identities, none sees an entry it could not read as a document"
    )
    await remove_dead_letter(NAME)


asyncio.run(run(main))
