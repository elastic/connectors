#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
from unittest.mock import AsyncMock, Mock

from connectors_sdk.source import STREAM_FIELD, Checkpoint
from elasticsearch import ApiError

from connectors.es.sink import OP_DELETE, OP_INDEX
from connectors.job_streams import JobStreamReporter
from connectors.protocol import JobStatus


def api_error(status, message):
    return ApiError(message, meta=Mock(status=status), body={"error": message})


NO_ENDPOINT = api_error(
    400,
    "no handler found for uri [/_connector/_sync_job/job/_checkpoint] and method [PUT]",
)


def sync_job(connectors_api=True):
    job = Mock()
    job.id = "job"
    job.index.feature_use_connectors_api = connectors_api
    job.index.api.client.perform_request = AsyncMock()
    return job


def reported(job):
    return [
        call[1]["body"] for call in job.index.api.client.perform_request.await_args_list
    ]


async def test_stream_state_and_counts_are_mirrored_to_the_job():
    job = sync_job()
    reporter = JobStreamReporter(job)
    reporter.count(({"_id": 1, STREAM_FIELD: "a"}, None, OP_INDEX))
    reporter.count(({"_id": 2, STREAM_FIELD: "a"}, None, OP_INDEX))
    reporter.count(({"_id": 3, STREAM_FIELD: "a"}, None, OP_DELETE))
    reporter.count(({"_id": 4}, None, OP_INDEX))
    reporter.count(Checkpoint("a", {"pk": ["2"]}))

    await reporter.report(
        [Checkpoint("a", {"pk": ["2"]}), Checkpoint("b", None, complete=True)],
        JobStatus.IN_PROGRESS,
    )

    assert job.index.api.client.perform_request.await_args_list[0][0] == (
        "PUT",
        "/_connector/_sync_job/job/_checkpoint",
    )
    assert reported(job) == [
        {
            "stream": "a",
            "status": "in_progress",
            "indexed_document_count": 2,
            "deleted_document_count": 1,
            "cursor": {"pk": ["2"]},
        },
        {
            "stream": "b",
            "status": "completed",
            "indexed_document_count": 0,
            "deleted_document_count": 0,
        },
    ]


async def test_unchanged_streams_are_not_reported_again():
    job = sync_job()
    reporter = JobStreamReporter(job)
    checkpoints = [Checkpoint("a", {"pk": ["2"]}), Checkpoint("b", {"pk": ["1"]})]
    await reporter.report(checkpoints, JobStatus.IN_PROGRESS)

    checkpoints[1] = Checkpoint("b", {"pk": ["9"]})
    await reporter.report(checkpoints, JobStatus.IN_PROGRESS)

    assert [body["stream"] for body in reported(job)] == ["a", "b", "b"]


async def test_failed_job_reports_the_error_on_unfinished_streams():
    job = sync_job()
    reporter = JobStreamReporter(job)

    await reporter.report(
        [Checkpoint("a", {"pk": ["2"]}), Checkpoint("b", None, complete=True)],
        JobStatus.ERROR,
        Exception("boom"),
    )

    assert [(body["status"], body.get("error")) for body in reported(job)] == [
        ("error", "boom"),
        ("completed", None),
    ]


async def test_reporting_stops_when_elasticsearch_has_no_checkpoint_endpoint():
    job = sync_job()
    job.index.api.client.perform_request.side_effect = NO_ENDPOINT
    reporter = JobStreamReporter(job)
    checkpoints = [Checkpoint("a", {}), Checkpoint("b", {})]

    await reporter.report(checkpoints, JobStatus.IN_PROGRESS)
    await reporter.report(checkpoints, JobStatus.COMPLETED)

    job.index.api.client.perform_request.assert_awaited_once()
    job.log_warning.assert_not_called()


async def test_failed_report_is_logged_and_sent_again():
    job = sync_job()
    job.index.api.client.perform_request.side_effect = [
        api_error(409, "conflict"),
        None,
    ]
    reporter = JobStreamReporter(job)
    checkpoints = [Checkpoint("a", {})]

    await reporter.report(checkpoints, JobStatus.IN_PROGRESS)
    await reporter.report(checkpoints, JobStatus.IN_PROGRESS)

    job.log_warning.assert_called_once()
    assert job.index.api.client.perform_request.await_count == 2


async def test_unexpected_failure_of_a_report_does_not_raise():
    job = sync_job()
    job.index.api.client.perform_request.side_effect = TimeoutError("slow")

    await JobStreamReporter(job).report([Checkpoint("a", {})], JobStatus.COMPLETED)

    job.log_warning.assert_called_once()


async def test_nothing_is_reported_without_the_connectors_api():
    job = sync_job(connectors_api=False)

    await JobStreamReporter(job).report([Checkpoint("a", {})], JobStatus.IN_PROGRESS)

    job.index.api.client.perform_request.assert_not_awaited()
