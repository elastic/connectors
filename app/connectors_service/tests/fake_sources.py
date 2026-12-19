#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""
Collection of fake source classes for tests
"""

from functools import partial
from unittest.mock import Mock

from connectors_sdk.filtering.validation import (
    FilteringValidationResult,
    FilteringValidationState,
)
from connectors_sdk.source import STREAM_FIELD, BaseDataSource, Checkpoint


class FakeSource(BaseDataSource):
    """Fakey"""

    name = "Fakey"
    service_type = "fake"

    def __init__(self, configuration):
        self.configuration = configuration
        if configuration.has_field("raise"):
            msg = "I break on init"
            raise Exception(msg)
        self.fail = configuration.has_field("fail")
        self.configuration_invalid = configuration.has_field("configuration_invalid")

    async def changed(self):
        return True

    async def ping(self):
        pass

    async def close(self):
        pass

    async def _dl(self, doc_id, timestamp=None, doit=None):
        if not doit:
            return
        return {"_id": doc_id, "_timestamp": timestamp, "text": "xx"}

    async def get_docs(self, filtering=None):
        if self.fail:
            msg = "I fail while syncing"
            raise Exception(msg)
        yield {"_id": "1"}, partial(self._dl, "1")

    @classmethod
    def get_default_configuration(cls):
        return {}

    @classmethod
    async def validate_filtering(cls, filtering):
        # being explicit about that this result should always be valid
        return FilteringValidationResult(
            state=FilteringValidationState.VALID, errors=[]
        )

    async def validate_config(self):
        if self.configuration_invalid:
            msg = "I fail when validating configuration"
            raise ValueError(msg)

    def tweak_bulk_options(self, options):
        pass


class FakeSourceWithIncrementalSync(FakeSource):
    incremental_sync_enabled = True


class FakeSourceFilteringValid(FakeSource):
    """Source with valid filtering."""

    name = "Source with valid filtering."
    service_type = "filtering_state_valid"

    @classmethod
    async def validate_filtering(cls, filtering):
        # use separate fake source to not rely on the behaviour in FakeSource which is used in many tests
        return FilteringValidationResult(
            state=FilteringValidationState.VALID, errors=[]
        )


class FakeSourceFilteringStateInvalid(FakeSource):
    """Source with filtering in state invalid."""

    name = "Source with filtering in state invalid."
    service_type = "filtering_state_invalid"

    @classmethod
    async def validate_filtering(cls, filtering):
        return FilteringValidationResult(state=FilteringValidationState.INVALID)


class FakeSourceFilteringStateEdited(FakeSource):
    """Source with filtering in state edited."""

    name = "Source with filtering in state edited."
    service_type = "filtering_state_edited"

    @classmethod
    async def validate_filtering(cls, filtering):
        return FilteringValidationResult(state=FilteringValidationState.EDITED)


class FakeSourceFilteringErrorsPresent(FakeSource):
    """Source with filtering errors."""

    name = "Source with filtering errors."
    service_type = "filtering_errors_present"

    @classmethod
    async def validate_filtering(cls, filtering):
        return FilteringValidationResult(errors=[Mock()])


class FakeSourceTS(FakeSource):
    """Fake source with stable TS"""

    name = "Fake source with stable TS"
    service_type = "fake_ts"
    ts = "2022-10-31T09:04:35.277558"

    async def get_docs(self, filtering=None):
        if self.fail:
            msg = "I fail while syncing"
            raise Exception(msg)
        yield {"_id": "1", "_timestamp": self.ts}, partial(self._dl, "1")


class FailsThenWork(FakeSource):
    """Buggy"""

    name = "Buggy"
    service_type = "fail_once"
    fail = True

    async def get_docs(self, filtering=None):
        if FailsThenWork.fail:
            FailsThenWork.fail = False
            msg = "I fail while syncing"
            raise Exception(msg)
        yield {"_id": "1"}, partial(self._dl, "1")


class LargeFakeSource(FakeSource):
    """Fake source returning large documents"""

    name = "Large Fake"
    service_type = "large_fake"

    async def get_docs(self, filtering=None):
        for i in range(1001):
            doc_id = str(i + 1)
            yield {"_id": doc_id, "data": "big" * 4 * 1024}, partial(self._dl, doc_id)


class PremiumFake(FakeSource):
    service_type = "premium_fake"

    @classmethod
    def is_premium():
        return True


class FakeCheckpointingSource(BaseDataSource):
    """Reads in-memory tables page by page and yields a checkpoint after every page.

    A test sets the class attributes:
    - `tables`: `{table: {primary key: row}}`, read by full syncs
    - `changes`: `[(table, primary key, operation, row)]`, read by incremental syncs
    - `unreadable`: tables a full sync gives up on after their first page
    """

    name = "Fake checkpointing"
    service_type = "fake_checkpointing"
    incremental_sync_enabled = True
    checkpointing_enabled = True

    tables = {}
    changes = []
    unreadable = ()
    page_size = 2

    @classmethod
    def get_default_configuration(cls):
        return {}

    async def ping(self):
        pass

    def _doc(self, table, key, row):
        return {"_id": f"{table}-{key}", STREAM_FIELD: table} | row

    async def get_docs(self, filtering=None):
        for table, rows in self.tables.items():
            checkpoint = self.checkpoint(table)
            if checkpoint is not None and checkpoint.complete:
                continue

            last_key = checkpoint.state["key"] if checkpoint else 0
            while page := sorted(key for key in rows if key > last_key)[
                : self.page_size
            ]:
                for key in page:
                    yield self._doc(table, key, rows[key]), None
                last_key = page[-1]
                yield Checkpoint(table, {"key": last_key})
                if table in self.unreadable:
                    break
            else:
                yield Checkpoint(table, {"key": last_key}, complete=True)

    async def get_docs_incrementally(self, sync_cursor, filtering=None):
        for table in self.tables:
            checkpoint = self.checkpoint(table)
            offset = checkpoint.state.get("offset", 0) if checkpoint else 0
            for position, (changed_table, key, operation, row) in enumerate(
                self.changes
            ):
                if changed_table == table and position >= offset:
                    yield self._doc(table, key, row), None, operation
                    yield Checkpoint(table, {"offset": position + 1})
