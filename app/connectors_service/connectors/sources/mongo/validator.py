#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import fastjsonschema
from connectors_sdk.filtering.validation import (
    AdvancedRulesValidator,
    SyncRuleValidationResult,
)
from fastjsonschema import JsonSchemaValueException

WRITE_STAGES = ("$out", "$merge")
SUB_PIPELINE_STAGES = ("$lookup", "$unionWith")


class MongoAdvancedRulesValidator(AdvancedRulesValidator):
    """
    Validate advanced rules for MongoDB, so that they're adhering to the motor asyncio API (see: https://motor.readthedocs.io/en/stable/api-asyncio/asyncio_motor_collection.html)
    """

    # see: https://motor.readthedocs.io/en/stable/api-asyncio/asyncio_motor_collection.html#motor.motor_asyncio.AsyncIOMotorCollection.aggregate
    AGGREGATE_SCHEMA_DEFINITION = {
        "type": "object",
        "properties": {
            "allowDiskUse": {"type": "boolean"},
            "maxTimeMS": {"type": "integer"},
            "batchSize": {"type": "integer"},
            "let": {"type": "object"},
            "pipeline": {"type": "array", "minItems": 1},
        },
        "additionalProperties": False,
    }

    # see: https://pymongo.readthedocs.io/en/4.3.2/api/pymongo/collection.html#pymongo.collection.Collection.find
    FIND_SCHEMA_DEFINITION = {
        "type": "object",
        "properties": {
            "filter": {"type": "object"},
            "projection": {"type": ["array", "object"], "minItems": 1},
            "skip": {"type": "integer"},
            "limit": {"type": "integer"},
            "no_cursor_timeout": {"type": "boolean"},
            "allow_partial_results": {"type": "boolean"},
            "batch_size": {"type": "integer"},
            "return_key": {"type": "boolean"},
            "show_record_id": {"type": "boolean"},
            "max_time_ms": {"type": "integer"},
            "allow_disk_use": {"type": "boolean"},
        },
        "additionalProperties": False,
    }

    SCHEMA_DEFINITION = {
        "type": "object",
        "properties": {
            "aggregate": AGGREGATE_SCHEMA_DEFINITION,
            "find": FIND_SCHEMA_DEFINITION,
        },
        "additionalProperties": False,
        # at most one property -> only "aggregate" OR "find" allowed
        "maxProperties": 1,
    }

    SCHEMA = fastjsonschema.compile(definition=SCHEMA_DEFINITION)

    async def validate(self, advanced_rules):
        try:
            MongoAdvancedRulesValidator.SCHEMA(advanced_rules)  # pyright: ignore[reportCallIssue]

            if advanced_rules.get("find", {}).get("allow_partial_results"):
                return SyncRuleValidationResult(
                    rule_id=SyncRuleValidationResult.ADVANCED_RULES,
                    is_valid=False,
                    validation_message="'allow_partial_results' is not supported in 'find': documents on a shard that is unavailable would be missing from the sync and deleted from the index.",
                )

            pipeline = advanced_rules.get("aggregate", {}).get("pipeline", [])
            write_stage = next(self._write_stages(pipeline), None)
            if write_stage is not None:
                return SyncRuleValidationResult(
                    rule_id=SyncRuleValidationResult.ADVANCED_RULES,
                    is_valid=False,
                    validation_message=f"'{write_stage}' is not supported in an 'aggregate' pipeline: it writes to the source database.",
                )

            return SyncRuleValidationResult.valid_result(
                rule_id=SyncRuleValidationResult.ADVANCED_RULES
            )
        except JsonSchemaValueException as e:
            return SyncRuleValidationResult(
                rule_id=SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=e.message,
            )

    def _write_stages(self, pipeline):
        """Yields the stages of a pipeline and of its sub-pipelines that write to a collection."""
        if not isinstance(pipeline, list):
            return

        for stage in pipeline:
            if not isinstance(stage, dict):
                continue
            for name, definition in stage.items():
                if name in WRITE_STAGES:
                    yield name
                elif name == "$facet" and isinstance(definition, dict):
                    for sub_pipeline in definition.values():
                        yield from self._write_stages(sub_pipeline)
                elif name in SUB_PIPELINE_STAGES and isinstance(definition, dict):
                    yield from self._write_stages(definition.get("pipeline"))
