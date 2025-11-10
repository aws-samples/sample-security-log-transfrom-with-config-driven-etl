# Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

from dataclasses import dataclass, field
from typing import List, Dict
from aws_cdk import aws_s3 as s3
import config as cf
import json

@dataclass
class SecureDatalakeProps:
    
    create_s3_buckets: bool
    account_id:str = ""
    region:str = ""
    failure_sns_topic_name: str = "failure_notification_topic"
    success_sns_topic_name: str = "success_notification_topic"
    dynamodb_table_name: str = "sdl_table"

    preprocessor_lambda_function_name: str = "datalake_preprocessor"
    preprocessor_lambda_handler_name: str = "asl-etl-framework-preprocessor.lambda_handler"

    insert_metadata_ddb_function_name: str = "insert_metadata_ddb"
    insert_metadata_ddb_handler_name: str = "lambda_function.lambda_handler"

    update_mapping_ddb_function_name: str = "update-mapping-ddb"
    update_mapping_ddb_handler_name: str = "update-mapping-ddb.lambda_handler"

    update_reference_ddb_function_name: str = "update-reference-ddb"
    update_reference_ddb_handler_name: str = "update-reference-ddb.lambda_handler"

    secure_datalake_name: str = cf.SECURE_DATALAKE_NAME
    artifact_bucket_name: str = f"secure-datalake-artifacts-{cf.ACCOUNT_ID}-{cf.REGION_NAME}"
    target_bucket_name: str = cf.SDL_TARGET_BUCKET_NAME
    source_bucket_name: str = f"secure-datalake-source-logs-{cf.ACCOUNT_ID}-{cf.REGION_NAME}"
    step_function_name: str = "secure_datalake_stepfunction"
    glue_job_name: str = f"{secure_datalake_name}-init-ocsf-conversion"
    # dynamodb
    attribute_mapping_table: str = cf.ATTRIBUTE_MAPPING_TABLE
    reference_table: str = cf.REFERENCE_TABLE
    run_status_table: str = cf.RUN_STATUS_TABLE
    metadata_table: str = cf.METADATA_TABLE
    table_details_table: str = cf.TABLE_DETAILS_TABLE

    artifact_inventory_prefix: str = "inventory_prefix"
    emr_serverless_role:str = "asl-etl-emr-serverless-role"
    glue_role:str = "asl-etl-glue-role"
    event_bridge_rule_sources: List[Dict] = field(init=False)
    awssdk_pandas_layer_arn: str = field(init=False)

    def __post_init__(self):
        eb_rule = cf.EVENTBRIDGE_RULE
        eb_rule["asl_job_name"] = self.glue_job_name
        # eb_payload = {"source_security_log":eb_rule}
        cron = f"cron({cf.CRON_SCHEDULE})"
        eb_payload_string = json.dumps(eb_rule)
        
        self.event_bridge_rule_sources = [
            {
                "source_name": "redshift_historical_1",
                "cron_expression": cron,
                "payload": eb_payload_string,
            },
        ]
        
        self.awssdk_pandas_layer_arn = cf.AWS_SDK_PANDAS_ARNS[self.region]
