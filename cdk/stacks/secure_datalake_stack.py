# Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

from aws_cdk import Stack, Environment
import aws_cdk.aws_events as events
import aws_cdk.aws_s3 as s3
import aws_cdk.aws_s3_notifications as s3_notifications
from constructs import Construct
from aws_cdk import aws_stepfunctions as stepfunctions
from resources.secure_datalake_storage import SecureDatalakeStorage
from models.secure_datalake_props import SecureDatalakeProps
from resources.secure_datalake_dynamodb import create_dynamodb_tables
from resources.secure_datalake_glue import create_glue_resources
from resources.secure_datalake_eventbridge import (
    create_event_bridge_rules,
)
from resources.secure_datalake_lambda import create_lambda_functions
from resources.secure_datalake_stepfunction import (
    create_statemachine
)
from resources.secure_datalake_sns import create_sns_topic
from utils.ocsf_conversion_deployment import deploy_ocsf_conversion_etl
from utils.networking import create_networking_resources
from resources.secure_datalake_emr_serverless import create_emr_resources
import config as cf

class SecureDatalakeStack(Stack):
    def __init__(
        self, scope: Construct, construct_id: str, props: SecureDatalakeProps, cdk_env:Environment, **kwargs
    ):
        super().__init__(scope, construct_id, **kwargs)
        
        sdl_storage = SecureDatalakeStorage(
            scope=self,
            id = f"{props.secure_datalake_name}_storage",
            props = props,
            artifacts_bucket_name = props.artifact_bucket_name,
            source_bucket_name = props.source_bucket_name,
            cdk_env=cdk_env
        )

        # Create the Dynamo DB Table
        dynamdo_db_resources = create_dynamodb_tables(self, props)

        # Create the SNS Topic
        sns_topics = create_sns_topic(self, props)

        # networking
        vpc = create_networking_resources(self, props, cdk_env)
        # Create Lambda Functions
        lambda_resources = create_lambda_functions(
            self, props, dynamdo_db_resources, sdl_storage, sns_topics, vpc,cdk_env
        )

        # Add S3 Event Notification for Artifact Bucket.
        sdl_storage.artifacts_bucket.add_event_notification(
            s3.EventType.OBJECT_CREATED, 
            s3_notifications.LambdaDestination(lambda_resources[props.insert_metadata_ddb_function_name])
        )

        etl_deployment = deploy_ocsf_conversion_etl(self, props, cdk_env,sdl_storage.artifacts_bucket)
        etl_deployment.node.add_dependency(sdl_storage.artifacts_bucket)
        
        # Create the ETL Resources
        glue_resources = create_glue_resources(self, props, vpc,etl_deployment, dynamdo_db_resources, sdl_storage, sns_topics, cdk_env)
        emr_resources = create_emr_resources(self,props,vpc, dynamdo_db_resources, sdl_storage, sns_topics,cdk_env)

        sfn_state_machine = create_statemachine(
            self, props, lambda_resources, sns_topics, glue_resources['GLUE_JOB'].name, emr_resources, cdk_env
        )

        # Create Event Bridge Rules
        event_bridge_rules = create_event_bridge_rules(
            self, props, state_machine=sfn_state_machine
        )