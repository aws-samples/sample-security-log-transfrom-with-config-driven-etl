# Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import logging
from aws_cdk import (
    aws_dynamodb as dynamodb,
    custom_resources as cr,
    aws_kms as kms,
    aws_iam as iam,
    RemovalPolicy
)
from constructs import Construct
from models.secure_datalake_props import SecureDatalakeProps


def create_dynamodb_table(
    scope: Construct,
    props: SecureDatalakeProps,
    kms_key: kms.Key,
    table_name: str,
    partition_key: str,
    sort_key: str,
):
    dynamodb_table = None
    
    dynamodb_table = dynamodb.Table(
        scope,
        f"{props.secure_datalake_name}_{table_name}",
        table_name=table_name,
        partition_key=dynamodb.Attribute(
            name=partition_key, type=dynamodb.AttributeType.STRING
        ),
        sort_key=dynamodb.Attribute(name=str(sort_key), type=dynamodb.AttributeType.STRING) if sort_key else None,
        encryption=dynamodb.TableEncryption.CUSTOMER_MANAGED,
        encryption_key=kms_key,
        removal_policy=RemovalPolicy.DESTROY,
        point_in_time_recovery=True,
        billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
    )

    return dynamodb_table


def create_dynamodb_tables(scope: Construct, props: SecureDatalakeProps):
    dynamodb_tables = {}
    kms_key = kms.Key(
        scope,
        f"kms_key_{props.secure_datalake_name}_{props.dynamodb_table_name}_key",
        alias=f"alias/{props.dynamodb_table_name}_key",
        enable_key_rotation=True,
    )

    dynamodb_table_configs = {
        props.attribute_mapping_table: {
            "partition_key": "source_log_type",
        },
        props.reference_table: {
            "partition_key": "class_name",
            "sort_key": "requirement", #string
        },
        props.run_status_table: {
            "partition_key": "job_name",
            "sort_key": "load_type", #string
        },
        props.metadata_table: {
            "partition_key": "source_log_type",
            "sort_key": "load_type", #string
        },
        props.table_details_table: {"partition_key": "table_type"},
    }

    for table_name in dynamodb_table_configs:
        partition_key = None
        sort_key = None
        if "partition_key" in dynamodb_table_configs[table_name]:
            partition_key = dynamodb_table_configs[table_name].get("partition_key")
        if "sort_key" in dynamodb_table_configs[table_name]:
            sort_key = dynamodb_table_configs[table_name].get("sort_key")
        if partition_key is not None:
            logging.info(
                "Creating DynamoDB Table with Name =[%s] partition_key=[%s] and sort_key=[%s]",
                table_name,
                partition_key,
                sort_key,
            )
            dynamodb_tables[table_name] = create_dynamodb_table(
                scope=scope,
                props=props,
                kms_key=kms_key,
                table_name=table_name,
                partition_key=partition_key,
                sort_key=sort_key,
            )
        else:
            logging.info("Cannot create Dynamo DB Table with out partition_key !!")

    # Custom resource to populate table_details_table
    custom_lambda_role = iam.Role(
        scope,
        f"ddb_lambda_populate_role",
        assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
        managed_policies=[
            iam.ManagedPolicy.from_aws_managed_policy_name(
                managed_policy_name="service-role/AWSLambdaBasicExecutionRole"
            )
        ]
    )
    dynamodb_tables[props.table_details_table].grant_read_write_data(custom_lambda_role)

    table_details_items = [
        { 
            "table_type" : { "S": "metadata"},
            "keys" : { "M": {"partition_key":{"S":"source_log_type"},"sort_key":{"S":"load_type"}}},
            "table_name":{ "S": props.metadata_table}
        },
        { 
            "table_type" : { "S": "run_status"},
            "keys" : { "M": {"partition_key":{"S":"job_name"},"sort_key":{"S":"load_type"}}},
            "table_name":{ "S": props.run_status_table}
        },
        { 
            "table_type" : { "S": "reference"},
            "keys" : { "M": {"partition_key":{"S":"class_name"},"sort_key":{"S":"requirement"}}},
            "table_name":{ "S": props.reference_table}
        },
        { 
            "table_type" : { "S": "mapping"},
            "keys" : { "M": {"partition_key":{"S":"source_log_type"} }},
            "table_name":{ "S": props.attribute_mapping_table}
        }
    ]
    table_deatails_requests = [{"PutRequest": { "Item": item }} for item in table_details_items]

    table_details_populate = cr.AwsCustomResource(scope,"PopulateTableDetails",
        on_create = cr.AwsSdkCall(
            service = "DynamoDB",
            action = "batchWriteItem",
            physical_resource_id = cr.PhysicalResourceId.of('initDDBTable'),
            parameters = {
                "RequestItems" : {
                    props.table_details_table : table_deatails_requests
                }
            },
        ),
        role = custom_lambda_role
    )
    
    
    return dynamodb_tables
