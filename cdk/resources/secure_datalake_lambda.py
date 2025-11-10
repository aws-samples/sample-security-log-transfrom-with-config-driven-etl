# Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

from aws_cdk import(
    Duration,
    aws_lambda,
    aws_dynamodb as dynamodb,
    aws_iam as iam,
    aws_kms as kms,
    aws_sqs as sqs,
    aws_ec2 as ec2
)
import os
import config as cf
from constructs import Construct
from models.secure_datalake_props import SecureDatalakeProps



def create_lambda_function(
    scope: Construct,
    props: SecureDatalakeProps,
    function_name: str,
    lambda_handler_name: str,
    path: str,
    lambda_layers: list,
    vpc,
    security_groups,
    cdk_env,
    retry_attempts: int = 2,
    timeout_seconds:int =3,
    
):
    handler = "index.lambda_handler"
    if lambda_handler_name is not None:
        handler = lambda_handler_name
    
    kms_key = kms.Key(
        scope,
        f"kms_key_{props.secure_datalake_name}_lambda_{function_name}_key",
        alias=f"alias/lambda_{function_name}_key",
        enable_key_rotation=True,
    )
    queue = sqs.Queue(
        scope,
        f"{props.secure_datalake_name}_lambda_{function_name}_dlq",
        encryption_master_key=kms_key,
        enforce_ssl=True,
    )

    lambda_role = iam.Role(
        scope,
        f"lambda_execution_role_{function_name}",
        assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
        managed_policies=[
            iam.ManagedPolicy.from_aws_managed_policy_name(
                managed_policy_name="service-role/AWSLambdaBasicExecutionRole"
            ),
            iam.ManagedPolicy.from_aws_managed_policy_name(
                managed_policy_name="service-role/AWSLambdaVPCAccessExecutionRole"
            )
        ]
    )

    lambda_function = aws_lambda.Function(
        scope,
        f"lambda_{props.secure_datalake_name}_{function_name}",
        code=aws_lambda.Code.from_asset(path),
        handler=handler,
        runtime=aws_lambda.Runtime.PYTHON_3_9,
        function_name=f"{props.secure_datalake_name}_{function_name}",
        memory_size=1024,
        dead_letter_queue=queue,
        dead_letter_queue_enabled=True,
        timeout=Duration.seconds(timeout_seconds),
        retry_attempts=retry_attempts,
        role=lambda_role,
        layers=lambda_layers,
        vpc=vpc,
        vpc_subnets = ec2.SubnetSelection(subnet_type=ec2.SubnetType.PRIVATE_WITH_EGRESS),
        security_groups=security_groups
    )


    lambda_function.add_environment("account_id",props.account_id)
    lambda_function.add_environment("region_name",props.region)
    lambda_function.add_environment("asl_status_table",props.run_status_table)
    lambda_function.add_environment("ddb_lookup_table",props.table_details_table)
    lambda_function.add_environment("ddb_mapping_table",props.attribute_mapping_table)
    lambda_function.add_environment("ddb_metadata_table",props.metadata_table)
    lambda_function.add_environment("ddb_reference_table",props.reference_table)
    lambda_function.add_environment("sns_topic_arn",f"arn:aws:sns:{str(cdk_env.region)}:{str(cdk_env.account)}:{props.failure_sns_topic_name}")


    return lambda_function


def create_insert_metadata_ddb_lambda(
    scope: Construct, props: SecureDatalakeProps, lambda_layers,  sdl_storage, dynamdo_db_resources, sns_topics,vpc,security_groups,cdk_env
):
    ##  Insert Metadata DDB
    insert_metadata_ddb_lambda_handler = "lambda_function.lambda_handler"
    if props.insert_metadata_ddb_handler_name is not None:
        insert_metadata_ddb_lambda_handler = props.insert_metadata_ddb_handler_name
    insert_metadata_ddb_lambda = create_lambda_function(
        scope,
        props,
        props.insert_metadata_ddb_function_name,
        insert_metadata_ddb_lambda_handler,
        os.path.join(cf.PATH_SRC,"lambda/insert-metadata-ddb"),
        lambda_layers,
        vpc,
        security_groups,
        cdk_env,
        retry_attempts=0,
        timeout_seconds=15*60
    )

    insert_metadata_ddb_lambda.add_environment(
        "dynamodb_metadata_table_name", props.metadata_table
    )

    insert_metadata_ddb_lambda.add_environment(
        "update_mapping_lambda_function_name",
        f"{props.secure_datalake_name}_{props.update_mapping_ddb_function_name}",
    )

    sns_topics[props.failure_sns_topic_name].grant_publish(insert_metadata_ddb_lambda)
    sns_topics[f"{props.failure_sns_topic_name}_kms_key"].grant(insert_metadata_ddb_lambda,'kms:Decrypt', 'kms:GenerateDataKey*')
    dynamdo_db_resources[props.metadata_table].grant_read_write_data(insert_metadata_ddb_lambda)
    sdl_storage.artifacts_bucket.grant_read_write(insert_metadata_ddb_lambda)
    sdl_storage.target_bucket.grant_read_write(insert_metadata_ddb_lambda)
    sdl_storage.source_bucket.grant_read_write(insert_metadata_ddb_lambda)
    # needs to call update mapping lambda

    return insert_metadata_ddb_lambda


def create_preprocessor_lambda(
    scope: Construct, props: SecureDatalakeProps, lambda_layers, sdl_storage, dynamdo_db_resources, sns_topics,vpc,security_groups,cdk_env
):
    preprocessor_lambda_handler = "index.lambda_handler"
    if props.preprocessor_lambda_handler_name is not None:
        preprocessor_lambda_handler = props.preprocessor_lambda_handler_name
    preprocessor_lambda = create_lambda_function(
        scope,
        props,
        props.preprocessor_lambda_function_name,
        preprocessor_lambda_handler,
        os.path.join(cf.PATH_SRC,"lambda/preprocessor"),
        lambda_layers,
        vpc,
        security_groups,
        cdk_env,
        timeout_seconds=15*60
    )

    sns_topics[props.failure_sns_topic_name].grant_publish(preprocessor_lambda)
    sns_topics[f"{props.failure_sns_topic_name}_kms_key"].grant(preprocessor_lambda,'kms:Decrypt', 'kms:GenerateDataKey*')
    dynamdo_db_resources[props.attribute_mapping_table].grant_read_write_data(preprocessor_lambda)
    dynamdo_db_resources[props.metadata_table].grant_read_write_data(preprocessor_lambda)
    dynamdo_db_resources[props.run_status_table].grant_read_write_data(preprocessor_lambda)
    dynamdo_db_resources[props.table_details_table].grant_read_write_data(preprocessor_lambda)

    return preprocessor_lambda

def create_update_mapping_ddb_lambda(scope, props, lambda_layers, sdl_storage, dynamdo_db_resources, sns_topics,vpc,security_groups,cdk_env):
    #  Update Mapping DDB
    update_mapping_ddb_handler_name = "lambda_function.lambda_handler"
    if props.update_mapping_ddb_handler_name is not None:
        update_mapping_ddb_handler_name = props.update_mapping_ddb_handler_name
    update_mapping_ddb_lambda = create_lambda_function(
        scope,
        props,
        props.update_mapping_ddb_function_name,
        update_mapping_ddb_handler_name,
        os.path.join(cf.PATH_SRC,"lambda/update-mapping-ddb"),
        lambda_layers,
        vpc,
        security_groups,
        cdk_env,
        retry_attempts=0,
        timeout_seconds=15*60
    )

    dynamdo_db_resources[props.attribute_mapping_table].grant_read_write_data(update_mapping_ddb_lambda)
    dynamdo_db_resources[props.reference_table].grant_read_write_data(update_mapping_ddb_lambda)
    sns_topics[props.failure_sns_topic_name].grant_publish(update_mapping_ddb_lambda)
    sns_topics[f"{props.failure_sns_topic_name}_kms_key"].grant(update_mapping_ddb_lambda,'kms:Decrypt', 'kms:GenerateDataKey*')
    sdl_storage.artifacts_bucket.grant_read(update_mapping_ddb_lambda)

    return update_mapping_ddb_lambda


def create_update_reference_ddb_lambda(
    scope, props, lambda_layers, sdl_storage, dynamdo_db_resources, sns_topics,vpc,security_groups,cdk_env
):
    #  Update Reference DDB
    update_reference_ddb_handler_name = "lambda_function.lambda_handler"
    if props.update_reference_ddb_handler_name is not None:
        update_reference_ddb_handler_name = props.update_reference_ddb_handler_name
    update_reference_ddb_lambda = create_lambda_function(
        scope,
        props,
        props.update_reference_ddb_function_name,
        update_reference_ddb_handler_name,
        os.path.join(cf.PATH_SRC,"lambda/update-reference-ddb"),
        lambda_layers,
        vpc,
        security_groups,
        cdk_env,
        timeout_seconds=15*60
    )
    update_reference_ddb_lambda.add_environment("class_names", cf.CLASS_NAMES)
    update_reference_ddb_lambda.add_environment("ocsf_api_version", cf.OCSF_API_VERSION)

    dynamdo_db_resources[props.reference_table].grant_read_write_data(update_reference_ddb_lambda)
    sns_topics[props.failure_sns_topic_name].grant_publish(update_reference_ddb_lambda)
    sns_topics[f"{props.failure_sns_topic_name}_kms_key"].grant(update_reference_ddb_lambda,'kms:Decrypt', 'kms:GenerateDataKey*')
    
    return update_reference_ddb_lambda



def create_lambda_functions(
    scope: Construct, props: SecureDatalakeProps, dynamdo_db_resources, sdl_storage, sns_topics, vpc,cdk_env
):
    security_groups=[ec2.SecurityGroup.from_security_group_id(scope,f"asl-etl-lambda-sg-{str(idx)}",sg,mutable=False) for idx,sg in enumerate(vpc["SECURITY_GROUP_IDS"])]
    vpc=vpc["VPC"]
    lambda_layers = []
    awssdk_pandas_layer = aws_lambda.LayerVersion.from_layer_version_arn(
        scope, id="awssdk_pandas_layer", layer_version_arn=props.awssdk_pandas_layer_arn
    )
    lambda_layers.append(awssdk_pandas_layer)

    preprocessor_lambda = create_preprocessor_lambda(scope, props, lambda_layers, sdl_storage, dynamdo_db_resources, sns_topics,vpc,security_groups,cdk_env)
    insert_metadata_ddb_lambda = create_insert_metadata_ddb_lambda(scope, props, lambda_layers, sdl_storage, dynamdo_db_resources, sns_topics,vpc,security_groups,cdk_env)
    update_mapping_ddb_lambda = create_update_mapping_ddb_lambda(scope, props, lambda_layers, sdl_storage, dynamdo_db_resources, sns_topics,vpc,security_groups,cdk_env)
    update_reference_ddb_lambda = create_update_reference_ddb_lambda(scope, props, lambda_layers, sdl_storage, dynamdo_db_resources, sns_topics,vpc,security_groups,cdk_env)

    update_mapping_ddb_lambda.grant_invoke(insert_metadata_ddb_lambda)
    
    lambda_functions = {
        props.insert_metadata_ddb_function_name : insert_metadata_ddb_lambda,
        props.update_mapping_ddb_function_name : update_mapping_ddb_lambda,
        props.preprocessor_lambda_function_name : preprocessor_lambda,
        props.update_reference_ddb_function_name : update_reference_ddb_lambda
    }

    return lambda_functions
