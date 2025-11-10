# Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import config as cf
from aws_cdk import(
    aws_iam as iam,
    aws_iam as iam,
    aws_ec2 as ec2,
    aws_emrserverless as emrserverless,
    Environment
)
from constructs import Construct
from models.secure_datalake_props import SecureDatalakeProps


def create_emr_resources(
        scope: Construct, 
        props: SecureDatalakeProps, 
        vpc,  
        dynamdo_db_resources, 
        sdl_storage, 
        sns_topics,
        cdk_env:Environment
    ):

    
    emr_serverless_role = create_emr_serverless_role(scope, props,dynamdo_db_resources,sdl_storage,sns_topics,cdk_env)
    
    emr_sls = emrserverless.CfnApplication(
        scope,
        f"asl-etl-emrserverless",
        name="ASL_ETL_OCSF",
        release_label=cf.EMR_RELEASE_LABEL,
        type=cf.EMR_TYPE,
        architecture=cf.EMR_ARCH,
        # application behavior
        auto_start_configuration=emrserverless.CfnApplication.AutoStartConfigurationProperty(
            enabled=True,
        ),
        auto_stop_configuration=emrserverless.CfnApplication.AutoStopConfigurationProperty(
            enabled=True,
            idle_timeout_minutes=15
        ),
        # pre initialized capacity
        initial_capacity=[
            emrserverless.CfnApplication.InitialCapacityConfigKeyValuePairProperty(
                key="Driver",
                value=emrserverless.CfnApplication.InitialCapacityConfigProperty(
                    worker_configuration=emrserverless.CfnApplication.WorkerConfigurationProperty(
                        cpu=cf.DRIVER_CPU,
                        memory=cf.DRIVER_MEMORY,
                        disk=cf.DRIVER_DISK
                    ),
                    worker_count=cf.INITIAL_DRIVERS
                )
            ),
            emrserverless.CfnApplication.InitialCapacityConfigKeyValuePairProperty(
                key="Executor",
                value=emrserverless.CfnApplication.InitialCapacityConfigProperty(
                    worker_configuration=emrserverless.CfnApplication.WorkerConfigurationProperty(
                        cpu=cf.EXEC_CPU,
                        memory=cf.EXEC_MEMORY,
                        disk=cf.EXEC_DISK
                    ),
                    worker_count=cf.INITIAL_EXECS
                )
            ),
        ],
        # application limits
        maximum_capacity=emrserverless.CfnApplication.MaximumAllowedResourcesProperty(
            cpu=cf.MAX_CPU,
            memory=cf.MAX_MEM,
            disk=cf.MAX_DISK
        ),
        network_configuration=emrserverless.CfnApplication.NetworkConfigurationProperty(
            security_group_ids=vpc["SECURITY_GROUP_IDS"],
            subnet_ids=vpc["VPC"].select_subnets(subnet_type=ec2.SubnetType.PRIVATE_WITH_EGRESS).subnet_ids
        )
    )
    emr_sls.node.add_dependency(vpc["VPC"])

    return {"EMR_SERVERLESS":emr_sls, "EMR_SERVERLESS_ROLE":emr_serverless_role}

def create_emr_serverless_role(scope, props,dynamdo_db_resources,sdl_storage,sns_topics,cdk_env):
    emr_serverless_role = iam.Role(
        scope,
        id=props.emr_serverless_role,
        role_name=props.emr_serverless_role,
        assumed_by=iam.ServicePrincipal("emr-serverless.amazonaws.com"),
    )

    if cf.USING_ENHANCEMENT:
        emr_serverless_role.attach_inline_policy(
            iam.Policy(scope,f"asl-etl-emr-role-read-secret",
                statements=[
                    iam.PolicyStatement(
                        effect=iam.Effect.ALLOW,
                        resources=[
                            f"arn:aws:secretsmanager:{str(cdk_env.region)}:{str(cdk_env.account)}:secret:{cf.SECRET_ID}*"
                        ],
                        actions=[
                            "secretsmanager:GetSecretValue",
                        ],
                    )
                ]
        ))

    dynamdo_db_resources[props.attribute_mapping_table].grant_read_write_data(emr_serverless_role)
    dynamdo_db_resources[props.reference_table].grant_read_write_data(emr_serverless_role)
    dynamdo_db_resources[props.metadata_table].grant_read_write_data(emr_serverless_role)
    dynamdo_db_resources[props.run_status_table].grant_read_write_data(emr_serverless_role)
    dynamdo_db_resources[props.table_details_table].grant_read_write_data(emr_serverless_role)
    sdl_storage.artifacts_bucket.grant_read_write(emr_serverless_role)
    sdl_storage.target_bucket.grant_read_write(emr_serverless_role)
    sdl_storage.source_bucket.grant_read_write(emr_serverless_role)
    sns_topics[props.failure_sns_topic_name].grant_publish(emr_serverless_role)
    sns_topics[f"{props.failure_sns_topic_name}_kms_key"].grant(emr_serverless_role,'kms:Decrypt', 'kms:GenerateDataKey*')
    sns_topics[props.success_sns_topic_name].grant_publish(emr_serverless_role)
    sns_topics[f"{props.success_sns_topic_name}_kms_key"].grant(emr_serverless_role,'kms:Decrypt', 'kms:GenerateDataKey*')

    return emr_serverless_role