# Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import os
import config as cf
from aws_cdk import (
    Environment,
    aws_stepfunctions as stepfunctions,
    aws_iam as iam,
    aws_logs as logs,
    RemovalPolicy
)

from constructs import Construct
from models.secure_datalake_props import SecureDatalakeProps


def create_statemachine(
    scope: Construct,
    props: SecureDatalakeProps,
    lambda_resources,
    sns_topics,
    glue_job_name,
    emr_resources,
    cdk_env:Environment
):

    cfn_state_machine = None
    artifact_bucket_name=props.artifact_bucket_name
    extra_python_paths = [f"s3://{artifact_bucket_name}/library/{mod}"for mod in cf.GLUE_EXTRA_PYTHON_MODULES]
    glue_script_s3_url = f"s3://{artifact_bucket_name}/library/{cf.OCSF_CONVERSION_SCRIPT}"
    mysql_jar_s3_url = f"s3://{artifact_bucket_name}/library/jars/{cf.MYSQL_JAR}"

    statemachine_role = __create_statemachine_role(
        scope,
        props,
        lambda_resources,
        glue_job_name,
        emr_resources,
        sns_topics,
        cdk_env
    )

    sfn_log_group = logs.LogGroup(
        scope,
        "asl_etl_sfn_log_group",
        log_group_name="/asl-etl/statemachine",
        removal_policy=RemovalPolicy.DESTROY
    )
    sfn_log_group.grant_read(statemachine_role)
    sfn_log_group.grant_write(statemachine_role)

    with open(os.path.join(cf.PATH_SRC,"stepfunction/step-function.json"), "r") as file:
        
        step_function_content = file.read()

        account_id = str(cdk_env.account)
        region = str(cdk_env.region)

        spark_submit_params = cf.SPARK_SUBMIT_PARAMS.format(
            EXTRA_PY_FILES_S3_URLS=','.join(extra_python_paths),
            MYSQL_JAR_S3_URL=mysql_jar_s3_url
        ).replace("\n","")

        entry_point_args_states_array = cf.ENTRY_POINT_ARGS_STATES_ARRAY.format(
            DDB_LOOKUP_TABLE=props.table_details_table,
            ASL_STATUS_TABLE=props.run_status_table,
            DDB_REFERENCE_TABLE = props.reference_table,
            DDB_METADATA_TABLE = props.metadata_table,
            DDB_MAPPING_TABLE = props.attribute_mapping_table,
            REGION=region,
            ACCOUNT_ID=account_id,
            FAILURE_SNS_ARN=sns_topics[props.failure_sns_topic_name].topic_arn
        ).replace("\n","")

        subs = {
            "<<ACCOUNT_ID>>": account_id,
            "<<REGION>>": region,
            "<<PREPROCESSOR_LAMBDA>>": lambda_resources[props.preprocessor_lambda_function_name].function_arn,
            "<<SUCCESS_SNS_ARN>>": sns_topics[props.success_sns_topic_name].topic_arn,
            "<<FAILURE_SNS_ARN>>": sns_topics[props.failure_sns_topic_name].topic_arn,
            "<<DDB_LOOKUP_TABLE>>": props.table_details_table,
            "<<DDB_MAPPING_TABLE>>": props.attribute_mapping_table,
            "<<DDB_METADATA_TABLE>>": props.metadata_table,
            "<<DDB_REFERENCE_TABLE>>": props.reference_table,
            "<<ASL_STATUS_TABLE>>": props.run_status_table,
            "<<OCSF_CONVERSION_ETL_ENTRYPOINT>>": glue_script_s3_url,
            "<<EMR_EXECUTION_ARN>>": emr_resources["EMR_SERVERLESS_ROLE"].role_arn,
            "<<EMR_SERVERLESS_APP_ID>>": emr_resources["EMR_SERVERLESS"].attr_application_id,
            "<<EMR_SPARK_SUBMIT_PARAMS>>": spark_submit_params,
            "<<EMR_ENTRYPOINT_ARG_STATES_ARRAY>>": entry_point_args_states_array
        }

        for k,v in subs.items():
            step_function_content = step_function_content.replace(k,v)

        cfn_state_machine = stepfunctions.StateMachine(
            scope,
            f"{props.secure_datalake_name}_cfn_statemachine",
            role=statemachine_role,
            definition_body = stepfunctions.DefinitionBody.from_string(step_function_content),
            state_machine_name=props.step_function_name,
            tracing_enabled=True,
            logs=stepfunctions.LogOptions(
                destination=sfn_log_group,
                level=stepfunctions.LogLevel.ALL
            )
        )

    return cfn_state_machine

def __create_statemachine_role(
    scope: Construct,
    props: SecureDatalakeProps,
    lambda_resources,
    glue_job_name,
    emr_resources,
    sns_topics,
    cdk_env
):
    statemachine_role = iam.Role(
        scope,
        f"{props.secure_datalake_name}_stepfunction_role",
        assumed_by=iam.ServicePrincipal("states.amazonaws.com"),
        description="IAM Role used by Step Function",
        role_name=f"{props.secure_datalake_name}_stepfunction_role",
    )

    # Glue job invoke
    if glue_job_name is not None:
        statemachine_role.attach_inline_policy(
            iam.Policy(scope,f"asl-etl-state-machine-glue-invoke",
                statements=[
                    iam.PolicyStatement(
                        actions=["glue:StartJobRun","glue:GetJobRun","glue:BatchStopJobRun","glue:GetJobRuns"],
                        resources=[f"arn:aws:glue:{str(cdk_env.region)}:{str(cdk_env.account)}:job/{glue_job_name}"],
                    )
                ]
        ))

    # Lambda invoke
    if lambda_resources is not None:
        lambda_resources[props.insert_metadata_ddb_function_name].grant_invoke(statemachine_role)
        lambda_resources[props.update_mapping_ddb_function_name].grant_invoke(statemachine_role)
        lambda_resources[props.preprocessor_lambda_function_name].grant_invoke(statemachine_role)
        lambda_resources[props.update_reference_ddb_function_name].grant_invoke(statemachine_role)


    # EMR Serverless
    if emr_resources is not None:
        statemachine_role.attach_inline_policy(
            iam.Policy(scope,f"asl-etl-state-machine-emr-exec",
                statements=[
                    iam.PolicyStatement(
                        effect=iam.Effect.ALLOW,
                        resources=[
                            f"arn:aws:emr-serverless:{str(cdk_env.region)}:{str(cdk_env.account)}:/applications/{emr_resources['EMR_SERVERLESS'].attr_application_id}",
                            f"arn:aws:emr-serverless:{str(cdk_env.region)}:{str(cdk_env.account)}:/applications/{emr_resources['EMR_SERVERLESS'].attr_application_id}/jobruns/*"
                        ],
                        actions=[
                            "emr-serverless:GetJobRun","emr-serverless:StartJobRun"
                        ],
                    ),
                    iam.PolicyStatement(
                        effect=iam.Effect.ALLOW,
                        resources=[
                            emr_resources["EMR_SERVERLESS_ROLE"].role_arn
                        ],
                        actions=[
                            "iam:GetRole","iam:PassRole"
                        ],
                    )
                ]
        ))

    # SNS topics
    sns_topics[props.failure_sns_topic_name].grant_publish(statemachine_role)
    sns_topics[f"{props.failure_sns_topic_name}_kms_key"].grant(statemachine_role,'kms:Decrypt', 'kms:GenerateDataKey*')
    sns_topics[props.success_sns_topic_name].grant_publish(statemachine_role)
    sns_topics[f"{props.success_sns_topic_name}_kms_key"].grant(statemachine_role,'kms:Decrypt', 'kms:GenerateDataKey*')

    # State machine write
    statemachine_role.attach_inline_policy(
        iam.Policy(scope,f"asl-etl-state-machine-write",
            statements=[
                iam.PolicyStatement(
                    effect=iam.Effect.ALLOW,
                    resources=[
                        f"arn:aws:states:{str(cdk_env.region)}:{str(cdk_env.account)}:stateMachine:{props.step_function_name}*"
                    ],
                    actions=[
                        "states:StartExecution","states:UpdateStateMachine"
                    ],
                )
            ]
    ))

    return statemachine_role
