#!/usr/bin/env python3
# Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0


import aws_cdk as cdk
from stacks.secure_datalake_stack import SecureDatalakeStack
from models.secure_datalake_props import SecureDatalakeProps
from cdk_nag import AwsSolutionsChecks, NagSuppressions
from config import ENV_MAIN

app = cdk.App()
cdk.Aspects.of(app).add(AwsSolutionsChecks(verbose=True))

cdk_nag_suppresions = [
    {
        "id":"CdkNagValidationFailure",
        "reason":"Suppress validation failures when intrinsic functions are passed instead of an ID. \
            Include suppression at stack level as exporting/importing resources across modules results in intinsic function use accross files."
    },
    {
        "id": "AwsSolutions-L1", 
        "reason": "Use Python Runtime 3.9 for created Lambda functions, latest not needed. Include\
            suppression at stack level as warning is also thrown for Lambda created as part of s3.BucketDeployment. \
            Resource level suppression there still results in warning as the Lambda resource created there cannot be modified."
    },
    {
        "id": "AwsSolutions-IAM5",
        "reason": "Reviewed wildcard access. Built in cdk 'grant' functions provides necessary permissions for S3 buckets created in the solution,\
              KMS keys, and cdk assets buckets. Include as stack level suppression as grant functions are used across majority of the modules.",
    },
    {
        "id": "AwsSolutions-IAM4", 
        "reason": "Use AWS Managed roles for Lambdas - AWSLambdaBasicExecutionRole and AWSLambdaVPCAccessExecutionRole. \
            Include as stack level suppression as warning is also thrown for resources that can't be modified directly - Lambas \
            created via s3.BucketDeployment and BucketNotificationsHandler"
    }
]

props = SecureDatalakeProps(
    create_s3_buckets=True,
    account_id=str(ENV_MAIN.account),
    region = str(ENV_MAIN.region)
)

secure_datalake_stack = SecureDatalakeStack(
    app, "SecureDatalakeStack", props, cdk_env=ENV_MAIN
)

NagSuppressions.add_stack_suppressions(
    stack=secure_datalake_stack,
    suppressions=cdk_nag_suppresions,
    apply_to_nested_stacks=True,
)

app.synth()

