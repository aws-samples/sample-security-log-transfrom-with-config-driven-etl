# Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import logging
import aws_cdk as aws_cdk
from aws_cdk import (
    aws_iam as iam,
    aws_kms as kms,
    aws_s3 as s3,
    RemovalPolicy, 
    Environment
)
from cdk_nag import NagSuppressions
from constructs import Construct
from models.secure_datalake_props import SecureDatalakeProps
import config as cf

class SecureDatalakeStorage(Construct):

    def __init__(
        self,
        scope: Construct,
        id: str,
        props: SecureDatalakeProps,
        artifacts_bucket_name:str,
        source_bucket_name:str,
        cdk_env: Environment,
        **kwargs,
    ):
        super().__init__(scope, id, **kwargs)

        kms_log_group_policy = iam.PolicyStatement(
            effect=iam.Effect.ALLOW,
            actions=[
                "kms:Encrypt*",
                "kms:Decrypt*",
                "kms:ReEncrypt*",
                "kms:GenerateDataKey*",
                "kms:Describe*",
            ],
            resources=["*"],
            principals=[iam.ServicePrincipal(f"logs.{str(cdk_env.region)}.amazonaws.com")],
        )

        kms_log_group_policy.add_condition(
            "ArnEquals",
            {
                "kms:EncryptionContext:aws:logs:arn": f"arn:aws:logs:{str(cdk_env.region)}:{str(cdk_env.account)}:*"
            },
        )

        artifacts_bucket_key = kms.Key(
            self,
            f"artifacts-bucket-key",
            alias=f"alias/{artifacts_bucket_name}_key",
            enable_key_rotation=True,
        )
        artifacts_bucket_key.grant_encrypt_decrypt(iam.ServicePrincipal("s3.amazonaws.com"))
        artifacts_bucket_key.add_to_resource_policy(kms_log_group_policy)

        artifacts_bucket = s3.Bucket(
            self,"artifacts-bucket",
            bucket_name=artifacts_bucket_name,
            encryption=s3.BucketEncryption.KMS,
            encryption_key=artifacts_bucket_key,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            versioned=True,
            enforce_ssl=True,
            removal_policy=RemovalPolicy.DESTROY,
        )

        source_bucket_kms = kms.Key(
            self,
            f"inventory-bucket-key",
            alias=f"alias/{source_bucket_name}_key",
            enable_key_rotation=True,
        )
        source_bucket_kms.grant_encrypt_decrypt(iam.ServicePrincipal("s3.amazonaws.com"))
        source_bucket_kms.add_to_resource_policy(kms_log_group_policy)

        source_bucket = s3.Bucket(
            self,f"inventory-bucket",
            bucket_name=source_bucket_name,
            encryption=s3.BucketEncryption.KMS,
            encryption_key=source_bucket_kms,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            versioned=True,
            enforce_ssl=True,
            removal_policy=RemovalPolicy.DESTROY,
        )

        if cf.CREATE_TARGET_BUCKET:
            target_bucket = s3.Bucket(
                self,"target-bucket",
                bucket_name=cf.SDL_TARGET_BUCKET_NAME,
                encryption=s3.BucketEncryption.S3_MANAGED,
                block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
                versioned=True,
                enforce_ssl=True,
                removal_policy=RemovalPolicy.DESTROY,
            )        
        else:
            target_bucket = s3.Bucket.from_bucket_name(self,f"target-bucket",bucket_name=cf.SDL_TARGET_BUCKET_NAME)

        NagSuppressions.add_resource_suppressions(source_bucket,[
            {"id":"AwsSolutions-S1","reason":"Disable access logging by default, users are advised to turn on if required for their needs"}
        ])
        NagSuppressions.add_resource_suppressions(artifacts_bucket,[
            {"id":"AwsSolutions-S1","reason":"Disable access logging by default, users are advised to turn on if required for their needs"}
        ])
        NagSuppressions.add_resource_suppressions(target_bucket,[
            {"id":"AwsSolutions-S1","reason":"Disable access logging by default, users are advised to turn on if required for their needs"}
        ])


        # exports
        self.artifacts_bucket_kms_key = artifacts_bucket_key
        self.source_bucket_kms_key = source_bucket_kms
        self.artifacts_bucket = artifacts_bucket
        self.source_bucket = source_bucket
        self.target_bucket = target_bucket

