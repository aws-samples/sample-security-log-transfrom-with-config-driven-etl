# Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import logging

from aws_cdk import(
    aws_sns as sns,
    aws_kms as kms
)
from constructs import Construct
from models.secure_datalake_props import SecureDatalakeProps


def create_sns_topic(scope: Construct, props: SecureDatalakeProps):
    failure_kms_key = kms.Key(
        scope,
        f"kms_key_{props.secure_datalake_name}_{props.failure_sns_topic_name}_key",
        alias=f"alias/{props.failure_sns_topic_name}_key",
        enable_key_rotation=True,
    )

    failure_sns_topic = sns.Topic(
        scope,
        f"sns_topic_failure_{props.secure_datalake_name}",
        topic_name=props.failure_sns_topic_name,
        master_key=failure_kms_key,
    )

    success_kms_key = kms.Key(
        scope,
        f"kms_key_{props.secure_datalake_name}_{props.success_sns_topic_name}_key",
        alias=f"alias/{props.success_sns_topic_name}_key",
        enable_key_rotation=True,
    )

    success_sns_topic = sns.Topic(
        scope,
        f"sns_topic_success_{props.secure_datalake_name}",
        topic_name=props.success_sns_topic_name,
        master_key=success_kms_key,
    )

    return {props.failure_sns_topic_name:failure_sns_topic,
            f"{props.failure_sns_topic_name}_kms_key":failure_kms_key,
            props.success_sns_topic_name:success_sns_topic,
            f"{props.success_sns_topic_name}_kms_key":success_kms_key,}


