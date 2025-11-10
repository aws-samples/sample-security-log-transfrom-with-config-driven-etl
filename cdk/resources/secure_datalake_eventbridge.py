# Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import logging
import json
import aws_cdk as cdk
from aws_cdk import (
    aws_sqs as sqs,
    aws_iam as iam,
    aws_kms as kms,
    aws_stepfunctions as sfn,
    aws_events as events,
    aws_events_targets as events_targets
)
from constructs import Construct
from models.secure_datalake_props import SecureDatalakeProps
from cdk_nag import NagSuppressions


def create_event_bridge_rules(
    scope: Construct, props: SecureDatalakeProps, state_machine
):

    event_bridge_rules = []
    for rule_source in props.event_bridge_rule_sources:
        source_name = rule_source["source_name"]
        expression = rule_source["cron_expression"]
        event_payload = rule_source["payload"]
        event_bridge_rule = create_event_bridge_rule(
            scope, props, state_machine, source_name, expression, event_payload
        )
        event_bridge_rules.append(event_bridge_rule)
    return event_bridge_rules


def create_event_bridge_rule(
    scope: Construct,
    props: SecureDatalakeProps,
    state_machine: sfn.StateMachine,
    source_name: str,
    expression: str,
    event_payload: str,
):
    rule = events.Rule(
        scope,
        f"{props.secure_datalake_name}_event_bridge_rule_{source_name}",
        schedule=events.Schedule.expression(expression) if expression!=None else None,
        enabled=False
    )

    kms_key = kms.Key(
        scope,
        f"kms_key_{props.secure_datalake_name}_event_bridge_rule_{source_name}_key",
        alias=f"alias/event_bridge_rule_{source_name}_key",
        enable_key_rotation=True,
    )

    queue = sqs.Queue(
        scope,
        f"{props.secure_datalake_name}_event_bridge_rule_{source_name}_dlq",
        enforce_ssl=True,
        encryption_master_key=kms_key,
    )
    NagSuppressions.add_resource_suppressions(queue,[
        {"id": "AwsSolutions-SQS3","reason": "The Queue being created functions as a DLQ.",},
    ])

    role = iam.Role(
        scope,
        f"{props.secure_datalake_name}_event_bridge_rule_{source_name}_role",
        assumed_by=iam.ServicePrincipal("events.amazonaws.com"),
    )
    event_payload_json = json.loads(event_payload)
    print(f"Eventbridge payload... {json.dumps(event_payload_json,indent=1)}")


    event_target = events_targets.SfnStateMachine(
        state_machine,
        input=events.RuleTargetInput.from_object(event_payload_json),
        dead_letter_queue=queue,
        role=role,
    )
    rule.add_target(event_target)
    # Grant Access to Invoke StateMachine for Event Bridge Rules.
    state_machine.grant_start_execution(role)
    return rule
