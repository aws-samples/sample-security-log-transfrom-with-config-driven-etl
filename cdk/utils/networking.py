# Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import os
import subprocess as sp
import config as cf
from aws_cdk import(
    aws_ec2 as ec2,
    Environment
)
from constructs import Construct
from models.secure_datalake_props import SecureDatalakeProps
from cdk_nag import NagSuppressions

def create_networking_resources(scope: Construct, props: SecureDatalakeProps, cdk_env:Environment):

    if cf.CREATE_VPC:
        vpc = ec2.Vpc(
            scope,
            "asl-etl-vpc",
            max_azs=cf.VPC_MAX_AZs,
            gateway_endpoints={
                "S3": ec2.GatewayVpcEndpointOptions(
                    service=ec2.GatewayVpcEndpointAwsService.S3
                ),
                "DynamoDB": ec2.GatewayVpcEndpointOptions(
                    service=ec2.GatewayVpcEndpointAwsService.DYNAMODB
                ),
            }
        )

        # SNS and Secrets Manager Interface Endpoints
        vpc.add_interface_endpoint("SNSEndpoint",
            service=ec2.InterfaceVpcEndpointAwsService.SNS
        )

        vpc.add_interface_endpoint("SecretsManagerEndpoint",
            service=ec2.InterfaceVpcEndpointAwsService.SECRETS_MANAGER
        )
        security_group_ids = [vpc.vpc_default_security_group]
    else:
        vpc = ec2.Vpc.from_lookup(
            scope,
            id=cf.CUSTOMER_VPC_ID,
            vpc_id=cf.CUSTOMER_VPC_ID,
        )
        security_group_ids = cf.CUSTOMER_VPC_SECURITY_GROUP_IDS

    NagSuppressions.add_resource_suppressions(vpc,[
        {"id": "AwsSolutions-VPC7","reason": "Disable VPC flow logs in case of a created VPC. Customer can configure as needed on an imported VPC.",},
    ])


    return {
        "VPC":vpc,
        "SECURITY_GROUP_IDS":security_group_ids
    }


