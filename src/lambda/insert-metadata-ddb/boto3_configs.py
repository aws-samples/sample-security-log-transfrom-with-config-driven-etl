# Copyright 2025 Amazon.com and its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

from logger import init_logger
from boto3.dynamodb.conditions import Key
import boto3
import os

# Initializing any boto3 resource or clients
class boto3_api(object):
    def __init__(self, log_level=None):
        self.log_level = log_level or os.getenv("LOG_LEVEL", "INFO")
        self._logger = init_logger(__name__, self.log_level)

    @staticmethod
    def boto3_resource(service, region):
        resource_name = boto3.resource(service, region_name=region)
        return resource_name

    @staticmethod
    def boto3_client(service, region):
        client_name = boto3.client(service, region_name=region)
        return client_name
