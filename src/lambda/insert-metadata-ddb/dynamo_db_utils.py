# Copyright 2025 Amazon.com and its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import os
from logger import init_logger
from boto3_configs import boto3_api

# Initalizing Dynamo resources
class DynamoConfiguration(object):
    def __init__(self, log_level=None):
        self.log_level = log_level or os.getenv("LOG_LEVEL", "INFO")
        self._logger = init_logger(__name__, self.log_level)

    def dynamo_create_table(self, service_name, region_name, table_name):
        self.service_name = service_name
        self.region_name = region_name
        self.table_name = table_name
        self.ddb_resource = boto3_api.boto3_resource(
            self.service_name, self.region_name
        )
        self.dynamodb_table = self.ddb_resource.Table(self.table_name)
        return self.dynamodb_table


def dynamo_get_item(resource, ddb_config_table, **kwargs):
    try:
        resp = resource.get_item(TableName=ddb_config_table, Key=kwargs)
        return resp
    except Exception as e:
        print("Issue while getting item from DDB Table", e)
        return None


# Checks if item exists in DynamoDB or not based on PK and SK.
def ddb_check_if_item_exists(resource, ddb_config_table, *args):
    t1, t2, exists_final, notexist_final = [], [], [], []
    for v in args:
        source_log_type, load_type = v["source_log_type"], v["load_type"]
        ddb_config_dict = {"source_log_type": source_log_type, "load_type": load_type}
        # print(ddb_config_dict)
        # Replace config table names and create ddb table as per library
        resp = dynamo_get_item(resource, ddb_config_table, **ddb_config_dict)
        if resp == None:
            notexist_final.append(v)
            t1.append(source_log_type)
        elif "Item" in resp:
            exists_final.append(v)
            t2.append(source_log_type)
        elif "Item" not in resp:
            notexist_final.append(v)
            t1.append(source_log_type)

    return t1, t2, exists_final, notexist_final


# Put item API to DDB
def dynamo_put_item(resource, keys):
    return resource.put_item(Item=keys)
