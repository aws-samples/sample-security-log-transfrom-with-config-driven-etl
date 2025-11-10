# Copyright 2025 Amazon.com and its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import boto3
from boto3.dynamodb.conditions import Key
import json

from utility_class.ASLETLException import ASLETLException
from utility_class.ASLETLLogger import init_logger

logger = init_logger(__name__)


class ASLDynamoReader:
    dynamodb_client = None
    table = None

    def instantiate_dynamo(self,region):
        dynamodb = boto3.resource('dynamodb', region_name=region)
        return dynamodb

    def instantiate_dynamo_table(self,region,table_name):
        dynamodb = self.instantiate_dynamo(region)
        table =  dynamodb.Table(table_name)
        return table ,dynamodb

    def __init__(self, region):
        self.region = region
        self.dynamodb_client = self.instantiate_dynamo(region)

    def __init__(self, region,table_name):
        self.region = region
        self.table_name = table_name

        self.table,self.dynamodb_client = self.instantiate_dynamo_table(region,table_name)

    def fetch_all_attributes(self,partition_key,sort_key,partition_value,sort_value):
        all_attributes_dict = None
        try:
            response = self.table.query(
                KeyConditionExpression=Key(partition_key).eq(partition_value) & Key(sort_key).eq(sort_value)
            )
            for item in response['Items']:

                all_attributes = json.dumps(item)
                all_attributes_dict = json.loads(all_attributes)
            return all_attributes_dict
        except Exception as e:
            logger.error("Exception Occured")
            raise ASLETLException(self.__class__.__name__,"Dynamo DB Fetch Error "+str(e))
        #finally:
            #return all_attributes_dict


    def fetch_all_attributes_withoutsort(self,partition_key,partition_value):
        all_attributes_dict = None
        try:
            response = self.table.query(
                KeyConditionExpression=Key(partition_key).eq(partition_value)
            )
            for item in response['Items']:

                all_attributes = json.dumps(item)
                all_attributes_dict = json.loads(all_attributes)
            return all_attributes_dict
        except Exception as e:
            logger.error("Exception Occured")
            raise ASLETLException(self.__class__.__name__,"Dynamo DB Fetch Error "+str(e))


    def add_item_to_dynamo(self,item_map):
        try:
            logger.info(f"{str(type(item_map))} content is {str(item_map)}")
            response = self.table.put_item(Item=item_map)
            return response
        except Exception as e:
            logger.error("Exception Occured")
            raise ASLETLException(self.__class__.__name__,"Dynamo DB Fetch Error "+str(e))

    def get_item_from_dynamo(self,keys_dict):
        try:
            response = self.table.get_item(Key=keys_dict)
            return response
        except Exception as e:
            logger.error("Exception Occured")
            raise ASLETLException(self.__class__.__name__,"Dynamo DB Fetch Error "+str(e))

    def update_item_to_dynamo(self,key_dict,update_dict):
        logger.info(key_dict)
        logger.info(update_dict)
        try:
            response = self.table.update_item(Key=key_dict,AttributeUpdates=update_dict)
        except Exception as e:
            logger.error("Exception Occured")
            raise ASLETLException(self.__class__.__name__," Dynamo DB Update Error "+str(e))




    if __name__ == "__main__":
        logger.info("Inside the main class")


