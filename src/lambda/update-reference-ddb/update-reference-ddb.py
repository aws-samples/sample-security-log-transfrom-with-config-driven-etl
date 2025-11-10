# Copyright 2025 Amazon.com and its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import requests
import os
import re
import boto3
import logging

# Environment Variables
reference_ddb_table = os.environ['ddb_reference_table']
class_name = os.environ['class_names']
ocsf_api_version = os.environ['ocsf_api_version']
lambda_function_name = os.environ['AWS_LAMBDA_FUNCTION_NAME']
sns_topic_arn =  os.environ['sns_topic_arn']

#Boto3 Resources
dynamodb_resource = boto3.resource('dynamodb')
table = dynamodb_resource.Table(reference_ddb_table)
sns_client = boto3.client('sns')


#Other variables
requirement_type ='required'


def init_logger(file_name, log_level=None):
    if not log_level:
        log_level = 'INFO'
    logging.basicConfig()
    logger = logging.getLogger(file_name)
    logger.setLevel(getattr(logging, log_level))
    return logger
    
logger = init_logger(__name__)

# Function to get OCSF class schema definition from OCSF website using "/api/classes/{name}" GET API"
def get_schema_data(ocsf_class_name):
    url = f"https://schema.ocsf.io/api/{ocsf_api_version}/classes/{ocsf_class_name}"
    logger.info(f"Retrieving data from url: {url}")
    headers = {"accept": "application/json"}

    response = requests.get(url, headers=headers)
    return response.json()

# Function to check if Environment variable value is present
def empty_param_validation(param):
    param=param.replace(" ","")
    if len(param) == 0:
        return True
    else:
        False

# Function to extract Required Columns and columns with enum as dictionary        
def extract_required_column_and_datatype(schema_data):
    result = {}
    enum_result = {}
    attributes = schema_data.get("attributes", [])

    for attribute in attributes:
        for key, value in attribute.items():
            requirement = value.get("requirement", "")
            if requirement == "required":
                column_name = key#value.get("caption", "")
                datatype = value.get("type_name", "object").lower()
                result[column_name] = datatype

                enum_values = value.get("enum", None)
                if enum_values:
                    enum_dict = {k: v["caption"] for k, v in enum_values.items()}
                    enum_result[key] = enum_dict
                    

    return result, enum_result

# Function to generate a list of all the columns where enum is present
def process_enum_dict(enum_required_dict):
    column_list = list(enum_required_dict.keys())

    for key, value in enum_required_dict.items():
        globals()[key] = value

    return column_list

# Function to create DynamoDB item dictionary for columns where enum us present
def create_dynamodb_item (dictionary):
    item_transformed_columns={}

    for key, value in dictionary.items():
        item_transformed_columns[key] = value

    return item_transformed_columns      

def lambda_handler(event, context):
    # Check if required environment variables are present
    try:
        if empty_param_validation(class_name):
            raise Exception('Enter value of class_name enviormental variable')
            
        if empty_param_validation(reference_ddb_table):
            raise Exception('Enter value of reference_ddb_table enviormental variable')
        
        # Remove whitespaces is present in class_name environment variable
        class_name_trim=class_name.replace(" ","")
        # Seperate class names and add them into a list
        seperators=[',',';']
        pattern = "|".join(map(re.escape,seperators))
        class_name_list = re.split(pattern, class_name_trim)
        
    except Exception as e:
        logger.error(f"An Exception occured while reading environment variable : {e}")
        raise Exception("An Exception occured while reading environment variable")
        sns_client.publish(TopicArn=sns_topic_arn,Message=(f"Lambda function '{lambda_function_name}' failed : An error occurred while reading environment variable"))

    for name in class_name_list:
        try:
            print(f"Processing data for class: {name}")
            schema_data = get_schema_data(name)
            if 'error' in schema_data.keys():
                logger.error(f"{schema_data['error']}")
                raise Exception(f"Error getting the schema definition for class: '{name}'")
            else:
                if 'attributes' not in schema_data.keys():
                    logger.error("Wrong Schema Definition, attributes are missing")
                    raise Exception("Wrong Schema Definition, attributes are missing")
        except Exception as e:
            sns_client.publish(TopicArn=sns_topic_arn,Message=(f"Lambda function '{lambda_function_name}' failed : An error occurred while retrieving the OCSF class schema definition"))
            raise SystemExit(e)
       
        #Extract required attributes and attributes where enum is present 
        try:
            required_column_datatype_dict, enum_required_dict = extract_required_column_and_datatype(schema_data)
            column_list = process_enum_dict(enum_required_dict)
            if len(required_column_datatype_dict) == 0:
                raise Exception ("List of required column is empty")
            else:
                item_transformed_columns = create_dynamodb_item(enum_required_dict)
            item= {
            "class_name" : name,
            "requirement" : requirement_type,
            "attribute_name_data_type" : required_column_datatype_dict,
            "transformed_attribute" : column_list
                }

            #merge item dictionary with item_transformed_columns
            item.update(item_transformed_columns)
    
            # Put item into DynamoDB table
            response = table.put_item(Item=item)
            if response['ResponseMetadata']['HTTPStatusCode'] ==200:
                logger.info(f"Item written successfully in the DynamoDB table '{reference_ddb_table}' ")
            else:
                logger.error(f"An error occurred while writing the item in DynamoDB table '{reference_ddb_table}'")
                raise Exception ()
        except Exception as e:
            logger.error(f"An Exception occured {e}")
            sns_client.publish(TopicArn=sns_topic_arn,Message=(f"Lambda function '{lambda_function_name}' failed : An Exception occured {e}"))
