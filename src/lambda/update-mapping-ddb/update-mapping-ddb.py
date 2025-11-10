# Copyright 2025 Amazon.com and its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import json
import boto3
import awswrangler as wr
import pandas as pd
import os
import logging
from botocore.exceptions import ClientError

# Environment Variables
mapping_ddb_table = os.environ['ddb_mapping_table']
reference_ddb_table = os.environ['ddb_reference_table']
sns_topic_arn =  os.environ['sns_topic_arn']
lambda_function_name= os.environ['AWS_LAMBDA_FUNCTION_NAME']
sns_subject =f"{lambda_function_name} Failed"

# Boto3 Clients
dynamodb_client=boto3.client('dynamodb')
sns_client = boto3.client('sns')

# Logger Function
def init_logger(file_name, log_level=None):
    if not log_level:
        log_level = 'INFO'
    logging.basicConfig()
    logger = logging.getLogger(file_name)
    logger.setLevel(getattr(logging, log_level))
    return logger

def create_json_structure(input_str):
    parts = input_str.split(':')
    attribute_name = parts[0]
    attribute_type = parts[1]

    if '.' not in attribute_type:
        if attribute_type == "array":
            return {attribute_name: []}
        else:
            return {attribute_name: attribute_type}

    child_str = attribute_type.split('.', 1)[1] + ':' + ':'.join(parts[2:])
    structure = create_json_structure(child_str)

    if attribute_type.startswith("array"):
        return {attribute_name: [structure]}
    else:
        return {attribute_name: structure}

def merge_dicts(dict1, dict2):
    for key, value in dict2.items():
        if key in dict1 and isinstance(dict1[key], dict) and isinstance(value, dict):
            merge_dicts(dict1[key], value)
        elif key in dict1 and isinstance(dict1[key], list) and isinstance(value, list):
            for item in value:
                found = False
                for existing_item in dict1[key]:
                    if set(item.keys()) == set(existing_item.keys()):
                        merge_dicts(existing_item, item)
                        found = True
                        break
                if not found:
                    dict1[key].append(item)
        else:
            dict1[key] = value

def target_schema_json(csv_lines):
    result = {}

    for line in csv_lines:
        structure = create_json_structure(line.strip())
        merge_dicts(result, structure)

    return json.dumps(result)

def create_flat_structure(input_str):
    parts = input_str.split(':')
    attribute_name = parts[0]
    attribute_type = parts[1]

    if '.' not in attribute_type:
        return {attribute_name: attribute_type}

    child_str = attribute_type.split('.', 1)[1] + ':' + ':'.join(parts[2:])
    child_structure = create_flat_structure(child_str)
    flattened_structure = {}
    for k, v in child_structure.items():
        flattened_key = f"{attribute_name}.{k}"
        flattened_structure[flattened_key] = v
    return flattened_structure

def target_datatype_json(csv_lines):
    result = {}

    for line in csv_lines:
        structure = create_flat_structure(line.strip())
        result.update(structure)

    return json.dumps(result)

def extract_attribute_names(attribute_str):
    parts = attribute_str.split('.')
    return '.'.join([part.split(':')[0] for part in parts])


def default_values_json(dict_list):
    result={}
    for row in dict_list:
        if pd.isna(row['default_values']) or len(row['default_values'].strip())==0:
            continue
        else:
            result[extract_attribute_names(row['tgt_column'])] = row['default_values']
    return json.dumps(result)    
def source_target_map_json(dict_list):
    result = [{row['src_column_name']: extract_attribute_names(row['tgt_column'])} for row in dict_list]
    
    simplified_result = {}
    for item in result:
        
        if pd.isna(list(item.keys())[0]) or len(list(item.keys())[0].strip())==0:
            continue
            #print("Not a Number")
        else:
            simplified_result[list(item.keys())[0]]=list(item.values())[0]
        
    
    return json.dumps(simplified_result)


# Following function queries the DynamoDB table and return the value of a specific column 
def query_dynamodb(lookup_column_part_key,lookup_column_sort_key, table_name, partition_key, sort_key, output_column):
    # Create a DynamoDB resource
    dynamodb = boto3.resource('dynamodb')

    # Connect to the specified table
    try:
        table = dynamodb.Table(table_name)
    except Exception as error:
        logger.error(error)
        logger.error("Error loading DynamoDB table. Check if table was created correctly")
        sns_response = sns_client.publish(TopicArn=sns_topic_arn,Message=(f"Lambda function '{lambda_function_name}' failed : Error loading DynamoDB table. Check if '{table_name}' was created correctly "),Subject=sns_subject)

    # Prepare the query parameters
    
    if sort_key=='':
        query_params = {
        'KeyConditionExpression': f"{partition_key} = :partition_val",
        'ExpressionAttributeValues': {
            ':partition_val': lookup_column_part_key
        }
    }
    else:
        query_params = {
        'KeyConditionExpression': f"{partition_key} = :partition_val AND {sort_key} = :sort_val",
        'ExpressionAttributeValues': {
            ':partition_val': lookup_column_part_key,
            ':sort_val': lookup_column_sort_key
        }
    }

    # Execute the query
    response = table.query(**query_params)

    # Check if items were found
    if response['Items']:
        # Return the value of the output column for the first item found
        return response['Items'][0][output_column]
    else:
        raise Exception (f"Result not found in DynamoDB table : '{table_name}', check the input parameters ")
        sns_response = sns_client.publish(TopicArn=sns_topic_arn,Message=(f"Lambda function '{lambda_function_name}' failed : Result not found in DynamoDB table : '{table_name}', check the input parameters "),Subject=sns_subject)
        

# Following function is used to merge two dictionary and ignore the attributes from 2nd dictionary if they are already present in 1st dictionary
def merge_dicts_ignore_duplicate_keys(dict1, dict2):

    merged_dict = dict1.copy()
    for key, value in dict2.items():
        if key not in merged_dict:
            if value.lower() == 'object':
                merged_dict[key] = {}
            elif value.lower() == 'array':
                merged_dict[key] = []
            else:
                merged_dict[key] = value
    return (json.dumps(merged_dict))

def merge_dicts_in_list(list_of_dicts):
    merged_dict = {}
    for dictionary in list_of_dicts:
        merged_dict.update(dictionary)
    return merged_dict

def update_json_schema(json_schema):
    for key, value in json_schema.items():
        if isinstance(value, list) and all(isinstance(i, dict) for i in value):
            json_schema[key] = [merge_dicts_in_list(value)]
        elif isinstance(value, dict):
            update_json_schema(value)
    return json_schema
# This Lambda function receives the "event" (source_log_type,ocsf_class_name,oscf_mapping_s3_filepath) as input from the "Metadata" Lambda.
def lambda_handler(event, context):

    logger = init_logger(__name__)

    # capture attributes from events
    mapping_file =event['ocsf_mapping_s3_filepath']
    source_log_type = event['source_log_type']
    class_name = event['ocsf_class_name']
    
    # Read CSV mapping file into a dataframe and convert all the strings to lower case
    try:
        df=wr.s3.read_csv(mapping_file,skip_blank_lines=True)
        df = df.dropna(how='all')
        logger.info(f"Successfully read the mapping file stored at {mapping_file}")
        #df = df.applymap(lambda s: s.lower() if type(s) == str else s)
        # df.info()
        # pd.set_option("display.max_colwidth", None)
        # print(df)
    except Exception as error:
        logger.error(error)
        logger.error("Error loading CSV mapping file. Check if mapping file path is correct and file exists.")
        sns_response = sns_client.publish(TopicArn=sns_topic_arn,Message=(f"Lambda function '{lambda_function_name}' failed : Unable to read the mapping file present at '{mapping_file}'"),Subject=sns_subject)
    
    # Mapping file should have information for one source log type, raise an exception if there there are more than one unique value of source log type in the file
    df_group = df.groupby('src_log_type')
    if len(df_group.groups) != 1:
        sns_response = sns_client.publish(TopicArn=sns_topic_arn,Message=(f"Lambda function '{lambda_function_name}' failed : {mapping_file} file should have values for only 1 source, make sure src_log_type has only 1 unique value"),Subject=sns_subject)
        raise Exception("Mapping CSV file should have mapping for only 1 source, check if src_log_type has only 1 unique value")
        
    else:

        dict_list = df.to_dict(orient='records')
        csv_lines=df["tgt_column"].astype(str).tolist()
        default_values = default_values_json(dict_list)
    
        target_schema = target_schema_json(csv_lines)
        target_schema = json.loads(target_schema)
        updated_target_schema = update_json_schema(target_schema)

        #source_schema = source_schema_json(dict_list)
        src_tgt_map = source_target_map_json(dict_list)
        target_data_type = target_datatype_json(csv_lines)
        
        # Get required columns for the given ocsf class by doing a lookup in reference dynamoDB table 
        try:
            requirement_val='required'
            ref_part_key = 'class_name'
            ref_sort_key = 'requirement'
            ref_output_column = 'attribute_name_data_type'
        
            required_columns = query_dynamodb(class_name,requirement_val, reference_ddb_table, ref_part_key, ref_sort_key, ref_output_column)
            if len(required_columns)>0:
                logger.info(f"Dictionary of required columns for {class_name} ocsf class found in the '{reference_ddb_table}' DynamoDB table")
            else:
                raise Exception (f"Dictionary of required columns for {class_name} ocsf class is not available in '{reference_ddb_table}' DynamoDB table. Please check the class name and find corresponding entry in '{reference_ddb_table}' ")
                sns_response = sns_client.publish(TopicArn=sns_topic_arn,Message=(f"Lambda function '{lambda_function_name}' failed : Dictionary of required columns for {class_name} ocsf class is not available in '{reference_ddb_table}' DynamoDB table. Please check the class name and find corresponding entry in '{reference_ddb_table}' "),Subject=sns_subject)

        
        except Exception as error:
            logger.error(error)
            logger.error(f"Error Querying {reference_ddb_table} DynamoDB table.Check the input parameteres")
            sns_response = sns_client.publish(TopicArn=sns_topic_arn,Message=(f"Lambda function '{lambda_function_name}' failed : Error Querying {reference_ddb_table} DynamoDB table.Check the input parameteres "),Subject=sns_subject)

            
            

        # Every OCSF class has some required columns, merge the required columns dictionary with the attributes present in the mapping file 
        merged_dict = merge_dicts_ignore_duplicate_keys(updated_target_schema, required_columns)
    
        # Define DynamoDB item  
        
        item= {
        'source_log_type':{'S':source_log_type},
        'source_ocsf_mapping' : {'S':src_tgt_map},
        'target_ocsf_schema' : {'S':merged_dict},
        'target_data_type' : {'S' : target_data_type},
        'default_values' : {'S' : default_values}
        }
    
        # Put the item in DynamoDB table
        try:
            response = dynamodb_client.put_item(TableName=mapping_ddb_table,Item=item)
            if response['ResponseMetadata']['HTTPStatusCode'] ==200:
                logger.info("Item written successfully")
                return response
            else:
                logger.error(f"An error occurred while writing the item in DynamoDB table '{mapping_ddb_table}'")
                sns_response = sns_client.publish(TopicArn=sns_topic_arn,Message=(f"Lambda function '{lambda_function_name}' failed : An error occurred while writing the item in DynamoDB table '{mapping_ddb_table}'"),Subject=sns_subject)

        except ClientError as e:
            logger.error(f"An exception occurred: {e}")
            sns_response = sns_client.publish(TopicArn=sns_topic_arn,Message=(f"Lambda function '{lambda_function_name}' failed : An exception occurred: {e}"),Subject=sns_subject)
