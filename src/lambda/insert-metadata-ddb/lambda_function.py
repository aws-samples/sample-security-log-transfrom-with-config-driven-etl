# Copyright 2025 Amazon.com and its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import csv
import json
import os
from logger import init_logger
from boto3_configs import boto3_api
from sns_utils import send_sns_notification
from dynamo_db_utils import DynamoConfiguration, ddb_check_if_item_exists, dynamo_put_item
from s3_utils import s3_object_exists

logger = init_logger(__name__)

def json_util_loads(s, as_dict=False, *args, **kwargs):
    """ Loads dynamodb json format to a python dict.
        :param s - the json string or dict (with the as_dict variable set to True) to convert
        :returns python dict object
    """
    if as_dict or (not isinstance(s, six.string_types)):
        s = json.dumps(s)
    kwargs['object_hook'] = object_hook
    return json.loads(s, *args, **kwargs)

def extract_args(**event):
    for i in event['Records']:
        bucket_name=i['s3']['bucket']['name']
        object_name=i['s3']['object']['key']
    return bucket_name,object_name

def csvToDict(dynamodb, dynamodb_table_name, csvFileName, quotechar):
    fields = []
    datatypes = []
    mydict = {}
    result_file = []

    try:
        table = dynamodb.Table(dynamodb_table_name)
    except Exception as error:
        logger.error(error)
        logger.error("Error loading DynamoDB table. Check if table was created correctly and environment variable.")
        
    try:
        # DictReader is a generator; not stored in memory
        with open(csvFileName, mode='r', encoding='utf-8-sig') as csvIn:
            reader = csv.reader(csvIn, quotechar=quotechar)
            ref_row = True
    
            # for row in csv.DictReader(codecs.getreader('utf-8-sig')(obj)):
            for i, rows in enumerate(reader):
                if not ref_row:
                    logger.info(f"Now processing Service ==========> {rows[0]}")
    
                if ref_row:
                    trimed_field_name = None
                    current_datatype = None
                    for field_name in rows:
                        splitted = field_name.split(' ')
                        trimed_field_name = splitted[0]
                        if len(splitted) > 1:
                            current_datatype = field_name[field_name.index('(') + 1:-1]
                        if trimed_field_name != None:
                            fields.append(trimed_field_name)
                        if current_datatype != None:
                            datatypes.append(current_datatype)
                    ref_row = not ref_row
                    continue
    
                for index in range(0, len(fields)):
                    logger.info(f"Processing col -> {fields[index]}")
                    if fields[index].lower() == 'source_log_type':
                        rows[index] = rows[index].lower()
                    if fields[index].lower() == 'load_type':
                        rows[index] = rows[index].lower()
                    if fields[index].lower() == 'enrichment_attributes':
                        if rows[index]:
                            rows[index] = json_util_loads(json.loads(rows[index]))
                    if fields[index].lower() == 'default_values':
                        rows[index] = rows[index].lower()
                    if fields[index].lower() == 'header':
                        rows[index] = rows[index].lower()
                    if fields[index].lower() == 'hive_style_partition':
                        rows[index] = rows[index].lower()
                    if fields[index].lower() == 'hour_level_partition':
                        rows[index] = rows[index].lower()
                    if fields[index].lower() == 'is_enrichment_required':
                        rows[index] = rows[index].lower()
                    if fields[index].lower() == 'is_multiline':
                        rows[index] = rows[index].lower()
                    if fields[index].lower() == 'is_source_partitioned':
                        rows[index] = rows[index].lower()
                    if fields[index].lower() == 'source_log_ts_and_delimiter_as_whitespaces':
                        rows[index] = rows[index].lower()
                    if fields[index].lower() == 'delimiter':
                        print("Delimiter: ", rows[index])
                        if rows[index] == '" "':
                            rows[index] = 'whitespace'
                    if rows[index] != '' and len(datatypes) != 0:
                        mydict[fields[index]] = dataTypeHandler(datatypes[index], rows[index])
                    elif rows[index] != '' and len(datatypes) == 0:
                        mydict[fields[index]] = rows[index]
    
                result_file.append(mydict)
                mydict = {}
    
        return result_file
    except Exception as error:
        logger.error(f"Error converting csv to dict: {error}")
        raise Exception(f"Error converting csv to dict: {error}")

    
def run_attribute_value_validation(s3_client, item):
    
    logger.info(f"Validating Item : {item}")
    delimiter ='/'
    try:
        if 'delimiter' in item:
            logger.info(f"Validating Delimiter Value - {item['delimiter']}")
            if item['delimiter'] not in [',', '|', '\\t', ';', '\\001','" "', 'whitespace']:
                raise Exception(f"Invalid Delimiter Value = {item['delimiter']}")
            logger.info("Successfully validated Delimiter Value")
            
        if 'header' in item:
            logger.info(f"Validating Header Value - {item['header']}")
            if item['header'] not in ['true','false']:
                raise Exception(f"Invalid Header Value = {item['header']}")
            logger.info("Successfully Validated Header Value")
            
        if 'batch_load_type' in item:
            logger.info(f"Validating batch_load_type Value - {item['batch_load_type']}")
            if item['batch_load_type'] not in ['daily','monthly', 'hourly']:
                raise Exception(f"Invalid batch_load_type Value = {item['batch_load_type']}")
            logger.info("Successfully Validated batch_load_type Value")
            
        if 'source_format' in item:
            logger.info(f"Validating source_format Value - {item['source_format']}")
            if item['source_format'] not in ['csv','json', 'txt', 'parquet', 'gzip', 'zip', 'avro']:
                raise Exception(f"Invalid source_format Value = {item['source_format']}")
            logger.info("Successfully Validated source_format Value")
            
        if 'mapping_file_s3_bucket' in item and 'mapping_file_s3_prefix' in item:
            s3_location = 's3://'+item['mapping_file_s3_bucket']+'/'+item['mapping_file_s3_prefix']
            logger.info(f"Validating source mapping file Value - s3://{item['mapping_file_s3_bucket']}/{item['mapping_file_s3_prefix']}")
            try:
                s3_object_exists(s3_client, s3_location, delimiter)
                logger.info(f"Successfully validated source log file path - s3://{item['mapping_file_s3_bucket']}/{item['mapping_file_s3_prefix']}")
            except Exception as err:
                    logger.error("S3 object does not exists for source mapping file")
                    raise Exception(f"Invalid source mapping file Value = s3://{item['mapping_file_s3_bucket']}/{item['mapping_file_s3_prefix']}")
    
                
        if 'source_log_s3_bucket' in item and 'source_log_s3_prefix' in item:
            s3_location = 's3://'+item['source_log_s3_bucket']+'/'+item['source_log_s3_prefix']
            logger.info(f"Validating source log file path - s3://{item['source_log_s3_bucket']}/{item['source_log_s3_prefix']}")
            try:
                s3_object_exists(s3_client, s3_location, delimiter)
                logger.info(f"Successfully validated source log file path - s3://{item['source_log_s3_bucket']}/{item['source_log_s3_prefix']}")
            except Exception as err:
                    logger.error("S3 object does not exists for source log file")
                    raise Exception(f"Invalid source log file Value = s3://{item['source_log_s3_bucket']}/{item['source_log_s3_prefix']}")
                    
        if 'load_type' in item == 'historical':
            if item['is_source_partitioned'] != 'true':
                raise Exception(f"'is_source_partitioned' value should be set to 'true' if 'load_type' is 'historical'")
            logger.info("Successfully Validated is_source_partitioned Value")
                
                    
        return item
    except Exception as error:
        logger.error(f"Error in data validation while upload csv to metadata table: {error}")
        raise Exception(f"Error in data validation while upload csv to metadata table: {error}")
    

def lambda_handler(event, context):
    
    logger.info(f"Event: {event}")
    logger.info(f"Context: {context}")
    
    try:
        my_region = os.environ['AWS_REGION']
        s3_client = boto3_api.boto3_client('s3', my_region)
        lambda_client = boto3_api.boto3_client('lambda', my_region)
        sns_client = boto3_api.boto3_client('sns', my_region)
        dynamodb = boto3_api.boto3_resource('dynamodb', my_region)
        
        dynamodb_table_name = os.environ['ddb_metadata_table']
        update_mapping_lambda_function_name = os.environ['update_mapping_lambda_function_name']
        sns_topic = os.environ['sns_topic_arn']

        dynamo_metadata_table = DynamoConfiguration().dynamo_create_table('dynamodb', my_region, dynamodb_table_name)
        csv_file_name = '/tmp/asl_metadata.csv'
        bucket_name,key_name = extract_args(**event)
        s3_client.download_file(bucket_name,key_name,csv_file_name)
        tmp_dict = csvToDict(dynamodb, dynamodb_table_name, csv_file_name, '\"')
        new_table_lst, exists_table_lst, exist_final, new_final = ddb_check_if_item_exists(dynamo_metadata_table,
                                                                                           dynamodb_table_name, *tmp_dict)
    
        if new_final:
            records = new_final
        elif exist_final:
            records = exist_final
            
    
        for i in records:  # Execute ddb put item
            item = run_attribute_value_validation(s3_client,i)
            logger.info(f"Inserting Record: {item}")
            dynamo_put_item(dynamo_metadata_table, item)
            logger.info(f"Successfully inserted record: {item}")
            
            mapping_lambda_payload = {
                "source_log_type" : i['source_log_type'],
                "ocsf_class_name" : i['ocsf_class_name'],
                "ocsf_mapping_s3_filepath" : "s3://"+i['mapping_file_s3_bucket']+"/"+i['mapping_file_s3_prefix']
            }
            
            logger.info(f"Triggering Lambda Function for Updating Mapping DynamoDB Table for record: {i}")
            lambda_invoke_response = lambda_client.invoke(
                FunctionName=update_mapping_lambda_function_name,
                InvocationType='Event',
                Payload=json.dumps(mapping_lambda_payload)
                )
            logger.info(f"Successfully Triggered Lambda Function for Updating Mapping DynamoDB Table for record: {i}")
    
        logger.info("Successfully inserted records into DynamoDB")
    
        return {
            'statusCode': 200,
            'body': json.dumps('Metadata inserted into DynamoDB!')
        }
    
    except Exception as err:
        message = err
        subject = "Failed to insert/update metadata for record in asl-etl-framework-source-ocsf-metadata table"
        logger.error(f"Unable to create metadata for record: {err}")
        send_sns_notification(sns_client, sns_topic, message, subject)
