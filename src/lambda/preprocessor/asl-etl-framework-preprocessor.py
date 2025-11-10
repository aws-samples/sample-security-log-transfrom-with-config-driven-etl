# Copyright 2025 Amazon.com and its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import json
import boto3
from collections import defaultdict
from boto3.dynamodb.conditions import Key, Attr
from datetime import date, timedelta, datetime
from dateutil.relativedelta import relativedelta
import logging
from boto3 import resource


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger()
glue_client = boto3.client('glue')
dynamo_db_client = boto3.resource('dynamodb')


## This function takes the type as input and returns the response from the respective Dynamo DB table
## Based on the type, the table name and keys are inferred and then the respective table is queried with the keys
def get_data_from_dynamo_db(table_type, event, year_month=None):
    try:
        mapping = {}
        mapping_f = {}
        key_dict = {}
        lookup_table = dynamo_db_client.Table(event["ddb_lookup_table"])
        table_response = lookup_table.query(KeyConditionExpression=Key("table_type").eq(table_type))

        for item in table_response["Items"]:
            mapping.update(item)

        if mapping["table_type"] == "metadata":
            hash_key = mapping["keys"]["partition_key"]
            sort_key = mapping["keys"]["sort_key"]
            key_dict = {hash_key: event["source_log_type"], sort_key: event["load_type"]}
        elif mapping["table_type"] == "run_status":
            hash_key = mapping["keys"]["partition_key"]
            sort_key = mapping["keys"]["sort_key"]
            key_dict = {hash_key: event["source_log_type"]+year_month, sort_key: event["load_type"]}
        
        list_keys = list(key_dict.items())

        table = dynamo_db_client.Table(mapping["table_name"])
        response = table.query(KeyConditionExpression=Key(
                                        list_keys[0][0]).eq(list_keys[0][1]) & Key(list_keys[1][0]).eq(list_keys[1][1]))
        
        for item in response["Items"]:
            mapping_f.update(item)
           
        return mapping_f

    except Exception as error:
        logger.error('Error while getting data from Dynamo DB.')
        raise error


# This function writes data to the status table in Dynamo DB for the glue job to process
def write_data_to_dynamo_db(metadata_response, list_year_month_without_processed_date, event):
    try:
        table = dynamo_db_client.Table(event["asl_status_table"])
        for element in list_year_month_without_processed_date: 
            job_name = metadata_response["source_log_type"]+"-"+ element    
            table.put_item(Item={'job_name': job_name, 'load_type': event["load_type"], 'load_completed': 'false'})

    except Exception as error:
        logger.error('Error while writing to Dynamo DB.')
        raise error


# This function gets the date format based on batch load type for historical load
def get_date_format(metadata_response):
    try:
        date_format = ""
        partitioning_preference = metadata_response["batch_load_type"].lower()

        if partitioning_preference == "daily" or metadata_response["load_type"] == "daily":
            date_format = "%Y-%m-%d"
        elif partitioning_preference == "monthly":
            date_format = "%Y-%m"
        elif partitioning_preference == "yearly":
            date_format = "%Y"
            
        else:
            logger.info("Partitioning Preference not supported")
        
        return date_format

    except Exception as error:
        logger.error('Error while getting date format.')
        raise error


# This function gets the list of year-month combinations based on start date and end date for historical load
def get_list_year_month(metadata_response, date_format):

    try:
        list_dates = []
        list_year_month = []
        load_type = metadata_response['load_type'].lower()
        

        if load_type == "historical":
            if 'historical_days_to_process' in metadata_response and metadata_response['historical_days_to_process']:
                days_to_process = metadata_response['historical_days_to_process']
                start_date = date.today() + relativedelta(days=-int(days_to_process))
                end_date = date.today()
            elif 'historical_load_start_date' in metadata_response and 'historical_load_end_date' in metadata_response:
                start_date_str = metadata_response['historical_load_start_date']
                end_date_str = metadata_response['historical_load_end_date']
                start_date = datetime.strptime(start_date_str, "%Y-%m-%d").date()
                end_date = datetime.strptime(end_date_str, "%Y-%m-%d").date()

        elif load_type == "daily":
            start_date = end_date = date.today() - timedelta(int(metadata_response["daily_load_number_of_days"]))

        delta = end_date - start_date   # returns timedelta

        for i in range(delta.days + 1):
            day = start_date + timedelta(days=i)
            list_dates.append(day)

        for i in list_dates:
            year_month = i.strftime(date_format)
            list_year_month.append(year_month)
        
        return list(set(list_year_month))

    except Exception as error:
        logger.error('Error while getting new list of year-months')
        raise error


# This function gets the list of year-month combinations based on start date and end date for historical load
# It removes the year-month already processed.
def get_list_year_month_without_duplicates(list_year_month, event):

    try:
        remove_list = []
        full_load = event["full_load"]
        
        for year_month in list_year_month:
            
            response = get_data_from_dynamo_db("run_status", event, year_month)
            if response:
                if full_load.lower() == "false":
                    if response["load_completed"] == "true":
                        remove_list.append(year_month)
                else:
                    logger.info("Fresh Load.. All the months in user inputs will be loaded")
            
            else:
                logger.info("Data not found in Dynamo DB. Data will be inserted")

        list_year_month_without_processed_date = [year_month for year_month in list_year_month
                                                  if not year_month in remove_list]
        
        return list(set(list_year_month_without_processed_date))
        
    except Exception as error:
        logger.error('Error while getting list of year-month yet to be processed.')
        raise error


def lambda_handler(event, context):

    metadata_response = get_data_from_dynamo_db("metadata", event)
    date_format = get_date_format(metadata_response)
    list_year_month = get_list_year_month(metadata_response, date_format)
    list_year_month_without_processed_date = get_list_year_month_without_duplicates(list_year_month, event)

    write_data_to_dynamo_db(metadata_response, list_year_month_without_processed_date, event)

    return list_year_month_without_processed_date
