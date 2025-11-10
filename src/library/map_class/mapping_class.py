# Copyright 2025 Amazon.com and its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import sys
import boto3
import re
import json
import logging
from pyspark.sql import functions as F
from pyspark.context import SparkContext
from pyspark.sql import SparkSession
from pyspark.sql.types import *

from datetime import date
from pyspark.sql.functions import lit
from pyspark.sql.functions import col
from pyspark.sql.functions import size
from pyspark.sql.functions import length
from pyspark.sql.functions import concat,create_map
from pyspark.sql import DataFrame
from functools import reduce
from pyspark.sql.functions import *
from pyspark.sql.functions import explode
from  pyspark.sql.functions import input_file_name
from pyspark.sql.functions import to_date
from boto3.dynamodb.conditions import Key, Attr
from itertools import chain
from botocore.exceptions import ClientError
from pyspark.sql.functions import when
from pyspark.sql.functions import struct
from pyspark.sql.functions import concat
from pyspark.sql.functions import udf
from utility_class.ASLETLLogger import init_logger

class sourceMapping:

    logger = init_logger(__name__)

    def __init__(self, spark,args):   
        self.spark=spark
        self.args=args

    ## This function takes the type as input and returns the response from the respective Dynamo DB table
    ## Based on the type, the table name and keys are inferred and then the respective table is queried with the keys
    def get_data_from_dynamo_db(self,type):
        try:
            mapping_all_tables = {}
            mapping_with_type = {}
            client = boto3.resource('dynamodb',region_name=self.args["region_name"])
            table = client.Table(self.args["ddb_lookup_table"])
            table_response = table.query(KeyConditionExpression=Key("table_type").eq(type))

            for item in table_response["Items"]:
                mapping_all_tables.update(item)

            if (mapping_all_tables["table_type"] == "metadata"):
                partition_key = mapping_all_tables["keys"]["partition_key"]
                sort_key = mapping_all_tables["keys"]["sort_key"]
                key_dict = { partition_key:self.args["source_log_type"],sort_key:self.args["load_type"]}
            elif(mapping_all_tables["table_type"] == "mapping"):
                partition_key = mapping_all_tables["keys"]["partition_key"]
                key_dict = { partition_key:self.args["source_log_type"]}
            
            list_keys = list(key_dict.items())
            
            type_table = client.Table(mapping_all_tables["table_name"])
            
            if(len(key_dict.keys())) == 1:
                response = type_table.query(KeyConditionExpression=Key(list_keys[0][0]).eq(list_keys[0][1]))
            elif(len(key_dict.keys())) == 2:
                response = type_table.query(KeyConditionExpression=Key(list_keys[0][0]).eq(list_keys[0][1])
                                                                   & Key(list_keys[1][0]).eq(list_keys[1][1]))
            
            
            for item in response["Items"]:
                mapping_with_type.update(item)
                      
            return mapping_with_type

        except Exception as error:
            self.logger.error(f"Received exception while getting data from Dynamo DB: {error}")
            raise Exception(error)
        
  
    #This functions gets data from source based on file type
    def get_data_from_source(self,source_path,metadata_mapping):

        try:
            
            self.spark.conf.set("spark.sql.legacy.timeParserPolicy","LEGACY")
            self.spark.conf.set("spark.sql.caseSensitive","true") 
            
            multiLine = metadata_mapping["is_multiline"]
            if metadata_mapping["source_format"] == "parquet":
                source_df = self.spark.read.option("multiline",multiLine).option("recursiveFileLookup","true").parquet(source_path)
            elif metadata_mapping["source_format"] == "json":
                source_df = self.spark.read.option("multiline",multiLine).option("recursiveFileLookup","true").json(source_path)
            else: 
                if metadata_mapping["header"] == "true":
                    isHeaderAvailable = "true"
                else:
                    isHeaderAvailable = "false"
                delimiter_from_ddb = metadata_mapping["delimiter"]
            
                delimiter = " " if delimiter_from_ddb == "whitespace" else delimiter_from_ddb
                
                source_df=self.spark.read.format("csv")\
                        .option("delimiter",delimiter)\
                        .option("multiLine",multiLine)\
                        .option("inferSchema","true")\
                        .option("header",isHeaderAvailable)\
                        .option("recursiveFileLookup","true")\
                        .load(source_path)               

            return source_df

        except Exception as error:
            self.logger.error(f"Received exception while getting data from source:{error}")
            raise Exception(error)
    
    #This function gets the s3 path of the source
    def get_source_path(self,metadata_mapping):

        try:
            source_s3_path = metadata_mapping["source_log_s3_bucket"] + "/" + metadata_mapping["source_log_s3_prefix"]
            hive_style_partition = metadata_mapping["hive_style_partition"]
            
            if (metadata_mapping["is_source_partitioned"] == "true"):
                year_num=self.args["partition_to_process"].split("-")[0]
                month_num=self.args["partition_to_process"].split("-")[1]
                if (metadata_mapping["load_type"] == "daily"):
                    day_num=self.args["partition_to_process"].split("-")[2]
                    s3_string = "/{year}/{month}/{day}".format(year=year_num,month=month_num,day=day_num) \
                        if (hive_style_partition == "false") else "/year={year}/month={month}/day={day}"\
                        .format(year=year_num,month=month_num,day=day_num)
                else:
                    s3_string = "/{year}/{month}".format(year=year_num,month=month_num) \
                        if (hive_style_partition == "false") \
                        else "/year={year}/month={month}".format(year=year_num,month=month_num)
                    
                s3_path="s3://{source_s3_path}{s3_string}".format(source_s3_path=source_s3_path,s3_string=s3_string)
            else:
                s3_path="s3://{source_s3_path}".format(source_s3_path=source_s3_path)
            
            return s3_path

        except Exception as error:
            self.logger.error(f"Received exception while getting source path: {error}")
            raise Exception(error)

    #This function transforms the data and applies schema on the source and transforms the data to target datatypes
    def transform_data(self,source_df,ocsf_mapping,metadata_mapping):
        try:
            source_ocsf_mapping = ocsf_mapping["source_ocsf_mapping"]
            target_col_mapping_str = ocsf_mapping["target_data_type"]
            timestamp_format = metadata_mapping["source_log_timestamp_format"]

            source_df = source_df.toDF(*[column_name.lower() for column_name in source_df.columns])

            json_mapping = json.loads(source_ocsf_mapping)
            target_col_map = json.loads(target_col_mapping_str)
            target_col_mapping = {k.replace('.', '^') : v for k, v in target_col_map.items()}

            oldColumns = source_df.schema.names
            newColumns=list(json_mapping.values())
            sourceColumns = list(json_mapping.keys())

            complex_fields = dict([
                (field.name, field.dataType)
                for field in source_df.schema.fields
                if type(field.dataType) == StructType
                or type(field.dataType) == ArrayType
                ])

            if len(complex_fields) != 0:
                source_df = self.get_source_df_with_complex_fields(source_df,complex_fields)

            if metadata_mapping["header"] == "true" or metadata_mapping["source_format"] == "parquet" or metadata_mapping["source_format"] == "json":
                source_col = [w.replace('.', '^') for w in sourceColumns]
                sorted_column_list = sorted(source_df.schema.names,key=source_col.index)
                source_df = source_df.select(sorted_column_list)

            new_columns_with_char = (column.replace('^', '.') for column in source_df.columns)
            source_df = source_df.toDF(*new_columns_with_char)
            
            old_col = source_df.schema.names
            transformed_df_with_target_cols = reduce(lambda source_df, idx: source_df.withColumnRenamed(old_col[idx],
                    newColumns[idx]), range(len(old_col)), source_df)

            transformed_df_with_target_cols = self.get_transformed_df_with_default_values(transformed_df_with_target_cols,ocsf_mapping,metadata_mapping)
            new_columns_without_char=(column.replace('.', '^') for column in transformed_df_with_target_cols.columns)
            transformed_df_with_target_cols = transformed_df_with_target_cols.toDF(*new_columns_without_char)

            if metadata_mapping["source_log_timestamp_format"] != "epoch":
                transformed_df_with_ts = transformed_df_with_target_cols.select([col(column).cast(target_col_mapping[column])
                                                                             if target_col_mapping[column]!= "timestamp"
                    else to_timestamp(col(column).cast("string"),timestamp_format).alias(column) for column in transformed_df_with_target_cols.columns])
            else:
                transformed_df_with_ts = transformed_df_with_target_cols.select([col(column).cast(target_col_mapping[column])
                                                                             if target_col_mapping[column]!= "timestamp"
                    else to_timestamp(col(column).cast("long")).alias(column) for column in transformed_df_with_target_cols.columns])
      
            newColumnsWithChar = (column.replace('^', '.') for column in transformed_df_with_ts.columns)
            transformed_df_with_ts = transformed_df_with_ts.toDF(*newColumnsWithChar)

            source_df_with_target_datatype = reduce(
                lambda transformed_df_with_ts, idx: transformed_df_with_ts.withColumnRenamed(newColumns[idx],
                                                                                             sourceColumns[idx]),
                    range(len(sourceColumns)), transformed_df_with_ts)
            
            return source_df_with_target_datatype
            
        except Exception as error:
            self.logger.error(f"Received exception while transforming data and imposing schema on source: {error}")
            raise Exception(error)

    #This function adds default values for mandatory columns present in OCSF target but not in source.The default values are read from dynamodb table
    def get_transformed_df_with_default_values(self,transformed_df_with_target_cols,ocsf_mapping,metadata_mapping):
        try:
            if metadata_mapping["default_values"] == "true":
                    default_col_mapping_str = ocsf_mapping["default_values"]
                    default_col_mapping = json.loads(default_col_mapping_str)

                    for key in default_col_mapping:
                        transformed_df_with_target_cols = transformed_df_with_target_cols.withColumn(key,lit(default_col_mapping[key]))
            return transformed_df_with_target_cols

        except Exception as error:
            self.logger.error(f"Received exception while adding default columns with values to transformed dataset: {error}")
            raise Exception(error)
            

    #This function handles source fields with complex datatypes(arrays and structype)
    def get_source_df_with_complex_fields(self,source_df,complex_fields):
        try:
            while len(complex_fields) != 0:
                col_name = list(complex_fields.keys())[0]
                self.logger.info(f"Processing : {col_name} Type : {str(type(complex_fields[col_name]))}")
                
                if type(complex_fields[col_name]) == StructType:
                    
                    expanded = [
                        col(col_name + "." + k).alias(col_name + "^" + k)
                        for k in [n.name for n in complex_fields[col_name]]
                    ]
                    source_df = source_df.select("*",*expanded).drop(col_name)
                    
                elif type(complex_fields[col_name]) == ArrayType:
                    col_name_updated = col_name.replace('.', '^')
                    new_columns_with_char_updated = (column.replace('.', '^') for column in source_df.columns)
                    source_df = source_df.toDF(*new_columns_with_char_updated)
                    source_df = source_df.withColumn(col_name+"_2", explode_outer(col_name_updated)).drop(col_name_updated).withColumnRenamed(col_name+"_2",col_name_updated)

                complex_fields = dict(
                    [
                        (field.name, field.dataType)
                        for field in source_df.schema.fields
                        if type(field.dataType) == StructType
                        or type(field.dataType) == ArrayType
                    ]
                )
            source_df = source_df.toDF(*[column_name.lower() for column_name in source_df.columns])
            
            return source_df

        except Exception as error:
            self.logger.error(f"Received exception while transforming data and imposing schema on source: {error}")
            raise Exception(error)

    #This function modifies the source dataset if there are whitespaces within the fields
    def get_source_df_with_ts(self,source_df):
        try:

            list_tuple = []
            list_index_col_with_ts = []
            source_with_modified_index_df = source_df
            for column in source_df.columns:
                source_with_modified_index_df=source_with_modified_index_df\
                    .withColumn("index-"+column,when(source_with_modified_index_df[column].endswith("]"),source_with_modified_index_df.columns.index(column))\
                    .otherwise("9999"))

            source_df_with_all_cols = source_with_modified_index_df\
                .select([c for c in source_with_modified_index_df.columns if c.startswith("index-")])


            source_df_with_index_cols = source_df_with_all_cols.select(*( when( col(c) != "9999",c).alias(c)
                                                                          for c in source_df_with_all_cols.columns))

            source_df_formatted_with_index_cols=source_df_with_index_cols\
                .withColumn("array_col_with_index", array(*[when(~ isnull(c), lit(c)) for c in source_df_with_index_cols.columns]))\
                .withColumn("array_col_with_index", expr("array_join(array_col_with_index, ', ')"))

            index_col =source_df_formatted_with_index_cols.select("array_col_with_index").collect()[0][0]


            index_col_array = index_col.split(",")
           
            for element in index_col_array:
                index_col_with_ts=source_with_modified_index_df.select(element).collect()[0][0]
                list_index_col_with_ts.append(index_col_with_ts)

            for element in list_index_col_with_ts:
                tuple_index_cols_with_ts = (int(element)-1,int(element))
                list_tuple.append(tuple_index_cols_with_ts)


            for tuple_index_cols_with_ts in list_tuple:
                source_df = source_df.withColumn(source_df.columns[tuple_index_cols_with_ts[0]]
                                                 ,concat_ws(" ",source_df.columns[tuple_index_cols_with_ts[0]],
                                                source_df.columns[tuple_index_cols_with_ts[1]]))\
                                                .drop(source_df.columns[tuple_index_cols_with_ts[1]])
            
            return source_df

        except Exception as error:
            self.logger.error("Received exception while transforming data with custom timestamp format: {error}")
            raise Exception(error)

    #This function gets enrichment data from JDBC source
    def get_enrichment_ds_from_source(self,metadata_mapping,param_dict_with_cred):
        try:

            driver = param_dict_with_cred["driver"]
            user = param_dict_with_cred["username"]
            pwd = param_dict_with_cred["password"]
            jdbc_url = param_dict_with_cred["jdbc_url"]
            enrichment_attributes = metadata_mapping["enrichment_attributes"]
            database = enrichment_attributes["enrichment_db"]
            table = enrichment_attributes["enrichment_table"]

            formatted_query = database + "." + table

            jdbc_df = self.spark.read.format("jdbc")\
                        .option("url",jdbc_url)\
                        .option("driver",driver)\
                        .option("dbtable",formatted_query)\
                        .option("user",user)\
                        .option("password",pwd)\
                        .load()

            return jdbc_df
            
        except Exception as error:
            self.logger.error("Received exception while getting transformed dataframe: {error}")
            raise Exception(error)

    #This function transforms the enrichment data from JDBC source into the required OCSF format
    def get_enrichment_df_with_ocsf(self,jdbc_df,metadata_mapping,ocsf_mapping):

        try:

            enrichment_attributes = metadata_mapping["enrichment_attributes"]
            enrichment_col_db = enrichment_attributes["enrichment_db_column"]
            enrichment_col = enrichment_attributes["enrichment_column"]

            source_ocsf_mapping = ocsf_mapping["source_ocsf_mapping"]
            json_mapping = json.loads(source_ocsf_mapping)
            enrichment_target_col = json_mapping[enrichment_col]

            all_columns_dict = create_map(list(chain(*((lit(name), F.col(name)) for name in jdbc_df.columns )))).alias("all_columns_dict")
            all_col_df = jdbc_df.select(enrichment_col_db,all_columns_dict)

            df_without_enrichment_col = all_col_df.withColumn("filtered_data", map_filter("all_columns_dict", lambda k, v: k != enrichment_col_db))

            array_cols = df_without_enrichment_col.select(map_keys(F.col("filtered_data"))).collect()[0][0]

            df_without_enrichment_col = df_without_enrichment_col.withColumn("struct_col",struct(*[F.col("filtered_data")[col_name].alias(col_name) for col_name in array_cols]))

            metric_2 = create_map(lit("name"),lit(enrichment_col),lit("value"),col(enrichment_col_db)).alias("data_1")
            metric_3 = create_map(lit("data"),col("struct_col")).alias("data_2")

            df_with_enrichment_col = df_without_enrichment_col.select(enrichment_col_db,metric_2,metric_3)


            df_with_transformed_enrichment = df_with_enrichment_col.withColumn("enrichment",struct(F.col("data_1")["name"].alias("name"),
                            F.col("data_1")["value"].alias("value"),F.col("data_2")["data"].alias("data")))\
                                            .select(enrichment_col_db,"enrichment")
            
            df_with_transformed_enrichment_1 = df_with_transformed_enrichment.withColumn("enrichment.name",F.col("enrichment.name"))\
                                                            .withColumn("enrichment.value",F.col("enrichment.value"))
                                                   
            enrichment_data_cols = df_with_transformed_enrichment.select("enrichment.data.*").columns


            for column_name in enrichment_data_cols:
                col_name = "enrichment.data."+column_name
                df_with_transformed_enrichment_1 = df_with_transformed_enrichment_1.withColumn(col_name,df_with_transformed_enrichment_1[col_name])
            
            df_with_transformed_enrichment_1 = df_with_transformed_enrichment_1.drop("enrichment").withColumnRenamed(enrichment_col_db,enrichment_col_db+"_1")

            df_with_transformed_enrichment = df_with_transformed_enrichment.groupBy(enrichment_col_db).agg(collect_list("enrichment").alias("enrichment"))

            df_with_transformed_enrichment_2 = df_with_transformed_enrichment.join(df_with_transformed_enrichment_1,
                                                df_with_transformed_enrichment[enrichment_col_db] == df_with_transformed_enrichment_1[enrichment_col_db+"_1"])
            df_with_transformed_enrichment_3 = df_with_transformed_enrichment_2.drop(enrichment_col_db+"_1").distinct()
            return df_with_transformed_enrichment_3

        except Exception as error:
            self.logger.error(f"Received exception while getting transformed dataframe: {error}")
            raise Exception(error)

    #This function gets Enrichment JDBC url based on the execution engine
    def get_jdbc_url(self,metadata_mapping,jdbc_url_dict):
        try:
            engine =  jdbc_url_dict["engine"]
            hostname = jdbc_url_dict["host"]
            port = jdbc_url_dict["port"]
            enrichment_attributes = metadata_mapping["enrichment_attributes"]
            db_name = enrichment_attributes["enrichment_db"]
            
            if engine == "oracle":
                url = "jdbc:oracle:thin://@{hostname}:{port}/{service}".format(hostname=hostname,port=port,service=db_name)
            else:
                url = "jdbc:{db_type}://{hostname}:{port}/{db_name}".format(db_type=engine,hostname=hostname,port=port,db_name=db_name)


            jdbc_url_dict.update({"jdbc_url":url})

            return jdbc_url_dict
        except Exception as error:
            self.logger.error(f"Received exception while getting jdbc url: {error}")
            raise Exception(error)

    #This function gets Enrichment JDBC source driver based on execution engine
    def get_jdbc_driver(self,metadata_mapping,jdbc_url_dict):
        try:
            
            engine =  jdbc_url_dict["engine"]
            
            if engine == "oracle":
                driver = "oracle.jdbc.OracleDriver"
            elif engine == "postgresql":
                url = "org.postgresql.Driver"
            elif engine == "mysql":
                driver = "com.mysql.jdbc.Driver"
            elif engine == "sql_server":
                driver == "com.microsoft.sqlserver.jdbc.SQLServerDriver"

            jdbc_url_dict.update({"driver":driver})

            return jdbc_url_dict
        except Exception as error:
            self.logger.error(f"Received exception while getting jdbc driver: {error}")
            raise Exception(error)
    #This function gets jdbc credentials from Secrets Manager for enrichment 
    def get_credentials(self,metadata_mapping):
    
        try:
            session = boto3.session.Session()
            client = session.client(service_name='secretsmanager',region_name=self.args["region_name"])
            enrichment_attributes = metadata_mapping["enrichment_attributes"]
            secretId = enrichment_attributes["enrichment_identifier"]
            get_secret_value_response = client.get_secret_value(SecretId=secretId)

        except ClientError as e:
            if e.response['Error']['Code'] == 'DecryptionFailureException':
                raise e
            elif e.response['Error']['Code'] == 'InternalServiceErrorException':
                raise e
            elif e.response['Error']['Code'] == 'InvalidParameterException':
                raise e
            elif e.response['Error']['Code'] == 'InvalidRequestException':
                raise e
            elif e.response['Error']['Code'] == 'ResourceNotFoundException':
                raise e
        else:
            if 'SecretString' in get_secret_value_response:
                secret = get_secret_value_response['SecretString']
            else:
                secret = base64.b64decode(get_secret_value_response['SecretBinary'])
        metadata_mapping.update(json.loads(secret))

        return metadata_mapping

    #This function joins the enrichment dataset to the source dataset
    def get_dataset_with_enrichment(self,metadata_mapping,transformed_df,enriched_df_with_ocsf):
        try:
            enrichment_attributes = metadata_mapping["enrichment_attributes"]
            enrichment_col_db = enrichment_attributes["enrichment_db_column"]
            enrichment_col = enrichment_attributes["enrichment_column"]
            
            transformed_df_with_enrichment = transformed_df\
                            .join(enriched_df_with_ocsf,transformed_df[enrichment_col] == enriched_df_with_ocsf[enrichment_col_db],"left_outer").drop(enrichment_col_db)
            
            return transformed_df_with_enrichment

        except Exception as error:
            self.logger.error(f"Received exception while getting transformed dataframe: {error}")
            raise Exception(error)

    def handler(self):
        try:
            metadata_mapping = self.get_data_from_dynamo_db("metadata")
            ocsf_mapping = self.get_data_from_dynamo_db("mapping") 
            source_path = self.get_source_path(metadata_mapping)     
            source_df_without_ts = self.get_data_from_source(source_path,metadata_mapping)
            if metadata_mapping["source_log_ts_and_delimiter_as_whitespaces"] == "true":
                source_df = self.get_source_df_with_ts(source_df_without_ts)
            else:
                source_df = source_df_without_ts
            
            transformed_df = self.transform_data(source_df,ocsf_mapping,metadata_mapping)
            transformed_df = transformed_df.withColumn("input_file_name",input_file_name())
            
            if metadata_mapping["is_enrichment_required"] == "true":

                jdbc_cred_dict = self.get_credentials(metadata_mapping)
                jdbc_url_with_cred_dict = self.get_jdbc_url(metadata_mapping,jdbc_cred_dict)
                jdbc_url_with_cred_driver_dict = self.get_jdbc_driver(metadata_mapping,jdbc_url_with_cred_dict)
                jdbc_df = self.get_enrichment_ds_from_source(metadata_mapping,jdbc_url_with_cred_driver_dict)
                
                enriched_df_with_ocsf = self.get_enrichment_df_with_ocsf(jdbc_df,metadata_mapping,ocsf_mapping)
                transformed_df = self.get_dataset_with_enrichment(metadata_mapping,transformed_df,enriched_df_with_ocsf)
            return transformed_df
            
        except Exception as error:
            self.logger.error(f"Received exception while mapping schema to source: {error}")
            raise Exception(error)
