# Copyright 2025 Amazon.com and its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import json
import datetime
from functools import reduce
from map_class import mapping_class
from pyspark.sql.functions import lit
from pyspark.sql.types import StructType, ArrayType, IntegerType
from utility_class import ASLETLException
from utility_class.ASLDynamoReader import ASLDynamoReader
from pyspark.sql.types import *
import pyspark.sql.functions as F
from pyspark.sql.functions import *
from utility_class.ASLETLLogger import init_logger
from pyspark.sql.types import _parse_datatype_string

logger = init_logger(__name__)
class ASLETLJob :

    def __init__(self,spark_session,etl_args):
        logger.info("Inside ASLETLJob __init__ ")
        self.spark = spark_session
        self.args = etl_args
        self.allSourceMappedCols = dict()
        self.unmapped_required_fields = list()
        self.target_source_dict = dict()
        
    def read_source_data(self,args):
        try:
            logger.info("Reading source data from the mapping class")
            conversion_util = mapping_class.sourceMapping(self.spark, args)
            source_df_structure = conversion_util.handler()
            return source_df_structure
        except Exception as e:
            logger.error(f"Unable to read source data: {e}")
            raise Exception(f"Unable to read source data: {e}") 

    def source_target_oscf_mapping(self,ocsf_job_type):
        source_target_dict_return = None
        target_schema_return = None
        try:
            dynamo_reader = ASLDynamoReader(self.args["region_name"], self.args["ddb_mapping_table"])

            all_atributes = dynamo_reader.fetch_all_attributes_withoutsort("source_log_type",
                                                                           ocsf_job_type)
            target_schema_return = all_atributes.get("target_ocsf_schema")
            source_target_dict_return = all_atributes.get("source_ocsf_mapping")
            default_values_return = all_atributes.get("default_values")
            return source_target_dict_return, target_schema_return, default_values_return

        except ASLETLException as ae:
            raise ASLETLException(ae)

    def reverse_the_dict(self,source_dict):
        reverse_dict = dict()
        try:
            for key, value in source_dict.items():
                reverse_dict[value] = key
            return reverse_dict
        except Exception as e:
            logger.error(f"Unable to reverse the dict: {e}")
            raise Exception(f"Unable to reverse the dict: {e}") 

    def ocsfInteger_return(self,mapping):
        def f(x):

            RATINGRETURN = 99
            allKeys = mapping.keys()
            if len(allKeys) == 1:
                return int(mapping.get(list(allKeys)[0]))
            if x in allKeys:
                return int(mapping.get(x))
            else:
                return RATINGRETURN

        return F.udf(f,IntegerType())

    def transformedf(self,colname, dataframe, logicalmap):
        try:
            addedColName = colname + "_added"
            pdf = dataframe.withColumn(addedColName, self.ocsfInteger_return(logicalmap)(F.col(colname)))
            pdf = pdf.drop(colname)
            pdf = pdf.withColumnRenamed(addedColName, colname)         
            return pdf
        except Exception as e:
            logger.error(f"Unable to transform the df: {e}")
            raise Exception(f"Unable to transform the df: {e}")

    def add_transformed_ocsf_required_fields(self,ocsf_reference_data, missing_mapping_req_cols, transformedColList,
                                             sourceDF):
        try:
            logger.info(f"{str(ocsf_reference_data)}{str(missing_mapping_req_cols)}{str(transformedColList)}{str(sourceDF)}")
            for transcol in transformedColList:
                if transcol != "type_uid":
                    transform_rules = self.reverse_the_dict(ocsf_reference_data.get(transcol))
                    sourceDF = self.transformedf(transcol, sourceDF, transform_rules)

            return sourceDF
        except Exception as e:
            logger.error(f"Unable to add transformed ocsf required fields: {e}")
            raise Exception(f"Unable to add transformed ocsf required fields: {e}")

    def update_job_run_status(self,update_map_data, table_name):
        http_code = 200
        try:
            table_writer = ASLDynamoReader(self.args["region_name"], table_name)
            response = table_writer.add_item_to_dynamo(update_map_data)
            response_meta = response["ResponseMetadata"]
            http_code = response_meta["HTTPStatusCode"]
            return http_code
        except ASLETLException as ase:
            raise ASLETLException(self.__class__.__name__,"Dynamo DB Fetch Error "+str(ase))
        except Exception as e:
            raise ASLETLException(self.__class__.__name__,"Dynamo DB Fetch Error "+str(e))

    def get_ocsf_required_data(self,class_name, col_mandatory_type):
        ocsf_reference_dict_return = None
        try:
            refrence_dynamo_client = ASLDynamoReader(self.args["region_name"], self.args["ddb_reference_table"])
            ocsf_reference_dict_return = refrence_dynamo_client.fetch_all_attributes("class_name", "requirement", class_name,col_mandatory_type)
            return ocsf_reference_dict_return
        except ASLETLException as asle:
            raise ASLETLException(asle.custom_error_message)

    def fetch_job_status(self,key_map, table_name):
            item_map = dict()
            try:
                table_writer = ASLDynamoReader(self.args["region_name"], table_name)
                response = table_writer.get_item_from_dynamo(key_map)
                if "Item" in response.keys():
                    item_map = response["Item"]
                    return item_map
                else:
                    return item_map
            except ASLETLException as ase:
                raise ASLETLException(self.__class__.__name__,"Dynamo DB Fetch Error "+str(ase))

    def fetch_data_from_dynamo(self,table_name, partion_col, sort_col, partition_value, sort_value):
        try:
            dynamo_reader = ASLDynamoReader(self.args["region_name"], table_name)
            all_data = dynamo_reader.fetch_all_attributes(partion_col, sort_col, partition_value, sort_value)
            return all_data
        except ASLETLException as ase:
            raise ASLETLException(ase)

    def get_metadata_mapping(self,table_name,p_key,s_key,p_val,s_value):
        meta_data_dict = dict()
        try:
            meta_data_dict = self.fetch_data_from_dynamo(table_name, p_key, s_key,
                                                      p_val, s_value)
            return meta_data_dict

        except ASLETLException as ase:
            raise ASLETLException(self.__class__.__name__,"Error occured while calling the dynamo for metadata")

    def update_ocsf_with_partition(self,ocsfdf,metadata_mapping):

        try:
            ocsfdf = ocsfdf.withColumn("hive_style_partition",
                                       lit(metadata_mapping["hive_style_partition"]))\
                .withColumn("hour_level_partition",lit(metadata_mapping["hour_level_partition"])).withColumn(
                "load_type", lit(metadata_mapping["load_type"]))
            return ocsfdf
        except ASLETLException as ase:
            raise ASLETLException(ase)

    def transform_src_target(self, parentName, schema):

        returnList = []
        for fl in schema.fields:
            if isinstance(fl.dataType, StructType):
                try:
                    newParentName = str(parentName) + "." + str(fl.name)
                    listReturn = self.transform_src_target(newParentName, fl.dataType)
                    returnList.append(listReturn)
                except:
                    logger.error(f"Seems like Array of Struct Parent Name {parentName}")
                    listReturn = self.transform_src_target(parentName, fl.dataType)
                    returnList.append(listReturn)
            elif isinstance(fl.dataType, ArrayType):
                sList = []
                newParentName = str(parentName) + "." + str(fl.name)
                listReturn = self.transform_src_target(newParentName, fl.dataType.elementType)
                sList.append(listReturn)
                returnList.append(sList)

            else:
                key = parentName + "." + fl.name

                if key in self.allSourceMappedCols:
                    cName = self.target_source_dict.get(key)
                    returnList.append(cName)
                else:
                    returnList.append(key)
                    self.unmapped_required_fields.append(key)

        return tuple(returnList)

    def transform(self, schema):
        confirmList = []
        for f in schema.fields:

            if isinstance(f.dataType, StructType):
                sList = []
                listReturn = self.transform_src_target(f.name, f.dataType)
                confirmList.append(listReturn)

            elif isinstance(f.dataType, ArrayType):
                emptyT = ()
                sList = []
                listReturn = self.transform_src_target(f.name, f.dataType.elementType)
                sList.append(listReturn)
                confirmList.append(sList)
            else:
                if f.name in self.allSourceMappedCols:
                    cName = self.target_source_dict.get(f.name)
                    confirmList.append(cName)
                else:
                    confirmList.append(f.name)
                    self.unmapped_required_fields.append(f.name)

        return tuple(confirmList)

    def create_json_from_dataframe(self,df,source_target_ocsf_dict):
        columns = [col for col in df.columns if col.startswith('enrichment.')]

        json_dict = {}
        for col in columns:
            source_target_ocsf_dict[col] =col
            keys = col.split('.')[1:]
            current_level = json_dict

            for key in keys[:-1]:
                if key not in current_level:
                    current_level[key] = {}
                current_level = current_level[key]

            current_level[keys[-1]] = 'string'

        json_str = json.dumps(json_dict)
        return json_str,source_target_ocsf_dict

    def replace_enrichment_in_json(self,df, ddb_json,source_target_ocsf_dict):
        enrichment_json_str,source_target_ocsf_dict_updated = self.create_json_from_dataframe(df,source_target_ocsf_dict)
        enrichment_json = json.loads(enrichment_json_str)

        ddb_json['enrichment'] = [enrichment_json]

        return ddb_json,source_target_ocsf_dict_updated
    
    def trigger_etl_flow(self):

        st_time = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        
        current_region=self.args["region_name"]
        source_df = self.read_source_data(self.args).cache()
        src_log_type = self.args["source_log_type"]
        source_target_dict, target_schema,default_values_dict = self.source_target_oscf_mapping(src_log_type)
        source_target_ocsf_dict = json.loads(source_target_dict)
        if default_values_dict:
            default_values_dict= json.loads(default_values_dict)
            for key,value in default_values_dict.items():
                source_target_ocsf_dict[key]=key

        meta_data_dict = self.get_metadata_mapping(self.args["ddb_metadata_table"],"source_log_type","load_type",
                                                   self.args["source_log_type"], self.args["load_type"])
        account_id = meta_data_dict["source_account_id"]
        source_target_ocsf_dict["input_file_name"] = "input_file_name"
        target_schema_json = json.loads(target_schema)
        target_schema_json["input_file_name"] ='string'

        if meta_data_dict["is_enrichment_required"] == "true":
                    target_schema,source_target_ocsf_dict = self.replace_enrichment_in_json(source_df,target_schema_json,source_target_ocsf_dict)

        self.target_source_dict = self.reverse_the_dict(source_target_ocsf_dict)

        target_schema_str = json.dumps(target_schema_json)

        target_schema_without_brackets = target_schema_str.lstrip('"').rstrip('"').lstrip("{").rstrip("}").replace('\\','')
        target_schema_modified = target_schema_without_brackets.replace("{","struct<").replace("}",">").replace("[","array<").replace("]",">").replace('"','')
        ocsf_tgt_schema = _parse_datatype_string(target_schema_modified)

        self.allSourceMappedCols = self.target_source_dict.keys()
        complete_src_tgt_mapping_data = self.transform(ocsf_tgt_schema)
        source_df_req = reduce(lambda new_df, i: new_df.withColumn(i, lit(None)), self.unmapped_required_fields, source_df)
        ocsf_reference_dict = self.get_ocsf_required_data(meta_data_dict.get("ocsf_class_name"), "required")
        for key, value in ocsf_reference_dict.items():
            if key == "transformed_attribute":
                req_transformed_cols = value

        updateDF = self.add_transformed_ocsf_required_fields(ocsf_reference_dict, self.unmapped_required_fields,
                                                        req_transformed_cols,
                                                        source_df_req)
        
        calculatedDF = updateDF.withColumn("type_uid_added",
                                           (F.col('class_uid') * 100 + F.col('activity_id')).cast("int")).drop(
            "type_uid")
        calculatedDF = calculatedDF.withColumnRenamed("type_uid_added", "type_uid")

        def assignDfToCols( x, compList):
            returnList = list()
            rddToMap = x
            for cols in compList:
                if isinstance(cols, list):
                    tListtoApp = assignDfToCols(rddToMap, cols)
                    returnList.append(tListtoApp)
                elif isinstance(cols, tuple):
                    tListtoApp = assignDfToCols(rddToMap, cols)
                    returnList.append(tListtoApp)
                else:
                    cData = rddToMap[cols]
                    returnList.append(cData)

            return returnList

        ct = calculatedDF.rdd.map(lambda row: assignDfToCols(row, complete_src_tgt_mapping_data))

        oscfTargetDF = self.spark.createDataFrame(ct, ocsf_tgt_schema)

        ocsf_with_partition = self.update_ocsf_with_partition(oscfTargetDF,meta_data_dict)
        
        if meta_data_dict["is_source_partitioned"] == 'true':
            ocsf_with_partition = ocsf_with_partition\
                .withColumn("year",when(col("hive_style_partition") == "true",regexp_extract(col("input_file_name"),'(.)(year=)(\w+)',3))
                                    .otherwise(when(col("hour_level_partition") == "false",element_at(split(col("input_file_name"),'/'),-4))
                                                .otherwise(element_at(split(col("input_file_name"),'/'),-5))))\
                .withColumn("month", when(col("hive_style_partition") == "true",regexp_extract(col("input_file_name"), '(.)(month=)(\w+)', 3))
                                    .otherwise(when(col("hour_level_partition") == "false",element_at(split(col("input_file_name"), '/'), -3))
                                                .otherwise(element_at(split(col("input_file_name"), '/'), -4))))\
                .withColumn("day", when(col("hive_style_partition") == "true",regexp_extract(col("input_file_name"), '(.)(day=)(\w+)', 3))
                            .otherwise(when(col("hour_level_partition") == "false", element_at(split(col("input_file_name"), '/'), -2))
                                        .otherwise(element_at(split(col("input_file_name"), '/'), -3))))\
                .withColumn("eventDay",when(col("load_type") == "historical", concat(col("year"), col("month"), col("day"))) \
                                        .otherwise(date_format(col("time"), "yyyyMMdd")))\
                .withColumn("region",lit(current_region))\
                .withColumn("accountId", lit(account_id))\
                .drop("year","month","day")
                
        else:
            ocsf_with_partition = ocsf_with_partition.withColumn("accountId", lit(account_id))\
            .withColumn("eventDay", lit(date_format(current_date(), "yyyyMMdd")))\
            .withColumn("region",lit(current_region))\
            .drop("year","month","day")

        ocsf_with_partition = ocsf_with_partition.drop("input_file_name","hive_style_partition","hour_level_partition","load_type")
        path = "s3a://" + meta_data_dict["target_s3_bucket"] + "/" + meta_data_dict["target_s3_prefix"]

        self.spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        ocsf_with_partition.write.partitionBy("region", "accountId","eventDay").mode("overwrite").option("compression","zstd").parquet(path)
        end_time = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        status_map = dict()
        logger.info(f"Writing done for partition : {self.args['partition_to_process']}")

        status_map["job_name"] = self.args["source_log_type"]+"-" + self.args["partition_to_process"]
        status_map["load_type"] = self.args["load_type"]
        update_map = self.fetch_job_status(status_map, self.args["asl_status_table"])
        logger.info(update_map)
        if len(update_map) == 0:
            update_map["job_name"] = self.args["source_log_type"]+ self.args["partition_to_process"]
            update_map["load_type"] = self.args["load_type"]
        update_map["start_time"] = st_time
        update_map["end_time"] = end_time
        update_map["execution_engine"] = self.args["execution_engine"]
        update_map["load_completed"] = "true"
        self.update_job_run_status(update_map, self.args["asl_status_table"])
        logger.info("Processing complete and dynamo db run status table updated")
