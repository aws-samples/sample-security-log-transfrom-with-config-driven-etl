# Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import json

def get_vpc_info():
    print("The VPC must have PRIVATE_WITH_EGRESS subnets available.")
    vpc_id = input("Provide your VPC ID: ").strip()
    print("Enter a comma separated list (no extra spaces) of security group IDs needed to communicate with VPC endpoints \n and establish outbound internet access in PRIVATE_WITH_EGRESS subnets.")
    vpc_sec_group_ids = input("EG) sec-group-id1,sec-group-id2: ").strip().split(",")
    print(f"{len(vpc_sec_group_ids)} Security groups provided {vpc_sec_group_ids}")

    return vpc_id,vpc_sec_group_ids

def main():
    vpc_id = None
    vpc_sec_group_ids = None
    using_enrichment = False
    enchancement_secret_id = None
    jdbc_conn_url = None
    glue_conn_az =  None
    glue_conn_sec_group_ids = None
    glue_conn_subnet_id = None
    enhancement_conn_name = None
    create_vpc = False
    max_azs = None
    create_target_bucket = True
    asl_target_bucket = None
    cron_schedule = None
    source_log_type = None
    load_type = None
    full_load = False
    execution_engine = None
    
    own_bucket = input("Will provide your own target bucket? If not, one will be created for you. Y/N: ").upper()
    create_target_bucket = True if own_bucket=="N" else False
    if not create_target_bucket:
        asl_target_bucket = input("[CASE SENSITIVE] Name of the already exisiting S3 target bucket: ")
    else:
        asl_target_bucket="secure-datalake-target-{ACCOUNT_ID}-{REGION_NAME}"

    using_enrichment = input("Will you be using an enrichment database? Y/N: ").upper()
    using_enrichment = True if using_enrichment=="Y" else False

    if using_enrichment:
        print("The enrichment DB must already exist in a VPC where the solution will also be deployed.")
        vpc_id,vpc_sec_group_ids = get_vpc_info()

        print("Now some questions about your enrichment DB. A Glue connection will be created to access it.")
        enhancement_conn_name = input("Name you want to give to the Glue connection. [asl-etl-enrichment-conn]: ").strip()
        enhancement_conn_name = "asl-etl-enhancement-conn" if enhancement_conn_name=="" else enhancement_conn_name
        
        glue_conn_subnet_id = input("Subnet ID where the enrichment DB exists: ").strip()
        glue_conn_az = input("Availability zone where the enrichment DB exists: ").strip()
        glue_conn_sec_group_ids = input("Comma separated list of the security groups needed to access the encrichment DB. EG) sec-group-id1,sec-group-id2: ").strip().split(",")
        print(f"{len(glue_conn_sec_group_ids)} Security groups provided {glue_conn_sec_group_ids}")
        enchancement_secret_id = input("Provide the AWS Secrets Manager Secret ID containing the DB's credentials. EG) aslsample/customersecret: ").strip()
        jdbc_conn_url = input("Provide the JDBC connection URL of the enrichment DB. EG) jdbc:mysql://... : ").strip()
        
        
    else:
        own_vpc = input("Do you want to deploy the solution into your own VPC? Y/N: ").upper()
        create_vpc = False if own_vpc=="Y" else True

        if not create_vpc:
            vpc_id,vpc_sec_group_ids = get_vpc_info()
        else:
            print("A VPC will be created.")
            subnet_input = input("Enter the number of availability zones (subnets) to create for the VPC. [2]: ")
            subnet_input = 2 if subnet_input=="" else subnet_input
            max_azs = int(subnet_input)
    
    print("Almost Done! Some questions about the main ETL.")
    cron_schedule = input("CRON syntax schedule for the ETL. Defaults to everyday at noon [0 12 * * ? *]: ")
    cron_schedule = "0 12 * * ? *" if cron_schedule=="" else cron_schedule
    source_log_type = input("Source log type. [s3-access-log]: ")
    source_log_type = "s3-access-log" if source_log_type=="" else source_log_type
    load_type = input("Load type. (daily/weekly/ monthly/historical). [historical]: ")
    load_type = "historical" if load_type=="" else load_type
    full_load = input("Full Load every ETL Run. (true/false) [false]: ")
    full_load = "false" if full_load=="" else full_load
    execution_engine = input("Engine to use for ETL. (emr-serverless/glue). [glue]: ")
    execution_engine = "glue" if execution_engine=="" else execution_engine

    cfg = {
        "vpc_id" : vpc_id,
        "vpc_sec_group_ids" : vpc_sec_group_ids,
        "using_enrichment" : using_enrichment,
        "enchancement_secret_id" : enchancement_secret_id,
        "jdbc_conn_url" : jdbc_conn_url,
        "glue_conn_az" : glue_conn_az,
        "glue_conn_sec_group_ids" : glue_conn_sec_group_ids,
        "glue_conn_subnet_id" : glue_conn_subnet_id,
        "enhancement_conn_name" : enhancement_conn_name,
        "create_vpc" : create_vpc,
        "max_azs" : max_azs,
        "asl_target_bucket" : asl_target_bucket,
        "cron_schedule" : cron_schedule,
        "source_log_type" : source_log_type,
        "load_type" : load_type,
        "full_load" : full_load,
        "execution_engine" : execution_engine,
        "create_target_bucket":create_target_bucket
    }
    
    with open('asl_config.json', 'w', encoding ='utf8') as json_file:
        json.dump(cfg, json_file, indent=2)

    print("Created config.")
    print(json.dumps(json.load(open("asl_config.json")),indent=2))

if __name__ == "__main__":
    main()