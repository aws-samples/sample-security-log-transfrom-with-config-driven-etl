# Copyright 2025 Amazon.com and its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

# Publish SNS notification to topic ARN
def send_sns_notification(sns_client, TOPIC_ARN, message, subject):
    msg = str(message)
    sns_client.publish(TopicArn=TOPIC_ARN, Message=msg, Subject=subject)