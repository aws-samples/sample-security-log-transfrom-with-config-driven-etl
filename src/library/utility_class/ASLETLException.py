# Copyright 2025 Amazon.com and its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0


class ASLETLException(Exception):

    def __init__(self, class_name,message):
        self.class_name = class_name
        self.message = message
        self.custom_error_message = "Error Occured "+ class_name+ message
        super().__init__(self.custom_error_message)