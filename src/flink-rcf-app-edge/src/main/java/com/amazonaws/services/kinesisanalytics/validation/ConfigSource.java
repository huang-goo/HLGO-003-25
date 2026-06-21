/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.validation;

public enum ConfigSource {
    COMMAND_LINE("Command Line Arguments"),
    APPLICATION_PROPERTIES("Kinesis Analytics Application Properties"),
    DEFAULT_VALUE("Default Value"),
    HOT_REFRESH("Runtime Hot Refresh"),
    UNKNOWN("Unknown");

    private final String description;

    ConfigSource(String description) {
        this.description = description;
    }

    public String getDescription() {
        return description;
    }
}
