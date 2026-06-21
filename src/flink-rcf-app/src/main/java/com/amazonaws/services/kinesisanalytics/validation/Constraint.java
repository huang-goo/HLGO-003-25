/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.validation;

import org.apache.flink.api.java.utils.ParameterTool;

public interface Constraint {
    String getParameterName();

    String getConstraintDescription();

    ValidationResult validate(ParameterTool parameters, DefaultValueTracker tracker);

    enum Severity {
        ERROR,
        WARNING,
        INFO
    }
}
