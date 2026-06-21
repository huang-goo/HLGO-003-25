/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.validation;

import org.apache.flink.api.java.utils.ParameterTool;

import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class EnumConstraint implements Constraint {
    private final String parameterName;
    private final Set<String> allowedValues;
    private final boolean caseSensitive;
    private final Severity severity;

    private EnumConstraint(Builder builder) {
        this.parameterName = builder.parameterName;
        this.allowedValues = new HashSet<>(builder.allowedValues);
        this.caseSensitive = builder.caseSensitive;
        this.severity = builder.severity;
    }

    @Override
    public String getParameterName() {
        return parameterName;
    }

    @Override
    public String getConstraintDescription() {
        return "Value must be one of: " + String.join(", ", allowedValues);
    }

    @Override
    public ValidationResult validate(ParameterTool parameters, DefaultValueTracker tracker) {
        String rawValue = parameters.get(parameterName);
        if (rawValue == null) {
            if (tracker.hasDefaultValue(parameterName)) {
                rawValue = tracker.getDefaultValue(parameterName);
            } else {
                return ValidationResult.passed(parameterName, null, tracker.getSource(parameterName),
                        "Parameter not set, skipping enum check");
            }
        }

        String compareValue = caseSensitive ? rawValue : rawValue.toLowerCase();
        Set<String> compareSet = new HashSet<>();
        for (String allowed : allowedValues) {
            compareSet.add(caseSensitive ? allowed : allowed.toLowerCase());
        }

        if (compareSet.contains(compareValue)) {
            return ValidationResult.passed(parameterName, rawValue, tracker.getSource(parameterName),
                    "Value '" + rawValue + "' is in allowed set");
        } else {
            return new ValidationResult(
                    parameterName,
                    rawValue,
                    false,
                    tracker.getSource(parameterName),
                    "Value '" + rawValue + "' is not allowed. Allowed values: " + String.join(", ", allowedValues),
                    severity,
                    getConstraintDescription()
            );
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String parameterName;
        private List<String> allowedValues;
        private boolean caseSensitive = true;
        private Severity severity = Severity.ERROR;

        public Builder parameterName(String parameterName) {
            this.parameterName = parameterName;
            return this;
        }

        public Builder allowedValues(String... values) {
            this.allowedValues = Arrays.asList(values);
            return this;
        }

        public Builder allowedValues(List<String> values) {
            this.allowedValues = values;
            return this;
        }

        public Builder caseInsensitive() {
            this.caseSensitive = false;
            return this;
        }

        public Builder caseSensitive(boolean caseSensitive) {
            this.caseSensitive = caseSensitive;
            return this;
        }

        public Builder severity(Severity severity) {
            this.severity = severity;
            return this;
        }

        public EnumConstraint build() {
            if (parameterName == null || parameterName.isEmpty()) {
                throw new IllegalArgumentException("parameterName is required");
            }
            if (allowedValues == null || allowedValues.isEmpty()) {
                throw new IllegalArgumentException("allowedValues must not be empty");
            }
            return new EnumConstraint(this);
        }
    }
}
