/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.validation;

import org.apache.flink.api.java.utils.ParameterTool;

public class RangeConstraint implements Constraint {
    private final String parameterName;
    private final Double minValue;
    private final Double maxValue;
    private final boolean minInclusive;
    private final boolean maxInclusive;
    private final Severity severity;

    private RangeConstraint(Builder builder) {
        this.parameterName = builder.parameterName;
        this.minValue = builder.minValue;
        this.maxValue = builder.maxValue;
        this.minInclusive = builder.minInclusive;
        this.maxInclusive = builder.maxInclusive;
        this.severity = builder.severity;
    }

    @Override
    public String getParameterName() {
        return parameterName;
    }

    @Override
    public String getConstraintDescription() {
        StringBuilder sb = new StringBuilder();
        sb.append(minInclusive ? "[" : "(");
        sb.append(minValue != null ? minValue : "-∞");
        sb.append(", ");
        sb.append(maxValue != null ? maxValue : "+∞");
        sb.append(maxInclusive ? "]" : ")");
        return "Value must be in range " + sb.toString();
    }

    @Override
    public ValidationResult validate(ParameterTool parameters, DefaultValueTracker tracker) {
        String rawValue = parameters.get(parameterName);
        if (rawValue == null) {
            if (tracker.hasDefaultValue(parameterName)) {
                rawValue = tracker.getDefaultValue(parameterName);
            } else {
                return ValidationResult.passed(parameterName, null, tracker.getSource(parameterName),
                        "Parameter not set, skipping range check");
            }
        }

        double numericValue;
        try {
            numericValue = Double.parseDouble(rawValue);
        } catch (NumberFormatException e) {
            return new ValidationResult(
                    parameterName,
                    rawValue,
                    false,
                    tracker.getSource(parameterName),
                    "Cannot parse value as numeric: " + rawValue,
                    severity,
                    getConstraintDescription()
            );
        }

        boolean valid = true;
        StringBuilder errorMsg = new StringBuilder();

        if (minValue != null) {
            if (minInclusive) {
                if (numericValue < minValue) {
                    valid = false;
                    errorMsg.append("Value ").append(numericValue).append(" < min ").append(minValue);
                }
            } else {
                if (numericValue <= minValue) {
                    valid = false;
                    errorMsg.append("Value ").append(numericValue).append(" <= min ").append(minValue);
                }
            }
        }

        if (maxValue != null) {
            if (errorMsg.length() > 0) {
                errorMsg.append("; ");
            }
            if (maxInclusive) {
                if (numericValue > maxValue) {
                    valid = false;
                    errorMsg.append("Value ").append(numericValue).append(" > max ").append(maxValue);
                }
            } else {
                if (numericValue >= maxValue) {
                    valid = false;
                    errorMsg.append("Value ").append(numericValue).append(" >= max ").append(maxValue);
                }
            }
        }

        if (valid) {
            return ValidationResult.passed(parameterName, rawValue, tracker.getSource(parameterName),
                    "Value " + numericValue + " is within valid range");
        } else {
            return new ValidationResult(
                    parameterName,
                    rawValue,
                    false,
                    tracker.getSource(parameterName),
                    errorMsg.toString(),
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
        private Double minValue;
        private Double maxValue;
        private boolean minInclusive = true;
        private boolean maxInclusive = true;
        private Severity severity = Severity.ERROR;

        public Builder parameterName(String parameterName) {
            this.parameterName = parameterName;
            return this;
        }

        public Builder min(double minValue) {
            this.minValue = minValue;
            return this;
        }

        public Builder minExclusive(double minValue) {
            this.minValue = minValue;
            this.minInclusive = false;
            return this;
        }

        public Builder max(double maxValue) {
            this.maxValue = maxValue;
            return this;
        }

        public Builder maxExclusive(double maxValue) {
            this.maxValue = maxValue;
            this.maxInclusive = false;
            return this;
        }

        public Builder severity(Severity severity) {
            this.severity = severity;
            return this;
        }

        public RangeConstraint build() {
            if (parameterName == null || parameterName.isEmpty()) {
                throw new IllegalArgumentException("parameterName is required");
            }
            if (minValue == null && maxValue == null) {
                throw new IllegalArgumentException("At least one of minValue or maxValue must be set");
            }
            return new RangeConstraint(this);
        }
    }
}
