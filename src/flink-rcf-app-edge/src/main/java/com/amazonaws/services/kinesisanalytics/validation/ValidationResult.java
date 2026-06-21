/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.validation;

import java.time.Instant;

public class ValidationResult {
    private final String parameterName;
    private final String actualValue;
    private final boolean passed;
    private final ConfigSource source;
    private final String message;
    private final Constraint.Severity severity;
    private final String constraintDescription;
    private final Instant validationTime;

    public ValidationResult(String parameterName, String actualValue, boolean passed,
                            ConfigSource source, String message,
                            Constraint.Severity severity, String constraintDescription) {
        this.parameterName = parameterName;
        this.actualValue = actualValue;
        this.passed = passed;
        this.source = source;
        this.message = message;
        this.severity = severity;
        this.constraintDescription = constraintDescription;
        this.validationTime = Instant.now();
    }

    public static ValidationResult passed(String parameterName, String actualValue, ConfigSource source, String message) {
        return new ValidationResult(parameterName, actualValue, true, source, message,
                Constraint.Severity.INFO, null);
    }

    public static ValidationResult failed(String parameterName, String actualValue, ConfigSource source,
                                          String message, Constraint.Severity severity, String constraintDescription) {
        return new ValidationResult(parameterName, actualValue, false, source, message, severity, constraintDescription);
    }

    public String getParameterName() {
        return parameterName;
    }

    public String getActualValue() {
        return actualValue;
    }

    public boolean isPassed() {
        return passed;
    }

    public boolean isFailed() {
        return !passed;
    }

    public ConfigSource getSource() {
        return source;
    }

    public String getMessage() {
        return message;
    }

    public Constraint.Severity getSeverity() {
        return severity;
    }

    public String getConstraintDescription() {
        return constraintDescription;
    }

    public Instant getValidationTime() {
        return validationTime;
    }

    public String toStructuredString() {
        StringBuilder sb = new StringBuilder();
        sb.append(String.format("[%s] %s - %s%n",
                passed ? "PASS" : (severity != null ? severity.name() : "FAIL"),
                parameterName,
                passed ? "OK" : "VIOLATION"));
        sb.append(String.format("  Value: %s%n", actualValue != null ? actualValue : "(null)"));
        sb.append(String.format("  Source: %s%n", source.getDescription()));
        sb.append(String.format("  Message: %s%n", message));
        if (constraintDescription != null && !passed) {
            sb.append(String.format("  Constraint: %s%n", constraintDescription));
        }
        sb.append(String.format("  Validated at: %s%n", validationTime));
        return sb.toString();
    }

    public String toJson() {
        StringBuilder sb = new StringBuilder();
        sb.append("{");
        sb.append("\"parameterName\":\"").append(escapeJson(parameterName)).append("\",");
        sb.append("\"actualValue\":").append(actualValue != null ? "\"" + escapeJson(actualValue) + "\"" : "null").append(",");
        sb.append("\"passed\":").append(passed).append(",");
        sb.append("\"source\":\"").append(source.name()).append("\",");
        sb.append("\"message\":\"").append(escapeJson(message)).append("\",");
        sb.append("\"severity\":\"").append(severity != null ? severity.name() : "NONE").append("\",");
        if (constraintDescription != null) {
            sb.append("\"constraintDescription\":\"").append(escapeJson(constraintDescription)).append("\",");
        }
        sb.append("\"validationTime\":\"").append(validationTime.toString()).append("\"");
        sb.append("}");
        return sb.toString();
    }

    private static String escapeJson(String s) {
        if (s == null) return "";
        return s.replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\n", "\\n")
                .replace("\r", "\\r")
                .replace("\t", "\\t");
    }
}
