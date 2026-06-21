/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.validation;

public class ParameterValidationException extends RuntimeException {
    private final ValidationReport report;

    public ParameterValidationException(String message, ValidationReport report) {
        super(message);
        this.report = report;
    }

    public ParameterValidationException(String message, ValidationReport report, Throwable cause) {
        super(message, cause);
        this.report = report;
    }

    public ValidationReport getValidationReport() {
        return report;
    }

    public String getStructuredMessage() {
        StringBuilder sb = new StringBuilder();
        sb.append(getMessage()).append("\n\n");
        if (report != null) {
            sb.append(report.generateSummary());
        }
        return sb.toString();
    }
}
