/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.validation;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

public class ValidationReport {
    private final List<ValidationResult> results = new ArrayList<>();
    private final Instant reportTime;
    private final String context;

    public ValidationReport() {
        this(null);
    }

    public ValidationReport(String context) {
        this.reportTime = Instant.now();
        this.context = context;
    }

    public void addResult(ValidationResult result) {
        results.add(result);
    }

    public void addAll(List<ValidationResult> newResults) {
        results.addAll(newResults);
    }

    public List<ValidationResult> getResults() {
        return Collections.unmodifiableList(results);
    }

    public List<ValidationResult> getFailedResults() {
        return results.stream()
                .filter(ValidationResult::isFailed)
                .collect(Collectors.toList());
    }

    public List<ValidationResult> getErrorResults() {
        return results.stream()
                .filter(r -> r.isFailed() && r.getSeverity() == Constraint.Severity.ERROR)
                .collect(Collectors.toList());
    }

    public List<ValidationResult> getWarningResults() {
        return results.stream()
                .filter(r -> r.isFailed() && r.getSeverity() == Constraint.Severity.WARNING)
                .collect(Collectors.toList());
    }

    public List<ValidationResult> getPassedResults() {
        return results.stream()
                .filter(ValidationResult::isPassed)
                .collect(Collectors.toList());
    }

    public boolean hasErrors() {
        return results.stream()
                .anyMatch(r -> r.isFailed() && r.getSeverity() == Constraint.Severity.ERROR);
    }

    public boolean hasWarnings() {
        return results.stream()
                .anyMatch(r -> r.isFailed() && r.getSeverity() == Constraint.Severity.WARNING);
    }

    public boolean isAllPassed() {
        return results.stream().allMatch(ValidationResult::isPassed);
    }

    public int getTotalCount() {
        return results.size();
    }

    public int getErrorCount() {
        return (int) results.stream()
                .filter(r -> r.isFailed() && r.getSeverity() == Constraint.Severity.ERROR)
                .count();
    }

    public int getWarningCount() {
        return (int) results.stream()
                .filter(r -> r.isFailed() && r.getSeverity() == Constraint.Severity.WARNING)
                .count();
    }

    public int getPassedCount() {
        return (int) results.stream().filter(ValidationResult::isPassed).count();
    }

    public Instant getReportTime() {
        return reportTime;
    }

    public String getContext() {
        return context;
    }

    public String generateSummary() {
        StringBuilder sb = new StringBuilder();
        sb.append("========== Parameter Validation Report ==========\n");
        if (context != null) {
            sb.append("Context: ").append(context).append("\n");
        }
        sb.append("Generated at: ").append(reportTime).append("\n");
        sb.append(String.format("Total: %d | Passed: %d | Errors: %d | Warnings: %d%n",
                getTotalCount(), getPassedCount(), getErrorCount(), getWarningCount()));
        sb.append("=================================================\n\n");

        List<ValidationResult> errors = getErrorResults();
        if (!errors.isEmpty()) {
            sb.append("--- ERRORS ---\n");
            for (ValidationResult r : errors) {
                sb.append(r.toStructuredString()).append("\n");
            }
        }

        List<ValidationResult> warnings = getWarningResults();
        if (!warnings.isEmpty()) {
            sb.append("--- WARNINGS ---\n");
            for (ValidationResult r : warnings) {
                sb.append(r.toStructuredString()).append("\n");
            }
        }

        if (!errors.isEmpty() || !warnings.isEmpty()) {
            sb.append("\nRecommended Actions:\n");
            for (ValidationResult r : errors) {
                sb.append(String.format("  [ERROR] Fix '%s': %s (source: %s)%n",
                        r.getParameterName(), r.getMessage(), r.getSource().getDescription()));
            }
            for (ValidationResult r : warnings) {
                sb.append(String.format("  [WARN]  Review '%s': %s%n",
                        r.getParameterName(), r.getMessage()));
            }
        } else {
            sb.append("All parameter validations passed successfully!\n");
        }

        return sb.toString();
    }

    public String toJson() {
        StringBuilder sb = new StringBuilder();
        sb.append("{");
        sb.append("\"context\":").append(context != null ? "\"" + context + "\"" : "null").append(",");
        sb.append("\"reportTime\":\"").append(reportTime.toString()).append("\",");
        sb.append("\"summary\":{");
        sb.append("\"total\":").append(getTotalCount()).append(",");
        sb.append("\"passed\":").append(getPassedCount()).append(",");
        sb.append("\"errors\":").append(getErrorCount()).append(",");
        sb.append("\"warnings\":").append(getWarningCount());
        sb.append("},");
        sb.append("\"results\":[");
        sb.append(results.stream()
                .map(ValidationResult::toJson)
                .collect(Collectors.joining(",")));
        sb.append("]");
        sb.append("}");
        return sb.toString();
    }

    public void throwIfErrors() throws ParameterValidationException {
        if (hasErrors()) {
            throw new ParameterValidationException(
                    String.format("Parameter validation failed with %d errors and %d warnings",
                            getErrorCount(), getWarningCount()),
                    this
            );
        }
    }
}
