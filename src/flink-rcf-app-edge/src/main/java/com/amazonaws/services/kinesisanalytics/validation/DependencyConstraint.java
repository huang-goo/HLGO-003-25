/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.validation;

import org.apache.flink.api.java.utils.ParameterTool;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.BiPredicate;

public class DependencyConstraint implements Constraint {
    private final String parameterName;
    private final String description;
    private final List<String> dependentParameters;
    private final BiPredicate<ParameterTool, DefaultValueTracker> validator;
    private final Severity severity;

    private DependencyConstraint(Builder builder) {
        this.parameterName = builder.parameterName;
        this.description = builder.description;
        this.dependentParameters = new ArrayList<>(builder.dependentParameters);
        this.validator = builder.validator;
        this.severity = builder.severity;
    }

    @Override
    public String getParameterName() {
        return parameterName;
    }

    @Override
    public String getConstraintDescription() {
        return description + " (depends on: " + String.join(", ", dependentParameters) + ")";
    }

    @Override
    public ValidationResult validate(ParameterTool parameters, DefaultValueTracker tracker) {
        try {
            boolean valid = validator.test(parameters, tracker);
            String actualValue = resolveValue(parameterName, parameters, tracker);

            if (valid) {
                return ValidationResult.passed(parameterName, actualValue, tracker.getSource(parameterName),
                        "Dependency constraint satisfied for '" + parameterName + "'");
            } else {
                return new ValidationResult(
                        parameterName,
                        actualValue,
                        false,
                        tracker.getSource(parameterName),
                        "Dependency constraint violated: " + description,
                        severity,
                        getConstraintDescription()
                );
            }
        } catch (Exception e) {
            String actualValue = resolveValue(parameterName, parameters, tracker);
            return new ValidationResult(
                    parameterName,
                    actualValue,
                    false,
                    tracker.getSource(parameterName),
                    "Error evaluating dependency constraint: " + e.getMessage(),
                    severity,
                    getConstraintDescription()
            );
        }
    }

    private String resolveValue(String name, ParameterTool parameters, DefaultValueTracker tracker) {
        String value = parameters.get(name);
        if (value == null && tracker.hasDefaultValue(name)) {
            value = tracker.getDefaultValue(name);
        }
        return value;
    }

    public List<String> getDependentParameters() {
        return dependentParameters;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static Builder requireAllPresent(String parameterName, String... requiredParams) {
        return builder()
                .parameterName(parameterName)
                .dependentParameters(requiredParams)
                .description("All of [" + String.join(", ", requiredParams) + "] must be present when '" + parameterName + "' is set")
                .validator((params, tracker) -> {
                    String paramValue = params.get(parameterName);
                    if (paramValue == null || paramValue.isEmpty()) {
                        return true;
                    }
                    for (String required : requiredParams) {
                        String requiredValue = params.get(required);
                        if (requiredValue == null || requiredValue.isEmpty()) {
                            if (!tracker.hasDefaultValue(required)) {
                                return false;
                            }
                        }
                    }
                    return true;
                });
    }

    public static Builder requireMutualExclusive(String parameterName, String... exclusiveParams) {
        return builder()
                .parameterName(parameterName)
                .dependentParameters(exclusiveParams)
                .description("Only one of [" + parameterName + ", " + String.join(", ", exclusiveParams) + "] can be set")
                .validator((params, tracker) -> {
                    int count = 0;
                    if (isSet(parameterName, params, tracker)) count++;
                    for (String exclusive : exclusiveParams) {
                        if (isSet(exclusive, params, tracker)) count++;
                    }
                    return count <= 1;
                });
    }

    private static boolean isSet(String name, ParameterTool params, DefaultValueTracker tracker) {
        String value = params.get(name);
        if (value != null && !value.isEmpty()) {
            return true;
        }
        return tracker.hasDefaultValue(name) && tracker.getSource(name) != ConfigSource.DEFAULT_VALUE;
    }

    public static class Builder {
        private String parameterName;
        private String description = "Custom dependency constraint";
        private List<String> dependentParameters = new ArrayList<>();
        private BiPredicate<ParameterTool, DefaultValueTracker> validator;
        private Severity severity = Severity.ERROR;

        public Builder parameterName(String parameterName) {
            this.parameterName = parameterName;
            return this;
        }

        public Builder description(String description) {
            this.description = description;
            return this;
        }

        public Builder dependentParameters(String... params) {
            this.dependentParameters.addAll(Arrays.asList(params));
            return this;
        }

        public Builder dependentParameters(List<String> params) {
            this.dependentParameters.addAll(params);
            return this;
        }

        public Builder validator(BiPredicate<ParameterTool, DefaultValueTracker> validator) {
            this.validator = validator;
            return this;
        }

        public Builder severity(Severity severity) {
            this.severity = severity;
            return this;
        }

        public DependencyConstraint build() {
            if (parameterName == null || parameterName.isEmpty()) {
                throw new IllegalArgumentException("parameterName is required");
            }
            if (validator == null) {
                throw new IllegalArgumentException("validator is required");
            }
            return new DependencyConstraint(this);
        }
    }
}
