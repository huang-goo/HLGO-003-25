/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.validation;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class ParamMeta {
    private final String name;
    private final String description;
    private final Class<?> type;
    private final String defaultValue;
    private final boolean required;
    private final List<Constraint> constraints;

    private ParamMeta(Builder builder) {
        this.name = builder.name;
        this.description = builder.description;
        this.type = builder.type;
        this.defaultValue = builder.defaultValue;
        this.required = builder.required;
        this.constraints = new ArrayList<>(builder.constraints);
    }

    public String getName() {
        return name;
    }

    public String getDescription() {
        return description;
    }

    public Class<?> getType() {
        return type;
    }

    public String getDefaultValue() {
        return defaultValue;
    }

    public boolean hasDefaultValue() {
        return defaultValue != null;
    }

    public boolean isRequired() {
        return required;
    }

    public List<Constraint> getConstraints() {
        return Collections.unmodifiableList(constraints);
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String name;
        private String description = "";
        private Class<?> type = String.class;
        private String defaultValue;
        private boolean required = false;
        private List<Constraint> constraints = new ArrayList<>();

        public Builder name(String name) {
            this.name = name;
            return this;
        }

        public Builder description(String description) {
            this.description = description;
            return this;
        }

        public Builder type(Class<?> type) {
            this.type = type;
            return this;
        }

        public Builder asInteger() {
            this.type = Integer.class;
            return this;
        }

        public Builder asLong() {
            this.type = Long.class;
            return this;
        }

        public Builder asDouble() {
            this.type = Double.class;
            return this;
        }

        public Builder asBoolean() {
            this.type = Boolean.class;
            return this;
        }

        public Builder asString() {
            this.type = String.class;
            return this;
        }

        public Builder defaultValue(String defaultValue) {
            this.defaultValue = defaultValue;
            return this;
        }

        public Builder required() {
            this.required = true;
            return this;
        }

        public Builder required(boolean required) {
            this.required = required;
            return this;
        }

        public Builder addConstraint(Constraint constraint) {
            this.constraints.add(constraint);
            return this;
        }

        public Builder addConstraints(List<Constraint> constraints) {
            this.constraints.addAll(constraints);
            return this;
        }

        public Builder range(double min, double max) {
            this.constraints.add(RangeConstraint.builder()
                    .parameterName(name)
                    .min(min)
                    .max(max)
                    .build());
            return this;
        }

        public Builder rangeExclusive(double min, double max) {
            this.constraints.add(RangeConstraint.builder()
                    .parameterName(name)
                    .minExclusive(min)
                    .maxExclusive(max)
                    .build());
            return this;
        }

        public Builder min(double min) {
            this.constraints.add(RangeConstraint.builder()
                    .parameterName(name)
                    .min(min)
                    .build());
            return this;
        }

        public Builder max(double max) {
            this.constraints.add(RangeConstraint.builder()
                    .parameterName(name)
                    .max(max)
                    .build());
            return this;
        }

        public Builder enumValues(String... values) {
            this.constraints.add(EnumConstraint.builder()
                    .parameterName(name)
                    .allowedValues(values)
                    .build());
            return this;
        }

        public Builder enumValuesCaseInsensitive(String... values) {
            this.constraints.add(EnumConstraint.builder()
                    .parameterName(name)
                    .allowedValues(values)
                    .caseInsensitive()
                    .build());
            return this;
        }

        public ParamMeta build() {
            if (name == null || name.isEmpty()) {
                throw new IllegalArgumentException("name is required");
            }
            return new ParamMeta(this);
        }
    }
}
