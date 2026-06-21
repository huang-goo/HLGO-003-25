/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.validation;

import org.apache.flink.api.java.utils.ParameterTool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

public class ParameterValidator {
    private static final Logger logger = LoggerFactory.getLogger(ParameterValidator.class);

    private final List<ParamMeta> registeredParameters = new CopyOnWriteArrayList<>();
    private final List<Constraint> globalConstraints = new CopyOnWriteArrayList<>();
    private final DefaultValueTracker defaultValueTracker = new DefaultValueTracker();
    private final AtomicReference<ParameterTool> currentParameters = new AtomicReference<>();
    private volatile boolean failOnError = true;
    private final Map<String, ParamMeta> paramMetaMap = new HashMap<>();

    private ParameterValidator() {
    }

    public static ParameterValidator create() {
        return new ParameterValidator();
    }

    public ParameterValidator registerParameter(ParamMeta meta) {
        registeredParameters.add(meta);
        paramMetaMap.put(meta.getName(), meta);

        ConfigSource source = meta.hasDefaultValue() ? ConfigSource.DEFAULT_VALUE : ConfigSource.UNKNOWN;
        defaultValueTracker.registerParameter(meta.getName(), meta.getDefaultValue(), source, meta.getDescription());

        return this;
    }

    public ParameterValidator registerParameters(List<ParamMeta> metas) {
        for (ParamMeta meta : metas) {
            registerParameter(meta);
        }
        return this;
    }

    public ParameterValidator addGlobalConstraint(Constraint constraint) {
        globalConstraints.add(constraint);
        return this;
    }

    public ParameterValidator failOnError(boolean failOnError) {
        this.failOnError = failOnError;
        return this;
    }

    public DefaultValueTracker getDefaultValueTracker() {
        return defaultValueTracker;
    }

    public List<ParamMeta> getRegisteredParameters() {
        return Collections.unmodifiableList(registeredParameters);
    }

    public ParamMeta getParamMeta(String name) {
        return paramMetaMap.get(name);
    }

    public ParameterTool applyDefaults(ParameterTool parameters) {
        Map<String, String> defaultsToApply = new HashMap<>();

        for (ParamMeta meta : registeredParameters) {
            String currentValue = parameters.get(meta.getName());
            if ((currentValue == null || currentValue.isEmpty()) && meta.hasDefaultValue()) {
                defaultsToApply.put(meta.getName(), meta.getDefaultValue());
                defaultValueTracker.updateSource(meta.getName(), ConfigSource.DEFAULT_VALUE);
                logger.debug("Applying default value for '{}': {}", meta.getName(), meta.getDefaultValue());
            } else if (currentValue != null) {
                defaultValueTracker.recordAccess(meta.getName());
            }
        }

        if (!defaultsToApply.isEmpty()) {
            ParameterTool defaults = ParameterTool.fromMap(defaultsToApply);
            return defaults.mergeWith(parameters);
        }

        return parameters;
    }

    public ValidationReport validate(ParameterTool parameters) {
        return validate(parameters, "Initial Validation");
    }

    public ValidationReport validate(ParameterTool parameters, String context) {
        currentParameters.set(parameters);
        ValidationReport report = new ValidationReport(context);

        updateSourcesFromParameters(parameters);
        report.addAll(checkRequiredParameters(parameters));
        report.addAll(checkTypeCompatibility(parameters));

        for (ParamMeta meta : registeredParameters) {
            for (Constraint constraint : meta.getConstraints()) {
                try {
                    ValidationResult result = constraint.validate(parameters, defaultValueTracker);
                    report.addResult(result);
                } catch (Exception e) {
                    report.addResult(ValidationResult.failed(
                            meta.getName(),
                            parameters.get(meta.getName()),
                            defaultValueTracker.getSource(meta.getName()),
                            "Constraint evaluation error: " + e.getMessage(),
                            Constraint.Severity.ERROR,
                            constraint.getConstraintDescription()
                    ));
                }
            }
        }

        for (Constraint constraint : globalConstraints) {
            try {
                ValidationResult result = constraint.validate(parameters, defaultValueTracker);
                report.addResult(result);
            } catch (Exception e) {
                report.addResult(ValidationResult.failed(
                        constraint.getParameterName(),
                        parameters.get(constraint.getParameterName()),
                        defaultValueTracker.getSource(constraint.getParameterName()),
                        "Global constraint evaluation error: " + e.getMessage(),
                        Constraint.Severity.ERROR,
                        constraint.getConstraintDescription()
                ));
            }
        }

        return report;
    }

    private void updateSourcesFromParameters(ParameterTool parameters) {
        for (ParamMeta meta : registeredParameters) {
            String value = parameters.get(meta.getName());
            if (value != null && !value.isEmpty()) {
                ConfigSource current = defaultValueTracker.getSource(meta.getName());
                if (current == ConfigSource.DEFAULT_VALUE || current == ConfigSource.UNKNOWN) {
                    defaultValueTracker.updateSource(meta.getName(), ConfigSource.APPLICATION_PROPERTIES);
                }
            }
        }
    }

    private List<ValidationResult> checkRequiredParameters(ParameterTool parameters) {
        List<ValidationResult> results = new ArrayList<>();

        for (ParamMeta meta : registeredParameters) {
            if (meta.isRequired()) {
                String value = parameters.get(meta.getName());
                if ((value == null || value.isEmpty()) && !meta.hasDefaultValue()) {
                    results.add(ValidationResult.failed(
                            meta.getName(),
                            null,
                            defaultValueTracker.getSource(meta.getName()),
                            "Required parameter is missing and has no default value",
                            Constraint.Severity.ERROR,
                            "Parameter is required and must be provided"
                    ));
                } else if (value != null && !value.isEmpty()) {
                    results.add(ValidationResult.passed(
                            meta.getName(),
                            value,
                            defaultValueTracker.getSource(meta.getName()),
                            "Required parameter is provided"
                    ));
                } else if (meta.hasDefaultValue()) {
                    results.add(ValidationResult.passed(
                            meta.getName(),
                            meta.getDefaultValue(),
                            ConfigSource.DEFAULT_VALUE,
                            "Required parameter using default value"
                    ));
                }
            }
        }

        return results;
    }

    private List<ValidationResult> checkTypeCompatibility(ParameterTool parameters) {
        List<ValidationResult> results = new ArrayList<>();

        for (ParamMeta meta : registeredParameters) {
            String value = parameters.get(meta.getName());
            if (value == null || value.isEmpty()) {
                if (meta.hasDefaultValue()) {
                    value = meta.getDefaultValue();
                } else {
                    continue;
                }
            }

            String finalValue = value;
            ValidationResult typeResult = checkSingleType(meta, finalValue);
            if (typeResult != null) {
                results.add(typeResult);
            }
        }

        return results;
    }

    private ValidationResult checkSingleType(ParamMeta meta, String value) {
        Class<?> type = meta.getType();
        try {
            if (type == Integer.class || type == int.class) {
                Integer.parseInt(value);
            } else if (type == Long.class || type == long.class) {
                Long.parseLong(value);
            } else if (type == Double.class || type == double.class) {
                Double.parseDouble(value);
            } else if (type == Float.class || type == float.class) {
                Float.parseFloat(value);
            } else if (type == Boolean.class || type == boolean.class) {
                if (!value.equalsIgnoreCase("true") && !value.equalsIgnoreCase("false")) {
                    return ValidationResult.failed(
                            meta.getName(), value,
                            defaultValueTracker.getSource(meta.getName()),
                            "Cannot parse as boolean: '" + value + "'. Expected 'true' or 'false'",
                            Constraint.Severity.ERROR,
                            "Parameter must be a valid boolean value"
                    );
                }
            }
            return null;
        } catch (NumberFormatException e) {
            return ValidationResult.failed(
                    meta.getName(), value,
                    defaultValueTracker.getSource(meta.getName()),
                    "Type mismatch: Cannot parse '" + value + "' as " + type.getSimpleName(),
                    Constraint.Severity.ERROR,
                    "Parameter must be of type " + type.getSimpleName()
            );
        }
    }

    public ValidationReport validateAndThrow(ParameterTool parameters) throws ParameterValidationException {
        ValidationReport report = validate(parameters);
        logReport(report);
        if (failOnError) {
            report.throwIfErrors();
        }
        return report;
    }

    public ValidationReport hotRefresh(Supplier<ParameterTool> parameterSupplier) throws IOException {
        logger.info("Initiating runtime hot refresh of parameters...");
        ParameterTool newParameters = parameterSupplier.get();
        newParameters = applyDefaults(newParameters);

        ValidationReport report = validate(newParameters, "Hot Refresh Validation");
        logReport(report);

        if (report.hasErrors()) {
            logger.error("Hot refresh validation FAILED with {} errors. Keeping previous valid configuration.",
                    report.getErrorCount());
            if (failOnError) {
                report.throwIfErrors();
            }
        } else {
            logger.info("Hot refresh validation PASSED. Updating parameters with new configuration.");
            for (ParamMeta meta : registeredParameters) {
                String oldVal = currentParameters.get() != null ? currentParameters.get().get(meta.getName()) : null;
                String newVal = newParameters.get(meta.getName());
                if (oldVal != null && !oldVal.equals(newVal)) {
                    logger.info("Parameter change detected for '{}': {} -> {} (source: {})",
                            meta.getName(), oldVal, newVal,
                            defaultValueTracker.getSource(meta.getName()).getDescription());
                    defaultValueTracker.updateSource(meta.getName(), ConfigSource.HOT_REFRESH);
                }
            }
            currentParameters.set(newParameters);
        }

        return report;
    }

    public ParameterTool getCurrentParameters() {
        return currentParameters.get();
    }

    public void logReport(ValidationReport report) {
        String summary = report.generateSummary();
        if (report.hasErrors()) {
            logger.error("\n{}", summary);
        } else if (report.hasWarnings()) {
            logger.warn("\n{}", summary);
        } else {
            logger.info("\n{}", summary);
        }
        logger.debug("Full validation JSON report:\n{}", report.toJson());
    }

    public String getSourceSummary() {
        return defaultValueTracker.generateSummary();
    }

    public static List<ParamMeta> buildDefaultRcfAppParameters() {
        List<ParamMeta> params = new ArrayList<>();

        params.add(ParamMeta.builder()
                .name("InputStreamName")
                .description("Kinesis input stream name")
                .asString()
                .defaultValue("tep-ingest")
                .build());

        params.add(ParamMeta.builder()
                .name("SideCSVDeliveryStreamName")
                .description("Kinesis Firehose delivery stream for side output")
                .asString()
                .defaultValue("flinkSideDeliveryStream")
                .build());

        params.add(ParamMeta.builder()
                .name("KinesisRegion")
                .description("AWS region for Kinesis")
                .asString()
                .defaultValue("eu-central-1")
                .build());

        params.add(ParamMeta.builder()
                .name("TimeStreamRegion")
                .description("AWS region for Timestream")
                .asString()
                .defaultValue("eu-central-1")
                .build());

        params.add(ParamMeta.builder()
                .name("TimeStreamDbName")
                .description("Timestream database name")
                .asString()
                .defaultValue("kdaflink")
                .build());

        params.add(ParamMeta.builder()
                .name("TimeStreamTableName")
                .description("Timestream table name")
                .asString()
                .defaultValue("kinesisdata1")
                .build());

        params.add(ParamMeta.builder()
                .name("TimeStreamIngestBatchSize")
                .description("Timestream ingestion batch size")
                .asInteger()
                .defaultValue("50")
                .min(1)
                .max(1000)
                .build());

        params.add(ParamMeta.builder()
                .name("SHARD_USE_ADAPTIVE_READS")
                .description("Enable adaptive reads for Kinesis shards")
                .asBoolean()
                .defaultValue("false")
                .enumValuesCaseInsensitive("true", "false")
                .build());

        params.add(ParamMeta.builder()
                .name("SHARD_GETRECORDS_INTERVAL_MILLIS")
                .description("Interval between Kinesis GetRecords calls in milliseconds")
                .asInteger()
                .defaultValue("1000")
                .range(10, 60000)
                .build());

        params.add(ParamMeta.builder()
                .name("SHARD_GETRECORDS_MAX")
                .description("Maximum records per Kinesis GetRecords call")
                .asInteger()
                .defaultValue("10000")
                .range(1, 100000)
                .build());

        params.add(ParamMeta.builder()
                .name("RcfShingleSize")
                .description("Shingle size for Random Cut Forest")
                .asInteger()
                .defaultValue("1")
                .range(1, 1000)
                .build());

        params.add(ParamMeta.builder()
                .name("RcfShingleCyclic")
                .description("Use cyclic shingles for RCF")
                .asBoolean()
                .defaultValue("false")
                .enumValuesCaseInsensitive("true", "false")
                .build());

        params.add(ParamMeta.builder()
                .name("RcfNumberOfTrees")
                .description("Number of trees in Random Cut Forest")
                .asInteger()
                .defaultValue("50")
                .range(1, 1000)
                .build());

        params.add(ParamMeta.builder()
                .name("RcfSampleSize")
                .description("Sample size for Random Cut Forest")
                .asInteger()
                .defaultValue("8192")
                .range(16, 1000000)
                .build());

        params.add(ParamMeta.builder()
                .name("RcfLambda")
                .description("Lambda value for Random Cut Forest decay")
                .asDouble()
                .defaultValue("0.00001220703125")
                .range(0.0, 1.0)
                .build());

        params.add(ParamMeta.builder()
                .name("RcfRandomSeed")
                .description("Random seed for Random Cut Forest")
                .asInteger()
                .defaultValue("42")
                .build());

        return params;
    }

    public static List<ParamMeta> buildDefaultEdgeAppParameters() {
        List<ParamMeta> params = new ArrayList<>();

        params.add(ParamMeta.builder()
                .name("region")
                .description("AWS region")
                .asString()
                .defaultValue("eu-central-1")
                .build());

        params.add(ParamMeta.builder()
                .name("ggStreamHost")
                .description("Greengrass Stream Manager host")
                .asString()
                .defaultValue("gate0.local")
                .build());

        params.add(ParamMeta.builder()
                .name("ggStreamPort")
                .description("Greengrass Stream Manager port")
                .asInteger()
                .defaultValue("8089")
                .range(1, 65535)
                .build());

        params.add(ParamMeta.builder()
                .name("ggSourceStreamName")
                .description("Source stream name in Greengrass")
                .asString()
                .defaultValue("TesimSourceStream")
                .build());

        params.add(ParamMeta.builder()
                .name("ggTargetStreamName")
                .description("Target stream name in Greengrass")
                .asString()
                .defaultValue("GGTargetStream")
                .build());

        params.add(ParamMeta.builder()
                .name("ggStreamExportKinesis")
                .description("Kinesis export stream name")
                .asString()
                .defaultValue("tep-ingest-greengrass")
                .build());

        params.add(ParamMeta.builder()
                .name("ggStreamBatchSize")
                .description("Batch size for stream operations")
                .asInteger()
                .defaultValue("100")
                .range(1, 10000)
                .build());

        params.add(ParamMeta.builder()
                .name("RcfShingleSize")
                .description("Shingle size for Random Cut Forest")
                .asInteger()
                .defaultValue("1")
                .range(1, 1000)
                .build());

        params.add(ParamMeta.builder()
                .name("RcfShingleCyclic")
                .description("Use cyclic shingles for RCF")
                .asBoolean()
                .defaultValue("false")
                .enumValuesCaseInsensitive("true", "false")
                .build());

        params.add(ParamMeta.builder()
                .name("RcfNumberOfTrees")
                .description("Number of trees in Random Cut Forest")
                .asInteger()
                .defaultValue("50")
                .range(1, 1000)
                .build());

        params.add(ParamMeta.builder()
                .name("RcfSampleSize")
                .description("Sample size for Random Cut Forest (edge optimized)")
                .asInteger()
                .defaultValue("128")
                .range(16, 100000)
                .build());

        params.add(ParamMeta.builder()
                .name("RcfLambda")
                .description("Lambda value for Random Cut Forest decay (edge optimized)")
                .asDouble()
                .defaultValue("0.00078125")
                .range(0.0, 1.0)
                .build());

        params.add(ParamMeta.builder()
                .name("RcfRandomSeed")
                .description("Random seed for Random Cut Forest")
                .asInteger()
                .defaultValue("42")
                .build());

        return params;
    }
}
