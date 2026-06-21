/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.utils;

import com.amazonaws.services.kinesisanalytics.runtime.KinesisAnalyticsRuntime;
import com.amazonaws.services.kinesisanalytics.validation.ConfigSource;
import com.amazonaws.services.kinesisanalytics.validation.DefaultValueTracker;
import com.amazonaws.services.kinesisanalytics.validation.ParamMeta;
import com.amazonaws.services.kinesisanalytics.validation.ParameterValidationException;
import com.amazonaws.services.kinesisanalytics.validation.ParameterValidator;
import com.amazonaws.services.kinesisanalytics.validation.ValidationReport;
import org.apache.flink.api.java.utils.ParameterTool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

public class ParameterToolUtils {
    private static final Logger logger = LoggerFactory.getLogger(ParameterToolUtils.class);

    private static final AtomicReference<ParameterValidator> validatorRef = new AtomicReference<>();
    private static final AtomicReference<ParameterTool> validatedParametersRef = new AtomicReference<>();
    private static final ThreadLocal<ConfigSource> currentSourceRef = ThreadLocal.withInitial(() -> ConfigSource.UNKNOWN);

    public static void initializeValidator() {
        initializeValidator(ParameterValidator.buildDefaultEdgeAppParameters(), true);
    }

    public static void initializeValidator(List<ParamMeta> parameterMetas, boolean failOnError) {
        ParameterValidator validator = ParameterValidator.create()
                .registerParameters(parameterMetas)
                .failOnError(failOnError);
        validatorRef.set(validator);
        logger.info("ParameterValidator initialized with {} parameter definitions", parameterMetas.size());
    }

    public static ParameterValidator getValidator() {
        if (validatorRef.get() == null) {
            initializeValidator();
        }
        return validatorRef.get();
    }

    public static DefaultValueTracker getDefaultValueTracker() {
        return getValidator().getDefaultValueTracker();
    }

    public static boolean isInitialized() {
        return validatorRef.get() != null;
    }

    public static ParameterTool fromApplicationProperties(Properties properties) {
        Map<String, String> map = new HashMap<>(properties.size());
        properties.forEach((k, v) -> map.put((String) k, (String) v));
        return ParameterTool.fromMap(map);
    }

    public static ParameterTool fromArgsAndApplicationProperties(String[] args) throws IOException {
        return fromArgsAndApplicationProperties(args, false);
    }

    public static ParameterTool fromArgsAndApplicationProperties(String[] args, boolean skipValidation) throws IOException {
        ParameterTool parameter = ParameterTool.fromArgs(args);
        markSource(parameter, ConfigSource.COMMAND_LINE);

        Map<String, Properties> applicationProperties = KinesisAnalyticsRuntime.getApplicationProperties();
        Properties flinkProperties = applicationProperties.get("FlinkApplicationProperties");

        if (flinkProperties != null) {
            ParameterTool appProps = ParameterToolUtils.fromApplicationProperties(flinkProperties);
            markSource(appProps, ConfigSource.APPLICATION_PROPERTIES);
            parameter = parameter.mergeWith(appProps);
        }

        if (!skipValidation) {
            parameter = processWithValidation(parameter, "fromArgsAndApplicationProperties");
        }

        return parameter;
    }

    public static ParameterTool fromApplicationPropertiesValidated(Properties properties) {
        ParameterTool parameter = fromApplicationProperties(properties);
        markSource(parameter, ConfigSource.APPLICATION_PROPERTIES);
        return processWithValidation(parameter, "fromApplicationProperties");
    }

    public static ParameterTool fromArgsValidated(String[] args) {
        ParameterTool parameter = ParameterTool.fromArgs(args);
        markSource(parameter, ConfigSource.COMMAND_LINE);
        return processWithValidation(parameter, "fromArgs");
    }

    private static void markSource(ParameterTool parameter, ConfigSource source) {
        currentSourceRef.set(source);
        ParameterValidator validator = validatorRef.get();
        if (validator != null) {
            DefaultValueTracker tracker = validator.getDefaultValueTracker();
            for (ParamMeta meta : validator.getRegisteredParameters()) {
                String value = parameter.get(meta.getName());
                if (value != null && !value.isEmpty()) {
                    tracker.updateSource(meta.getName(), source);
                }
            }
        }
    }

    private static ParameterTool processWithValidation(ParameterTool parameter, String context) {
        try {
            ParameterValidator validator = getValidator();
            ParameterTool withDefaults = validator.applyDefaults(parameter);

            ValidationReport report = validator.validate(withDefaults, context);
            validator.logReport(report);

            logger.info("Parameter source summary:\n{}", validator.getSourceSummary());

            if (validator != null) {
                try {
                    report.throwIfErrors();
                } catch (ParameterValidationException e) {
                    logger.error("Parameter validation failed: {}", e.getStructuredMessage());
                    throw e;
                }
            }

            validatedParametersRef.set(withDefaults);
            return withDefaults;

        } catch (ParameterValidationException e) {
            throw e;
        } catch (Exception e) {
            logger.error("Unexpected error during parameter processing: {}", e.getMessage(), e);
            ValidationReport fallbackReport = new ValidationReport(context + " - Fatal Error");
            throw new ParameterValidationException(
                    "Fatal error during parameter processing: " + e.getMessage(),
                    fallbackReport, e);
        } finally {
            currentSourceRef.remove();
        }
    }

    public static ValidationReport validateCurrent() {
        ParameterTool current = validatedParametersRef.get();
        if (current == null) {
            throw new IllegalStateException("No validated parameters available. Call fromArgsAndApplicationProperties first.");
        }
        return getValidator().validate(current, "Re-validation");
    }

    public static ValidationReport hotRefresh() throws IOException {
        return hotRefresh(() -> {
            try {
                Map<String, Properties> applicationProperties = KinesisAnalyticsRuntime.getApplicationProperties();
                Properties flinkProperties = applicationProperties.get("FlinkApplicationProperties");
                if (flinkProperties != null) {
                    return fromApplicationProperties(flinkProperties);
                }
                return ParameterTool.fromMap(new HashMap<>());
            } catch (Exception e) {
                throw new RuntimeException("Failed to refresh application properties", e);
            }
        });
    }

    public static ValidationReport hotRefresh(Supplier<ParameterTool> parameterSupplier) throws IOException {
        ParameterValidator validator = getValidator();
        try {
            ValidationReport report = validator.hotRefresh(parameterSupplier);

            ParameterTool refreshed = validator.getCurrentParameters();
            if (refreshed != null) {
                validatedParametersRef.set(refreshed);
            }

            return report;
        } catch (ParameterValidationException e) {
            logger.error("Hot refresh validation failed, preserving previous config: {}",
                    e.getStructuredMessage());
            throw e;
        }
    }

    public static ParameterTool getValidatedParameters() {
        ParameterTool params = validatedParametersRef.get();
        if (params == null) {
            throw new IllegalStateException("No validated parameters available. Initialize with fromArgsAndApplicationProperties first.");
        }
        return params;
    }

    public static String get(String name) {
        ParameterTool params = getValidatedParameters();
        recordAccess(name);
        return params.get(name);
    }

    public static String get(String name, String defaultValue) {
        ParameterTool params = validatedParametersRef.get();
        if (params != null) {
            recordAccess(name);
            return params.get(name, defaultValue);
        }
        registerImplicitDefault(name, defaultValue);
        return defaultValue;
    }

    public static int getInt(String name) {
        return Integer.parseInt(get(name));
    }

    public static int getInt(String name, int defaultValue) {
        String value = get(name, Integer.toString(defaultValue));
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            logger.warn("Cannot parse '{}' as int, using default {} (value was: '{}')",
                    name, defaultValue, value);
            return defaultValue;
        }
    }

    public static long getLong(String name) {
        return Long.parseLong(get(name));
    }

    public static long getLong(String name, long defaultValue) {
        String value = get(name, Long.toString(defaultValue));
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            logger.warn("Cannot parse '{}' as long, using default {} (value was: '{}')",
                    name, defaultValue, value);
            return defaultValue;
        }
    }

    public static double getDouble(String name) {
        return Double.parseDouble(get(name));
    }

    public static double getDouble(String name, double defaultValue) {
        String value = get(name, Double.toString(defaultValue));
        try {
            return Double.parseDouble(value);
        } catch (NumberFormatException e) {
            logger.warn("Cannot parse '{}' as double, using default {} (value was: '{}')",
                    name, defaultValue, value);
            return defaultValue;
        }
    }

    public static boolean getBoolean(String name) {
        return Boolean.parseBoolean(get(name));
    }

    public static boolean getBoolean(String name, boolean defaultValue) {
        String value = get(name, Boolean.toString(defaultValue));
        return Boolean.parseBoolean(value);
    }

    public static ConfigSource getSource(String name) {
        return getDefaultValueTracker().getSource(name);
    }

    public static String getSourceDescription(String name) {
        return getSource(name).getDescription();
    }

    private static void recordAccess(String name) {
        if (validatorRef.get() != null) {
            validatorRef.get().getDefaultValueTracker().recordAccess(name);
        }
    }

    private static void registerImplicitDefault(String name, String defaultValue) {
        if (validatorRef.get() != null) {
            ParameterValidator validator = validatorRef.get();
            if (validator.getParamMeta(name) == null) {
                ParamMeta implicitMeta = ParamMeta.builder()
                        .name(name)
                        .description("(implicitly registered)")
                        .defaultValue(defaultValue)
                        .build();
                validator.registerParameter(implicitMeta);
                logger.debug("Implicitly registered parameter '{}' with default '{}'", name, defaultValue);
            }
        }
    }

    public static String generateFullDiagnosticReport() {
        StringBuilder sb = new StringBuilder();
        ParameterValidator validator = validatorRef.get();
        ParameterTool params = validatedParametersRef.get();

        sb.append("========== FULL PARAMETER DIAGNOSTIC REPORT ==========\n");

        if (validator == null) {
            sb.append("Validator not initialized.\n");
            return sb.toString();
        }

        sb.append(validator.getSourceSummary()).append("\n");

        if (params != null) {
            sb.append("\n--- Current Effective Values ---\n");
            for (ParamMeta meta : validator.getRegisteredParameters()) {
                String name = meta.getName();
                String value = params.get(name);
                ConfigSource source = getSource(name);
                long accessCount = getDefaultValueTracker().getAccessCount(name);
                sb.append(String.format("  %-35s = %-25s [source: %-15s | accessed: %d]%n",
                        name,
                        value != null ? "'" + value + "'" : "(null)",
                        source.getDescription(),
                        accessCount));
            }
        }

        sb.append("=======================================================\n");
        return sb.toString();
    }

    public static void reset() {
        validatorRef.set(null);
        validatedParametersRef.set(null);
        currentSourceRef.remove();
    }
}
