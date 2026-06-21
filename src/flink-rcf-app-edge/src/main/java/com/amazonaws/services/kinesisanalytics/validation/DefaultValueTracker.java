/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.validation;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class DefaultValueTracker {
    private final Map<String, String> defaultValues = new ConcurrentHashMap<>();
    private final Map<String, ConfigSource> sources = new ConcurrentHashMap<>();
    private final Map<String, String> descriptions = new ConcurrentHashMap<>();
    private final Map<String, Long> accessCounts = new ConcurrentHashMap<>();

    public void registerParameter(String name, String defaultValue, ConfigSource source, String description) {
        if (defaultValue != null) {
            defaultValues.put(name, defaultValue);
        }
        sources.put(name, source);
        if (description != null) {
            descriptions.put(name, description);
        }
    }

    public void updateSource(String name, ConfigSource source) {
        sources.put(name, source);
    }

    public boolean hasDefaultValue(String name) {
        return defaultValues.containsKey(name);
    }

    public String getDefaultValue(String name) {
        return defaultValues.get(name);
    }

    public ConfigSource getSource(String name) {
        return sources.getOrDefault(name, ConfigSource.UNKNOWN);
    }

    public String getDescription(String name) {
        return descriptions.get(name);
    }

    public void recordAccess(String name) {
        accessCounts.merge(name, 1L, Long::sum);
    }

    public long getAccessCount(String name) {
        return accessCounts.getOrDefault(name, 0L);
    }

    public List<String> getParametersUsingDefault() {
        List<String> result = new ArrayList<>();
        for (Map.Entry<String, ConfigSource> entry : sources.entrySet()) {
            if (entry.getValue() == ConfigSource.DEFAULT_VALUE && defaultValues.containsKey(entry.getKey())) {
                result.add(entry.getKey());
            }
        }
        return result;
    }

    public Map<String, String> getAllDefaultValues() {
        return Collections.unmodifiableMap(new HashMap<>(defaultValues));
    }

    public Map<String, ConfigSource> getAllSources() {
        return Collections.unmodifiableMap(new HashMap<>(sources));
    }

    public String generateSummary() {
        StringBuilder sb = new StringBuilder();
        sb.append("=== Parameter Source Summary ===\n");

        List<String> usingDefaults = getParametersUsingDefault();
        if (!usingDefaults.isEmpty()) {
            sb.append("\nParameters using DEFAULT values:\n");
            for (String name : usingDefaults) {
                sb.append(String.format("  - %s = %s (accessed %d times)%n",
                        name, defaultValues.get(name), getAccessCount(name)));
            }
        }

        sb.append("\nParameters by source:\n");
        Map<ConfigSource, List<String>> bySource = new HashMap<>();
        for (Map.Entry<String, ConfigSource> entry : sources.entrySet()) {
            bySource.computeIfAbsent(entry.getValue(), k -> new ArrayList<>()).add(entry.getKey());
        }

        for (ConfigSource source : ConfigSource.values()) {
            List<String> params = bySource.get(source);
            if (params != null && !params.isEmpty()) {
                sb.append(String.format("  [%s]: %s%n", source.getDescription(), String.join(", ", params)));
            }
        }

        return sb.toString();
    }
}
