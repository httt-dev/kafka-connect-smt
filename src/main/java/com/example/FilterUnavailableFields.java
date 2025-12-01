package com.example;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.utils.AppInfoParser;
import org.apache.kafka.connect.components.Versioned;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.data.*;
import org.apache.kafka.connect.transforms.Transformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * Kafka Connect Transformation that filters out fields containing placeholder values
 * indicating unavailable LOBs (Large Objects) from Debezium records.
 */
public class FilterUnavailableFields<R extends ConnectRecord<R>> implements Transformation<R>, Versioned {

    private static final Logger log = LoggerFactory.getLogger(FilterUnavailableFields.class);
    private static final String PLACEHOLDER_VALUES_CONFIG = "placeholder.values";
    private static final String DEFAULT_PLACEHOLDERS = "__ORACLE_LOB_UNAVAILABLE__,__debezium_unavailable_value";
    private static final String PURPOSE = "Filter fields with placeholder values";
    private static final int MAX_CACHE_SIZE = 1000;

    private Set<String> placeholders;

    // Schema cache for performance optimization
    private final Map<SchemaCacheKey, Schema> schemaCache = new ConcurrentHashMap<>();

    // Key for schema cache
    private static class SchemaCacheKey {
        private final String schemaName;
        private final Integer schemaVersion;
        private final List<String> fieldNames;
        private final Set<String> filteredFields;

        public SchemaCacheKey(Schema originalSchema, Set<String> filteredFields) {
            this.schemaName = originalSchema.name();
            this.schemaVersion = originalSchema.version();
            this.fieldNames = originalSchema.fields().stream()
                    .map(Field::name)
                    .collect(Collectors.toList());
            this.filteredFields = new HashSet<>(filteredFields);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            SchemaCacheKey that = (SchemaCacheKey) o;
            return Objects.equals(schemaName, that.schemaName) &&
                   Objects.equals(schemaVersion, that.schemaVersion) &&
                   Objects.equals(fieldNames, that.fieldNames) &&
                   Objects.equals(filteredFields, that.filteredFields);
        }

        @Override
        public int hashCode() {
            return Objects.hash(schemaName, schemaVersion, fieldNames, filteredFields);
        }
    }

    @Override
    public void configure(Map<String, ?> configs) {
        Object raw = configs.get(PLACEHOLDER_VALUES_CONFIG);

        String cfg = raw == null ? DEFAULT_PLACEHOLDERS : String.valueOf(raw);

        if (cfg == null || cfg.trim().isEmpty()) {
            throw new ConfigException(PLACEHOLDER_VALUES_CONFIG, cfg,
                    "Must provide at least one placeholder value.");
        }

        placeholders = Arrays.stream(cfg.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .collect(Collectors.toSet());

        log.info("Configured FilterUnavailableFields with placeholders: {}", placeholders);
    }

    @Override
    public R apply(R record) {
        if (record.value() == null) {
            return record;
        }
        // Debug logging
        if (log.isDebugEnabled()) {
            log.debug("Processing record from topic: {}, partition: {}",record.topic(), record.kafkaPartition());
        }
        try {
            if (record.value() instanceof Struct) {
                return processStructRecord(record);
            } else if (record.value() instanceof Map) {
                return processMapRecord(record);
            }
        } catch (Exception e) {
            log.error("Failed to process record from topic: {}, error: {}", record.topic(), e.getMessage(), e);
            return record;
        }

        return record;
    }

    @SuppressWarnings("unchecked")
    private R processStructRecord(R record) {
        Struct struct = (Struct) record.value();
        Schema schema = struct.schema();

        // Check if this is a Debezium envelope
        Field afterField = schema.field("after");
        Field beforeField = schema.field("before");

        if (isDebeziumEnvelope(afterField, beforeField)) {
            return processDebeziumEnvelope(record, struct, schema, afterField, beforeField);
        } else {
            // Process regular struct
            Struct filteredStruct = filterStruct(struct);
            if (filteredStruct == struct) {
                return record;
            }

            return record.newRecord(
                    record.topic(),
                    record.kafkaPartition(),
                    record.keySchema(),
                    record.key(),
                    filteredStruct.schema(),
                    filteredStruct,
                    record.timestamp()
            );
        }
    }

    @SuppressWarnings("unchecked")
    private R processMapRecord(R record) {
        Map<String, Object> map = (Map<String, Object>) record.value();
        Map<String, Object> filteredMap = filterMap(map);

        if (filteredMap == map) {
            return record;
        }

        return record.newRecord(
                record.topic(),
                record.kafkaPartition(),
                record.keySchema(),
                record.key(),
                null,
                filteredMap,
                record.timestamp()
        );
    }

    private boolean isDebeziumEnvelope(Field afterField, Field beforeField) {
        return afterField != null || beforeField != null;
    }

    private R processDebeziumEnvelope(R record, Struct struct, Schema schema,
                                     Field afterField, Field beforeField) {
        // Process after field
        Struct originalAfter = null;
        Struct newAfter = null;
        if (afterField != null) {
            Object afterValue = struct.get(afterField);
            if (afterValue instanceof Struct) {
                originalAfter = (Struct) afterValue;
                newAfter = filterStruct(originalAfter);
            }
        }

        // Process before field
        Struct originalBefore = null;
        Struct newBefore = null;
        if (beforeField != null) {
            Object beforeValue = struct.get(beforeField);
            if (beforeValue instanceof Struct) {
                originalBefore = (Struct) beforeValue;
                newBefore = filterStruct(originalBefore);
            }
        }

        // If no changes, return original record
        boolean afterChanged = (originalAfter != newAfter);
        boolean beforeChanged = (originalBefore != newBefore);

        if (!afterChanged && !beforeChanged) {
            return record;
        }

        // Create new envelope schema
        Schema newEnvelopeSchema = buildNewEnvelopeSchema(schema, afterField, beforeField,
                newAfter, newBefore, afterChanged, beforeChanged);

        Struct newEnvelope = new Struct(newEnvelopeSchema);

        // Copy all fields
        for (Field f : newEnvelopeSchema.fields()) {
            switch (f.name()) {
                case "after":
                    if (afterChanged && newAfter != null) {
                        newEnvelope.put("after", newAfter);
                    } else if (afterField != null) {
                        newEnvelope.put("after", struct.get(afterField));
                    }
                    break;
                case "before":
                    if (beforeChanged && newBefore != null) {
                        newEnvelope.put("before", newBefore);
                    } else if (beforeField != null) {
                        newEnvelope.put("before", struct.get(beforeField));
                    }
                    break;
                default:
                    newEnvelope.put(f.name(), struct.get(f.name()));
                    break;
            }
        }

        return record.newRecord(
                record.topic(),
                record.kafkaPartition(),
                record.keySchema(),
                record.key(),
                newEnvelopeSchema,
                newEnvelope,
                record.timestamp()
        );
    }

    private Schema buildNewEnvelopeSchema(Schema originalSchema, Field afterField, Field beforeField,
                                         Struct newAfter, Struct newBefore,
                                         boolean afterChanged, boolean beforeChanged) {
        // Build cache key based on actually modified fields
        Set<String> modifiedFields = new HashSet<>();
        if (afterChanged && newAfter != null) {
            modifiedFields.add("after:" + newAfter.schema().fields().size());
        }
        if (beforeChanged && newBefore != null) {
            modifiedFields.add("before:" + newBefore.schema().fields().size());
        }

        SchemaCacheKey cacheKey = new SchemaCacheKey(originalSchema, modifiedFields);

        return schemaCache.computeIfAbsent(cacheKey, key -> {
            // Check cache size and clear if needed
            if (schemaCache.size() > MAX_CACHE_SIZE) {
                log.warn("Schema cache exceeded max size ({}), clearing cache", MAX_CACHE_SIZE);
                schemaCache.clear();
            }

            SchemaBuilder envelopeBuilder = SchemaBuilder.struct()
                    .name(originalSchema.name())
                    .version(originalSchema.version())
                    .doc(originalSchema.doc());

            if (originalSchema.parameters() != null) {
                envelopeBuilder.parameters(originalSchema.parameters());
            }

            for (Field f : originalSchema.fields()) {
                switch (f.name()) {
                    case "after":
                        if (afterChanged && newAfter != null) {
                            envelopeBuilder.field("after", copySchemaWithOptional(newAfter.schema(), f.schema().isOptional()));
                        } else {
                            envelopeBuilder.field("after", f.schema());
                        }
                        break;
                    case "before":
                        if (beforeChanged && newBefore != null) {
                            envelopeBuilder.field("before", copySchemaWithOptional(newBefore.schema(), f.schema().isOptional()));
                        } else {
                            envelopeBuilder.field("before", f.schema());
                        }
                        break;
                    default:
                        envelopeBuilder.field(f.name(), f.schema());
                        break;
                }
            }

            return envelopeBuilder.build();
        });
    }

    private Struct filterStruct(Struct struct) {
        if (struct == null) return null;

        Set<String> fieldsToRemove = new HashSet<>();

        // Find fields that need to be removed
        for (Field field : struct.schema().fields()) {
            Object value = struct.get(field);
            if (shouldRemoveField(value)) {
                fieldsToRemove.add(field.name());
            }
        }

        // If no fields to remove, return original struct
        if (fieldsToRemove.isEmpty()) {
            return struct;
        }

        // Create new schema (with caching)
        Schema filteredSchema = getOrCreateFilteredSchema(struct.schema(), fieldsToRemove);
        Struct filteredStruct = new Struct(filteredSchema);

        // Copy fields that are not removed
        for (Field field : filteredSchema.fields()) {
            Object value = struct.get(field.name());
            if (value != null || field.schema().isOptional()) {
                filteredStruct.put(field.name(), value);
            } else if (field.schema().defaultValue() != null) {
                filteredStruct.put(field.name(), field.schema().defaultValue());
            }
        }

        log.debug("Filtered out {} fields from struct", fieldsToRemove.size());
        return filteredStruct;
    }

    private Map<String, Object> filterMap(Map<String, Object> map) {
        Map<String, Object> filteredMap = new HashMap<>();
        int removedCount = 0;

        for (Map.Entry<String, Object> entry : map.entrySet()) {
            if (shouldRemoveField(entry.getValue())) {
                removedCount++;
                continue;
            }
            filteredMap.put(entry.getKey(), entry.getValue());
        }

        if (removedCount > 0) {
            log.debug("Filtered out {} fields from map", removedCount);
            return filteredMap;
        } else {
            return map;
        }
    }

    private boolean shouldRemoveField(Object value) {
        return value instanceof String && placeholders.contains(value);
    }

    private Schema getOrCreateFilteredSchema(Schema originalSchema, Set<String> fieldsToRemove) {
        SchemaCacheKey cacheKey = new SchemaCacheKey(originalSchema, fieldsToRemove);

        return schemaCache.computeIfAbsent(cacheKey, key -> {
            // Check cache size and clear if needed
            if (schemaCache.size() > MAX_CACHE_SIZE) {
                log.warn("Schema cache exceeded max size ({}), clearing cache", MAX_CACHE_SIZE);
                schemaCache.clear();
            }

            SchemaBuilder builder = SchemaBuilder.struct()
                    .name(originalSchema.name())
                    .version(originalSchema.version())
                    .doc(originalSchema.doc());

            if (originalSchema.parameters() != null) {
                builder.parameters(originalSchema.parameters());
            }

            // Preserve optional flag at struct level
            if (originalSchema.isOptional()) {
                builder.optional();
            }

            for (Field field : originalSchema.fields()) {
                if (!fieldsToRemove.contains(field.name())) {
                    builder.field(field.name(), field.schema());
                }
            }

            return builder.build();
        });
    }

    @Override
    public ConfigDef config() {
        return new ConfigDef()
                .define(PLACEHOLDER_VALUES_CONFIG,
                        ConfigDef.Type.STRING,
                        DEFAULT_PLACEHOLDERS,
                        ConfigDef.Importance.MEDIUM,
                        "Comma-separated placeholder values that indicate unavailable LOBs. " +
                        "Fields with these values will be removed from the record.");
    }

    @Override
    public void close() {
        schemaCache.clear();
        log.info("FilterUnavailableFields transformation closed. Cache cleared.");
    }

    /**
     * Helper method to copy schema structure while preserving optional flag
     */
    private Schema copySchemaWithOptional(Schema source, boolean shouldBeOptional) {
        if (!shouldBeOptional) {
            return source;
        }

        // If source is already optional, return as-is
        if (source.isOptional()) {
            return source;
        }

        // Create new schema with optional flag
        SchemaBuilder builder = SchemaBuilder.struct()
                .name(source.name())
                .version(source.version())
                .doc(source.doc())
                .optional();

        if (source.parameters() != null) {
            builder.parameters(source.parameters());
        }

        // Add all fields from source
        for (Field field : source.fields()) {
            builder.field(field.name(), field.schema());
        }

        return builder.build();
    }

    @Override
    public String version() {
        return AppInfoParser.getVersion();
    }
}