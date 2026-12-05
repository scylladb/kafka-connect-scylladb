package io.connect.scylladb.topictotable;

import com.datastax.oss.driver.api.core.ConsistencyLevel;
import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.shaded.guava.common.base.Joiner;
import com.datastax.oss.driver.shaded.guava.common.base.Preconditions;
import io.connect.scylladb.DeleteFlag;
import io.connect.scylladb.RecordExpiry;
import io.connect.scylladb.ScyllaDbSinkConnectorConfig;
import io.connect.scylladb.WriteTimestamp;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.header.Header;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public class TopicConfigs {

  private static final Logger log = LoggerFactory.getLogger(TopicConfigs.class);
  private static final String EXPIRATION_MAPPING =
          "__expiration must map a value field, as in __expiration=value.<field>, with nested fields separated by dots.";
  // A source prefix, then a non-empty name, as records resolve the mapping only until one is written as an insert.
  private static final Pattern MAPPING_ENTRY = Pattern.compile("(key|value|header)\\..+");
  private static final String MAPPING_FORM =
          "Each entry must have the form column=key.<field>, column=value.<field> or column=header.<name>.";
  private final String keyspace;
  private final String table;
  private String mappingStringForTopic;
  private Map<String, KafkaScyllaColumnMapper> tablePartitionKeyMap;
  private Map<String, KafkaScyllaColumnMapper> tableColumnMap;
  private final Map<String, String> valueFieldColumns = new HashMap<>();
  private final Map<String, String> physicalColumnSources = new HashMap<>();
  private ConsistencyLevel consistencyLevel = null;
  private String ttlMappedField;
  private Integer ttl;
  private final RecordExpiry expiry;
  private String timeStampMappedField;
  private final WriteTimestamp writeTimestamp;
  private final DeleteFlag deleteFlag;
  private boolean deletesEnabled;
  private boolean isScyllaColumnsMapped;

  public TopicConfigs(String keyspace, String table, Map<String, String> configsMapForTheTopic,
                      ScyllaDbSinkConnectorConfig scyllaDbSinkConnectorConfig) {
    this(keyspace, table, configsMapForTheTopic, scyllaDbSinkConnectorConfig, Collections.emptyMap());
  }

  /**
   * @param settingNames the full name of each of the topic's settings, by suffix and as written, as in
   * <code>topic.my_topic.ks.table.mapping</code>, that errors name them with
   */
  public TopicConfigs(String keyspace, String table, Map<String, String> configsMapForTheTopic,
                      ScyllaDbSinkConnectorConfig scyllaDbSinkConnectorConfig, Map<String, String> settingNames) {
    this.keyspace = keyspace;
    this.table = table;
    this.tablePartitionKeyMap = new HashMap<>();
    this.tableColumnMap = new HashMap<>();
    this.consistencyLevel = scyllaDbSinkConnectorConfig.consistencyLevel;
    this.ttl = scyllaDbSinkConnectorConfig.ttl;
    this.deletesEnabled = scyllaDbSinkConnectorConfig.deletesEnabled;
    // A per-topic field or unit overrides only its own connector-level counterpart.
    final String timestampField = configsMapForTheTopic.getOrDefault(
            "timestampField", scyllaDbSinkConnectorConfig.timestampField);
    final String timestampUnit = configsMapForTheTopic.getOrDefault(
            "timestampUnit", scyllaDbSinkConnectorConfig.timestampUnit);
    // Per-topic values keep their spaces, so a blank one turns the field off as an empty one does.
    this.writeTimestamp = timestampField == null || timestampField.trim().isEmpty()
            ? null : WriteTimestamp.of(timestampField, timestampUnit);
    // Likewise, a per-topic delete field or value list overrides only its own counterpart.
    final String deletesField = configsMapForTheTopic.getOrDefault(
            "deletesField", scyllaDbSinkConnectorConfig.deletesField);
    final List<String> deletesValues = configsMapForTheTopic.containsKey("deletesValues")
            ? Arrays.asList(configsMapForTheTopic.get("deletesValues").split(","))
            : scyllaDbSinkConnectorConfig.deletesValues;
    this.deleteFlag = deletesField == null || deletesField.trim().isEmpty()
            ? null : DeleteFlag.of(deletesField, deletesValues);
    String expirationField = null;
    boolean ttlMapped = false;
    if (configsMapForTheTopic.containsKey("mapping")) {
      this.mappingStringForTopic = configsMapForTheTopic.get("mapping");
      final String[] mappedEntries = this.mappingStringForTopic.split(",");
      if (mappedEntries.length == 0) {
        // Only commas, as in ",,,": split drops trailing empty entries, so none is left to check.
        throw new ConfigException(settingName(settingNames, "mapping"), this.mappingStringForTopic, MAPPING_FORM);
      }
      for (String mappedEntry : mappedEntries) {
        String[] columnNameMap = mappedEntry.split("=", 2);
        String column = columnNameMap[0].trim();
        String recordField = columnNameMap.length == 2 ? columnNameMap[1].trim() : "";
        ttlMapped |= column.equals("__ttl");
        if (column.equals("__expiration")) {
          if (!recordField.startsWith("value.")) {
            // Named in full, as checkSetting names the other settings.
            throw new ConfigException(settingName(settingNames, "mapping"), this.mappingStringForTopic, EXPIRATION_MAPPING);
          }
          if (expirationField != null) {
            throw new ConfigException(settingName(settingNames, "mapping"), this.mappingStringForTopic,
                "A mapping can contain __expiration only once.");
          }
          expirationField = recordField;
        } else if (column.isEmpty() || !MAPPING_ENTRY.matcher(recordField).matches()) {
          // At startup, as a record error would send every record of the topic to the reporter.
          throw new ConfigException(settingName(settingNames, "mapping"), this.mappingStringForTopic, MAPPING_FORM);
        } else if ((column.equals("__ttl") || column.equals("__timestamp")) && !recordField.startsWith("value.")) {
          // Otherwise mapped as a column of that name, which an insert cannot bind.
          throw new ConfigException(settingName(settingNames, "mapping"), this.mappingStringForTopic,
              column + " must map a value field, as in " + column + "=value.<field>.");
        } else if (recordField.startsWith("value.") && !column.equals("__ttl") && !column.equals("__timestamp")) {
          this.valueFieldColumns.put(recordField.substring("value.".length()),
                  CqlIdentifier.fromInternal(columnId(column)).asCql(true));
        }
        if (!isMetadata(column)) {
          physicalColumnSources.put(columnId(column), recordField);
        }
      }
    }
    if (ttlMapped && expirationField != null) {
      throw new ConfigException(settingName(settingNames, "mapping"), this.mappingStringForTopic,
          "A mapping cannot contain both __ttl and __expiration.");
    }
    if (expirationField != null && configsMapForTheTopic.containsKey("ttlSeconds")) {
      // Every record's expiry would replace it.
      throw new ConfigException(settingName(settingNames, "ttlSeconds"), configsMapForTheTopic.get("ttlSeconds"),
          "It has no effect: the TTL comes from __expiration.");
    }
    if (configsMapForTheTopic.containsKey("deletesEnabled")) {
      String deleteEnabledValue = configsMapForTheTopic.get("deletesEnabled");
      if ("true".equalsIgnoreCase(deleteEnabledValue) || "false".equalsIgnoreCase(deleteEnabledValue)) {
        this.deletesEnabled = Boolean.parseBoolean(deleteEnabledValue);
      } else {
        throw new DataException(
                String.format("%s is not a valid value for deletesEnabled. Valid values are : true, false",
                        deleteEnabledValue
                )
        );
      }
    }
    try {
      if (configsMapForTheTopic.containsKey("ttlSeconds")) {
        this.ttl = Integer.parseInt(configsMapForTheTopic.get("ttlSeconds"));
      }
      RecordExpiry recordExpiry = null;
      if (expirationField == null) {
        // Like delete values without a field, expiry settings without __expiration would be silently ignored.
        for (String setting : RecordExpiry.SETTINGS) {
          if (configsMapForTheTopic.containsKey(setting)) {
            throw new ConfigException(settingName(settingNames, setting), configsMapForTheTopic.get(setting),
                    "It has no effect: the topic maps no __expiration.");
          }
        }
      } else {
        final String expirationUnit = configsMapForTheTopic.get("expirationUnit");
        if (expirationUnit == null) {
          // No default: integers read in the wrong unit may be treated as expired, fail, or get a wrong TTL.
          throw new ConfigException(String.format(
                  "The setting %s must be one of %s when the mapping contains __expiration.",
                  settingName(settingNames, "expirationUnit"), RecordExpiry.UNITS));
        }
        checkSetting(settingNames, "expirationUnit", expirationUnit, RecordExpiry::parseUnit);
        final int expirationOffsetSeconds = checkSetting(settingNames, "expirationOffsetSeconds",
                configsMapForTheTopic.getOrDefault("expirationOffsetSeconds", "0"), RecordExpiry::parseOffsetSeconds);
        final RecordExpiry.OnExpired behaviorOnExpired = checkSetting(settingNames, "behaviorOnExpired",
                configsMapForTheTopic.getOrDefault("behaviorOnExpired", RecordExpiry.OnExpired.DELETE.name()),
                RecordExpiry::parseBehaviorOnExpired);
        try {
          recordExpiry = RecordExpiry.of(expirationField, expirationUnit, expirationOffsetSeconds, behaviorOnExpired);
        } catch (ConfigException e) {
          // A malformed path, as in value.a..b; the unit and offset are already checked.
          throw new ConfigException(settingName(settingNames, "mapping"), this.mappingStringForTopic, EXPIRATION_MAPPING);
        }
      }
      this.expiry = recordExpiry;
      if (configsMapForTheTopic.containsKey("consistencyLevel")) {
        this.consistencyLevel = DefaultConsistencyLevel.valueOf(configsMapForTheTopic.get("consistencyLevel"));
      }
    } catch (NumberFormatException e) {
      throw new DataException(
              String.format("The setting ttlSeconds must be of type Integer. %s is not a supported type",
                      configsMapForTheTopic.get("ttlSeconds").getClass().getName()));
    } catch (IllegalArgumentException e) {
      throw  new DataException(
              String.format("%s is not a valid value for consistencyLevel. Valid values are %s",
                      configsMapForTheTopic.get("consistencyLevel"),
                      Arrays.stream(DefaultConsistencyLevel.values())
                              .filter(level -> level != DefaultConsistencyLevel.SERIAL
                                      && level != DefaultConsistencyLevel.LOCAL_SERIAL)
                              .collect(Collectors.toList()))
      );
    }
  }

  public static void validateMapping(String setting, String mapping) {
    Map<String, String> sourcesByColumn = new HashMap<>();
    Map<String, String> sourcesByMetadata = new HashMap<>();
    for (String mappedEntry : mapping.split(",")) {
      String[] columnNameMap = mappedEntry.split("=", 2);
      String column = columnNameMap[0].trim();
      String source = columnNameMap.length == 2 ? columnNameMap[1].trim() : "";
      if (column.isEmpty() || source.isEmpty()) {
        String guidance = column.equals("__expiration") ? EXPIRATION_MAPPING : MAPPING_FORM;
        throw new ConfigException(setting, mapping,
                String.format("Invalid mapping entry '%s'. %s", mappedEntry.trim(), guidance));
      }
      String columnId = columnId(column);
      boolean metadata = isMetadata(column);
      Map<String, String> sources = metadata ? sourcesByMetadata : sourcesByColumn;
      String previousSource = sources.putIfAbsent(columnId, source);
      if (previousSource != null && !previousSource.equals(source)) {
        throw new ConfigException(setting, mapping,
                String.format("Column '%s' is mapped from both '%s' and '%s'.", columnId, previousSource, source));
      }
    }
  }

  private static boolean isMetadata(String column) {
    return column.equals("__ttl") || column.equals("__timestamp") || column.equals("__expiration");
  }

  // Reports an invalid setting under its full name, as in topic.my_topic.ks.table.expirationUnit.
  private static <T> T checkSetting(Map<String, String> names, String suffix, String value, Function<String, T> parse) {
    try {
      return parse.apply(value);
    } catch (ConfigException e) {
      throw new ConfigException(settingName(names, suffix), value, e.getMessage());
    }
  }

  // The setting as the user wrote it; one not written is named after the mapping, then by its suffix alone.
  private static String settingName(Map<String, String> names, String suffix) {
    if (names.containsKey(suffix)) {
      return names.get(suffix);
    }
    final String mapping = names.get("mapping");
    return mapping == null ? suffix : mapping.substring(0, mapping.length() - "mapping".length()) + suffix;
  }

  public void setTablePartitionAndColumnValues(SinkRecord record) {
    setTablePartitionAndColumnValues(record, record.value() == null);
  }

  /**
   * Resolves the mapping against the record, and completes it unless the record is a delete.
   *
   * @param delete whether the record is a delete: a tombstone, or a record flagged as a delete
   */
  public void setTablePartitionAndColumnValues(SinkRecord record, boolean delete) {
    resolveMapping(record, delete);
    if (!delete) {
      completeMapping();
    }
  }

  /**
   * Resolves the mapping against the record, replacing what an earlier record resolved, and leaves it
   * incomplete. Only a record written as an insert completes it, with {@link #completeMapping()}, as
   * the completed mapping decides the column types of the table the connector creates; a record that
   * fails before it is written reopens it, with {@link #setScyllaColumnsMappedFalse()}.
   *
   * @param delete whether to resolve the key only: a delete binds only the key
   */
  public void resolveMapping(SinkRecord record, boolean delete) {
    // A tombstone has no value schema to resolve value fields against, and a flagged delete's value
    // need not carry the written fields.
    final Map<String, KafkaScyllaColumnMapper> tablePartitionKeyMap = new HashMap<>();
    final Map<String, KafkaScyllaColumnMapper> tableColumnMap = new HashMap<>();
    String ttlMappedField = null;
    String timeStampMappedField = null;
    for (String mappedEntry : this.mappingStringForTopic.split(",")) {
      String[] columnNameMap = mappedEntry.trim().split("=", 2);
      if (columnNameMap.length != 2) {
        throw new DataException("Each mapping entry must have the form column=key.field, column=value.field or column=header.field.");
      }
      String recordFieldMapping = columnNameMap[1].trim();
      String[] recordFieldParts = recordFieldMapping.split("\\.", 2);
      String recordField = recordFieldParts.length == 2 ? recordFieldParts[1] : "";
      String scyllaColumnName = columnNameMap[0].trim();
      if (delete && !recordFieldMapping.startsWith("key.")) {
        // The deprecated __timestamp mapping stamps deletes too, and needs no value schema.
        if (scyllaColumnName.equals("__timestamp") && recordFieldMapping.startsWith("value.")) {
          timeStampMappedField = recordField;
        }
        continue;
      }
      KafkaScyllaColumnMapper kafkaScyllaColumnMapper = new KafkaScyllaColumnMapper(
              CqlIdentifier.fromInternal(columnId(scyllaColumnName)).asCql(true));
      if (recordFieldMapping.startsWith("key.")) {
        if (record.keySchema() != null) {
          kafkaScyllaColumnMapper.kafkaRecordField = getFiledForNameFromSchema(record.keySchema(), recordField, "record.keySchema()");
        }
        tablePartitionKeyMap.put(recordField, kafkaScyllaColumnMapper);
      } else if (recordFieldMapping.startsWith("value.")) {
        Field valueField = null;
        // The expiry is read by the RecordExpiry built from the mapping, and need not be in the schema.
        if (record.valueSchema() != null && !scyllaColumnName.equals("__expiration")) {
          valueField = getFiledForNameFromSchema(record.valueSchema(), recordField, "record.valueSchema()");
        }
        if (scyllaColumnName.equals("__ttl")) {
          ttlMappedField = recordField;
        } else if (scyllaColumnName.equals("__expiration")) {
          continue;
        } else if (scyllaColumnName.equals("__timestamp")) {
          timeStampMappedField = recordField;
        } else {
          kafkaScyllaColumnMapper.kafkaRecordField = valueField;
          tableColumnMap.put(recordField, kafkaScyllaColumnMapper);
        }
      } else if (recordFieldMapping.startsWith("header.")) {
        int index = 0;
        for (Header header : record.headers()) {
          if (header.key().equals(recordField)) {
            if (header.schema().type().isPrimitive()) {
              kafkaScyllaColumnMapper.kafkaRecordField = new Field(header.key(), index, header.schema());
              tableColumnMap.put(recordField, kafkaScyllaColumnMapper);
              index++;
            } else {
              throw new IllegalArgumentException(String.format("Header schema type should be of primitive type. "
                      + "%s schema type is not allowed in header.", header.schema().type().getName()));
            }
          }
        }
      } else {
        throw new IllegalArgumentException("field name must start with 'key.', 'value.' or 'header.'.");
      }
    }
    this.tablePartitionKeyMap = tablePartitionKeyMap;
    this.tableColumnMap = tableColumnMap;
    this.ttlMappedField = ttlMappedField;
    this.timeStampMappedField = timeStampMappedField;
    this.isScyllaColumnsMapped = false;
  }

  /**
   * Completes the mapping that the last record resolved, once that record is to be written as an insert.
   */
  public void completeMapping() {
    this.isScyllaColumnsMapped = mappingStringForTopic != null;
  }

  private Field getFiledForNameFromSchema(Schema schema, String name, String schemaType) {
    Field schemaField = schema.field(name);
    if (null == schemaField) {
      throw new DataException(
              String.format(
                      schemaType + " must contain all of key fields mentioned in the "
                                + "'topic.my_topic.my_ks.my_table.mapping' config. " + schemaType
                                + "is missing field '%s'. " + schemaType + " is used by the connector "
                                + "to persist data to the table in ScyllaDb. Here are "
                                + "the available fields for " + schemaType + "(%s).",
                      name,
                      Joiner.on(", ").join(
                              schema.fields().stream().map(Field::name).collect(Collectors.toList())
                      )
              )
      );
    }
    return schemaField;
  }

  /**
   * Sets the TTL of the record from its mapped TTL or expiry field, if any.
   *
   * @return false when the record has already expired and is not to be written; see {@link #deletesExpired()}.
   */
  public boolean setTtlIfAvailable(SinkRecord record) {
    return setTtlIfAvailable(record, System.currentTimeMillis());
  }

  boolean setTtlIfAvailable(SinkRecord record, long currentTimeMillis) {
    // Tombstones carry no value, so value-mapped fields cannot apply to them.
    if (record.value() == null) {
      return true;
    }
    if (ttlMappedField != null) {
      Object ttlValue = getValueOfField(record.value(), ttlMappedField);
      if (ttlValue == null) {
        throw new DataException(String.format(
                "The record in topic '%s' (partition %d, offset %d) has no TTL in field '%s'. "
                        + "__ttl names a top-level field, not a nested path.",
                record.topic(), record.kafkaPartition(), record.kafkaOffset(), ttlMappedField));
      } else if (ttlValue instanceof  Integer) {
        this.ttl = (Integer) ttlValue;
      } else {
        throw new DataException(
                String.format("TTL should be of type Integer. But record provided for %s is of type %s",
                        ttlMappedField, ttlValue.getClass().getName()
                ));
      }
    } else if (expiry != null) {
      final OptionalInt ttlSeconds = expiry.ttlSeconds(record, currentTimeMillis);
      if (!ttlSeconds.isPresent()) {
        return false;
      }
      this.ttl = ttlSeconds.getAsInt();
    }
    return true;
  }

  public Object getValueOfField(Object value, String field) {
    Preconditions.checkNotNull(value, "value cannot be null.");
    if (value instanceof Struct) {
      return ((Struct)value).get(field);
    } else {
      if (!(value instanceof Map)) {
        throw new DataException(String.format("Only Schema (%s) or Schema less (%s) are supported. %s is not a supported type.", Struct.class.getName(), Map.class.getName(), value.getClass().getName()));
      }
      return ((Map)value).get(field);
    }
  }

  public String getKeyspace() {
    return keyspace;
  }

  public String getTable() {
    return table;
  }

  public Map<String, KafkaScyllaColumnMapper> getTablePartitionKeyMap() {
    return tablePartitionKeyMap;
  }

  /**
   * Columns a delete binds the given key fields to: the {@code key.*} entries, then for other key
   * fields the column their {@code value.*} namesake maps to, as a composite primary key can be
   * mapped from both. Without {@code key.*} entries, unmapped key fields go to a column of their
   * own name. With them, an unmapped key field is left out, as inserts leave it out, so a key may
   * carry fields that are not columns. Every column must be in the primary key, since the key may
   * also feed regular columns, and each is bound once: a {@code key.*} entry wins over a namesake,
   * then the earlier key field wins.
   * An own-name fallback to an explicitly mapped primary key column fails, since its insert source
   * differs from the fallback key field.
   *
   * @param keyFields the record key's fields, in a stable order
   * @param primaryKeyColumn whether a column is in the table's primary key
   */
  public Map<String, KafkaScyllaColumnMapper> getDeleteKeyMap(Collection<String> keyFields,
                                                              Predicate<String> primaryKeyColumn) {
    return getDeleteKeyMap(keyFields, primaryKeyColumn, Function.identity());
  }

  public Map<String, KafkaScyllaColumnMapper> getDeleteKeyMap(Collection<String> keyFields,
                                                              Predicate<String> primaryKeyColumn,
                                                              Function<String, String> primaryKeyColumnName) {
    Map<String, KafkaScyllaColumnMapper> deleteKeyMap = new HashMap<>();
    Set<String> boundColumns = new HashSet<>();
    for (String keyField : keyFields) {
      KafkaScyllaColumnMapper mapper = tablePartitionKeyMap.get(keyField);
      if (mapper != null && primaryKeyColumn.test(mapper.getScyllaColumnName())
          && boundColumns.add(columnId(mapper.getScyllaColumnName()))) {
        deleteKeyMap.put(keyField, mapper);
      }
    }
    for (String keyField : keyFields) {
      if (deleteKeyMap.containsKey(keyField)) {
        continue;
      }
      String column = valueFieldColumns.get(keyField);
      if (column != null && primaryKeyColumn.test(column) && boundColumns.add(columnId(column))) {
        deleteKeyMap.put(keyField, new KafkaScyllaColumnMapper(column));
      }
    }
    // Resolve every value namesake before considering an own-name fallback.
    for (String keyField : keyFields) {
      if (!tablePartitionKeyMap.isEmpty() || deleteKeyMap.containsKey(keyField)
          || valueFieldColumns.containsKey(keyField)) {
        continue;
      }
      if (primaryKeyColumn.test(keyField)) {
        String column = primaryKeyColumnName.apply(keyField);
        if (boundColumns.contains(columnId(column))) {
          continue;
        }
        String source = physicalColumnSources.get(columnId(column));
        if (source != null) {
          throw new DataException(String.format(
                  "Cannot delete by key field '%s': primary key column '%s' is explicitly mapped from '%s'. "
                          + "Configure a key mapping for this column.", keyField, column, source));
        }
        boundColumns.add(columnId(column));
        deleteKeyMap.put(keyField, new KafkaScyllaColumnMapper(column));
      }
    }
    return deleteKeyMap;
  }

  /**
   * Columns a delete binds the given key fields to when the topic has no mapping: each key field
   * that names a primary key column, under its own name, and each column once, by the earlier field.
   */
  public static Map<String, KafkaScyllaColumnMapper> getUnmappedDeleteKeyMap(Collection<String> keyFields,
                                                                            Predicate<String> primaryKeyColumn) {
    Map<String, KafkaScyllaColumnMapper> deleteKeyMap = new HashMap<>();
    Set<String> boundColumns = new HashSet<>();
    for (String keyField : keyFields) {
      if (primaryKeyColumn.test(keyField) && boundColumns.add(columnId(keyField))) {
        deleteKeyMap.put(keyField, new KafkaScyllaColumnMapper(keyField));
      }
    }
    return deleteKeyMap;
  }

  // Unquoted CQL names are case-insensitive, so 'ID' and 'id' are one column.
  private static String columnId(String column) {
    try {
      return CqlIdentifier.fromCql(column).asInternal();
    } catch (IllegalArgumentException e) {
      return column;
    }
  }

  public Map<String, KafkaScyllaColumnMapper> getTableColumnMap() {
    return tableColumnMap;
  }

  public ConsistencyLevel getConsistencyLevel() {
    return consistencyLevel;
  }

  public String getTtlMappedField() {
    return ttlMappedField;
  }

  public Integer getTtl() {
    return ttl;
  }

  /**
   * @return the write timestamp source set by the timestampField settings, or by the deprecated
   * <code>__timestamp</code> mapping; null when the Kafka record timestamp applies.
   */
  public WriteTimestamp getWriteTimestamp() {
    if (writeTimestamp == null && timeStampMappedField != null) {
      return WriteTimestamp.legacyMapping(timeStampMappedField);
    }
    return writeTimestamp;
  }

  /**
   * @return what marks a record with a value as a delete, or null when only tombstones are deletes.
   */
  public DeleteFlag getDeleteFlag() {
    return deleteFlag;
  }

  public boolean isScyllaColumnsMapped() {
    return isScyllaColumnsMapped;
  }

  public void setScyllaColumnsMappedFalse() {
    this.isScyllaColumnsMapped = false;
  }

  public String getMappingStringForTopic() {
    return mappingStringForTopic;
  }

  public boolean isDeletesEnabled() {
    return deletesEnabled;
  }

  /**
   * @return whether a record that has already expired deletes its row, whether or not deletes are
   * enabled: the delete follows from the record's own expiry.
   */
  public boolean deletesExpired() {
    return expiry != null && expiry.behaviorOnExpired() == RecordExpiry.OnExpired.DELETE;
  }

  public static class KafkaScyllaColumnMapper {
    private String scyllaColumnName;
    private Field kafkaRecordField;

    KafkaScyllaColumnMapper(String scyllaColumnName) {
      this.scyllaColumnName = scyllaColumnName;
    }

    public String getScyllaColumnName() {
      return scyllaColumnName;
    }

    public Field getKafkaRecordField() {
      return kafkaRecordField;
    }
  }
}
