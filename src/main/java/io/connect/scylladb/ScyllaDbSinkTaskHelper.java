package io.connect.scylladb;

import com.datastax.oss.driver.api.core.cql.BoundStatement;
import io.connect.scylladb.topictotable.TopicConfigs;
import io.connect.scylladb.utils.ScyllaDbConstants;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;

public class ScyllaDbSinkTaskHelper {

  private static final Logger log = LoggerFactory.getLogger(ScyllaDbSinkTaskHelper.class);

  private ScyllaDbSinkConnectorConfig scyllaDbSinkConnectorConfig;
  private ScyllaDbSession session;
  private Map<TopicPartition, Integer> topicPartitionRecordSizeMap;


  public ScyllaDbSinkTaskHelper(ScyllaDbSinkConnectorConfig scyllaDbSinkConnectorConfig,
                                ScyllaDbSession session) {
    this.scyllaDbSinkConnectorConfig = scyllaDbSinkConnectorConfig;
    this.session = session;
  }

  public void validateRecord(SinkRecord record) {
    if (null == record.key()) {
      throw new DataException(
              "Record with a null key was encountered. This connector requires that records "
                      + "from Kafka contain the keys for the ScyllaDb table. Please use a "
                      + "transformation like org.apache.kafka.connect.transforms.ValueToKey "
                      + "to create a key with the proper fields."
      );
    }

    if (!(record.key() instanceof Struct) && !(record.key() instanceof Map)) {
      throw new DataException(
              "Key must be a struct or map. This connector requires that records from Kafka "
                      + "contain the keys for the ScyllaDb table. Please use a transformation like "
                      + "org.apache.kafka.connect.transforms.ValueToKey to create a key with the "
                      + "proper fields."
      );
    }
  }

  private static String sanitizedTableName(String topic) {
    return topic.replaceAll("\\.", "_").replaceAll("-", "_");
  }

  private RecordToBoundStatementConverter forTopic(RecordToBoundStatementConverter converter, String topic) {
    TopicTimestampCodec codec = scyllaDbSinkConnectorConfig.timestampCodecs.get(topic);
    return codec == null ? converter : converter.withTimestampCodec(codec);
  }

  private TopicConfigs topicConfigsFor(String topic) {
    final Map<String, TopicConfigs> topicWiseConfigs = scyllaDbSinkConnectorConfig.topicWiseConfigs;
    final String sanitized = sanitizedTableName(topic);
    TopicConfigs topicConfigs = topicWiseConfigs.get(topic);
    if (topicConfigs == null) {
      // Before per-topic settings were matched by the raw topic name, they only took effect
      // when written with the sanitized name, so keep accepting that form, unless the sanitized
      // name is, or under topics.regex may be, a topic of this connector in its own right.
      if (!scyllaDbSinkConnectorConfig.topicsByRegex
              && !scyllaDbSinkConnectorConfig.listedTopics.contains(sanitized)) {
        topicConfigs = topicWiseConfigs.get(sanitized);
      } else if (topicWiseConfigs.containsKey(sanitized)
              && scyllaDbSinkConnectorConfig.topicSettingWarnings.add(topic)) {
        log.warn("put() - Per-topic settings 'topic.{}.*' do not apply to topic '{}': as '{}' is, or under topics.regex "
                + "may be, a topic of its own, they apply only to it. Use 'topic.{}.*' for topic '{}'.",
                sanitized, topic, sanitized, topic, topic);
      }
      if (topicConfigs != null && scyllaDbSinkConnectorConfig.topicSettingWarnings.add(topic)) {
        log.warn("put() - Per-topic settings for topic '{}' are configured as 'topic.{}.*'. This form is deprecated; "
                + "use the topic name of the record: 'topic.{}.*'.", topic, sanitized, topic);
      }
    } else if (!sanitized.equals(topic) && topicWiseConfigs.containsKey(sanitized)
            && scyllaDbSinkConnectorConfig.topicSettingWarnings.add(topic)) {
      log.warn("put() - Topic '{}' has settings under both 'topic.{}.*' and 'topic.{}.*'. Only 'topic.{}.*' apply to it; "
              + "the others apply only to a topic named '{}'.", topic, topic, sanitized, topic, sanitized);
    }
    return topicConfigs;
  }

  /**
   * @return the statement to execute for the record, or <code>null</code> when there is nothing to
   * execute: a delete from a table that does not exist, or a record that has already expired and
   * is to be skipped. A record that has already expired and is to delete its row is a delete.
   */
  public BoundStatement getBoundStatementForRecord(SinkRecord record) {
    BoundStatement boundStatement = null;
    final TopicConfigs topicConfigs = topicConfigsFor(record.topic());
    final String keyspace;
    final String tableName;
    final DeleteFlag deleteFlag = topicConfigs != null
            ? topicConfigs.getDeleteFlag() : scyllaDbSinkConnectorConfig.deleteFlag;
    // Sources that send deletes as records with a payload flag them in a field.
    boolean delete = null == record.value() || deleteFlag != null && deleteFlag.matches(record);
    boolean expired = false;
    if (topicConfigs != null) {
      keyspace = topicConfigs.getKeyspace();
      tableName = topicConfigs.getTable();
      if (topicConfigs.getMappingStringForTopic() != null && !topicConfigs.isScyllaColumnsMapped()) {
        // Before the expiry decision: until a record is written as an insert, one missing a mapped
        // field fails even when it is skipped.
        topicConfigs.resolveMapping(record, delete);
      }
      if (!delete && !topicConfigs.setTtlIfAvailable(record)) {
        if (!topicConfigs.deletesExpired()) {
          log.warn("put() - record of topic '{}' (partition {}, offset {}) has already expired. Skipping it.",
                  record.topic(), record.kafkaPartition(), record.kafkaOffset());
          return null;
        }
        // DEBUG, as a lagging sink meets many: deleting is the default.
        log.debug("put() - record of topic '{}' (partition {}, offset {}) has already expired. Deleting its row.",
                record.topic(), record.kafkaPartition(), record.kafkaOffset());
        delete = true;
        expired = true;
      }
    } else {
      keyspace = scyllaDbSinkConnectorConfig.keyspace;
      tableName = sanitizedTableName(record.topic());
    }
    final WriteTimestamp writeTimestamp = topicConfigs != null
            ? topicConfigs.getWriteTimestamp() : scyllaDbSinkConnectorConfig.writeTimestamp;
    // A write reads its field before any DDL, so a record that fails here leaves the table untouched.
    // A delete reads it once its table is known to exist, so a delete from a missing table is skipped.
    Long fieldTimestamp = writeTimestamp != null && !delete ? writeTimestamp.micros(record) : null;
    if (delete) {
      // An expired record's delete follows from its own expiry, not from the source deleting it.
      boolean deletionEnabled = expired || (topicConfigs != null
              ? topicConfigs.isDeletesEnabled() : scyllaDbSinkConnectorConfig.deletesEnabled);
      if (deletionEnabled) {
        if (this.session.tableExists(keyspace, tableName)) {
          fieldTimestamp = writeTimestamp != null ? writeTimestamp.micros(record) : null;
          final RecordToBoundStatementConverter boundStatementConverter =
                  forTopic(this.session.delete(keyspace, tableName), record.topic());
          final RecordToBoundStatementConverter.State state = boundStatementConverter.convert(record, topicConfigs, ScyllaDbConstants.DELETE_OPERATION);
          final String expiredHint = expired
                  ? " A record that has already expired deletes its row by its key; behaviorOnExpired=SKIP skips it instead."
                  : "";
          if (state.parameters == 0) {
            throw new DataException("key must contain the columns in the primary key." + expiredHint);
          }
          final List<String> unbound = state.unboundVariables();
          if (!unbound.isEmpty()) {
            throw new DataException(String.format(
                    "key must contain the columns in the primary key, but primary key column(s) %s of table "
                            + "'%s.%s' are not bound by it.%s", unbound, keyspace, tableName, expiredHint));
          }
          boundStatement = state.statement;
        } else {
          log.warn("put() - table '{}.{}' does not exist. Skipping delete.", keyspace, tableName);
          return null;
        }
      } else {
        throw new DataException(
                String.format("Record with null value or flagged as a delete found for the key '%s'. If you are trying to delete the record set "
                                + "scylladb.deletes.enabled = true or topic.my_topic.my_ks.my_table.deletesEnabled = true in "
                                + "your connector configuration.",
                        record.key()));
      }
    } else {
      // Only a record written as an insert decides the column types: a skipped or deleted one, or one
      // that fails here, leaves the mapping to be resolved again by the next record.
      final boolean completesMapping = topicConfigs != null && !topicConfigs.isScyllaColumnsMapped();
      if (completesMapping) {
        topicConfigs.completeMapping();
      }
      try {
        this.session.createOrAlterTable(keyspace, tableName, record, topicConfigs);
        final RecordToBoundStatementConverter boundStatementConverter =
                forTopic(this.session.insert(keyspace, tableName, topicConfigs), record.topic());
        final RecordToBoundStatementConverter.State state = boundStatementConverter.convert(record, topicConfigs, ScyllaDbConstants.INSERT_OPERATION);
        boundStatement = state.statement;
        if (topicConfigs != null && topicConfigs.getTtl() != null) {
          // The TTL marker is anonymous and follows the values.
          final int ttlIndex = boundStatement.getPreparedStatement().getVariableDefinitions().size() - 1;
          boundStatement = boundStatement.setInt(ttlIndex, topicConfigs.getTtl());
        }
      } catch (RuntimeException e) {
        if (completesMapping) {
          topicConfigs.setScyllaColumnsMappedFalse();
        }
        throw e;
      }
    }

    // The Kafka timestamp is read last, as before, so the delete checks above still report first.
    final long timestamp = fieldTimestamp != null ? fieldTimestamp : WriteTimestamp.kafkaTimestampMicros(record);
    if (topicConfigs != null) {
      log.trace("Topic mapped Consistency level : " + topicConfigs.getConsistencyLevel()
              + ", Record/Topic mapped timestamp : " + timestamp);
      boundStatement = boundStatement.setConsistencyLevel(topicConfigs.getConsistencyLevel());
    } else {
      boundStatement = boundStatement.setConsistencyLevel(this.scyllaDbSinkConnectorConfig.consistencyLevel);
    }
    // The write timestamp is the only ordering between writes to one row: put() runs them concurrently.
    return boundStatement.setQueryTimestamp(timestamp);
  }
}
