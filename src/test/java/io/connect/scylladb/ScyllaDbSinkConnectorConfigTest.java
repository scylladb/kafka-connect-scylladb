package io.connect.scylladb;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import io.connect.scylladb.topictotable.TopicConfigs;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.Before;
import org.junit.Test;

import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class ScyllaDbSinkConnectorConfigTest {

  Map<String, String> settings;
  ScyllaDbSinkConnectorConfig config;

  @Before
  public void before() {
    settings = new HashMap<>();
    settings.put(ScyllaDbSinkConnectorConfig.KEYSPACE_CONFIG, "scylladb");
    config = null;
  }

  @Test
  public void topicTimestampCodecUsesExplicitOffsetBeforeTopicZone() {
    settings.put("topic.events.eu.codec.timeZone", "Asia/Kolkata");
    config = new ScyllaDbSinkConnectorConfig(settings);
    assertTrue(config.topicWiseConfigs.isEmpty());
    TopicTimestampCodec codec = config.timestampCodecs.get("events.eu");
    assertEquals(Instant.parse("2023-12-31T18:30:00Z"), codec.parse("seen", "2024-01-01"));
    assertEquals(Instant.parse("2024-01-01T00:00:00Z"), codec.parse("seen", "2024-01-01+0000"));
    assertEquals(Instant.parse("2024-01-01T06:30:00Z"), codec.parse("seen", "2024-01-01 12:00:00"));
    assertEquals(Instant.parse("2024-01-01T10:00:00Z"), codec.parse("seen", "2024-01-01T12:00:00+0200"));
  }

  @Test
  public void rejectsImpossibleDatesInsteadOfChangingTheDay() {
    settings.put("topic.events.codec.timestamp", "dd/MM/yyyy");
    TopicTimestampCodec codec = new ScyllaDbSinkConnectorConfig(settings).timestampCodecs.get("events");
    assertEquals(Instant.parse("2024-02-29T00:00:00Z"), codec.parse("seen", "29/02/2024"));
    assertThrows(DataException.class, () -> codec.parse("seen", "30/02/2024"));
  }

  @Test
  public void rejectsInvalidTopicTimestampSettings() {
    settings.put("topic.events.codec.timeZone", "Unknown/Zone");
    assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    settings.put("topic.events.codec.timeZone", "UTC");
    settings.put("topic.events.codec.timestamp", "invalid");
    assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
  }

  @Test
  public void shouldRejectInvalidCommitAfterEveryBatch() {
    settings.put(ScyllaDbSinkConnectorConfig.OFFSET_COMMIT_AFTER_EVERY_BATCH, "sometimes");
    assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
  }

  @Test
  public void shouldAcceptValidConfig() {
    settings.put(ScyllaDbSinkConnectorConfig.PORT_CONFIG, "9042");
    config = new ScyllaDbSinkConnectorConfig(settings);
    assertNotNull(config);
  }

  @Test
  public void shouldUseDefaults() {
    config = new ScyllaDbSinkConnectorConfig(settings);
    assertEquals(true, config.keyspaceCreateEnabled);
  }

  @Test
  public void shouldKeyTopicSettingsByRawTopicName() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "id=key.id");
    settings.put("topic.a.b-c.ks1.t1.ttlSeconds", "3600");
    config = new ScyllaDbSinkConnectorConfig(settings);
    TopicConfigs topicConfigs = config.topicWiseConfigs.get("a.b-c");
    assertNotNull(topicConfigs);
    assertEquals("ks1", topicConfigs.getKeyspace());
    assertEquals("t1", topicConfigs.getTable());
    assertEquals("id=key.id", topicConfigs.getMappingStringForTopic());
    assertEquals(Integer.valueOf(3600), topicConfigs.getTtl());
    assertNull(config.topicWiseConfigs.get("a_b_c"));
  }

  @Test
  public void shouldRejectColumnMappedFromKeyAndValue() {
    String setting = "topic.a.b-c.ks1.T1.mapping";
    settings.put(setting, "userid=key.id, userid=value.id");

    ConfigException ex = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(ex.getMessage(), ex.getMessage().contains(setting));
    assertTrue(ex.getMessage(), ex.getMessage().contains("Column 'userid'"));
  }

  @Test
  public void shouldRejectConflictingSourcesWhenFieldNameContainsEqualsSign() {
    String setting = "topic.a.ks1.t1.mapping";
    settings.put(setting, "userid=key.id=ignored,userid=value.id");

    ConfigException ex = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(ex.getMessage(), ex.getMessage().contains(setting));
    assertTrue(ex.getMessage(), ex.getMessage().contains("Column 'userid'"));
  }

  @Test
  public void shouldAcceptEqualsSignInMappingSource() {
    settings.put("topic.a.ks1.t1.mapping", "payload=value.a=b");

    assertNotNull(new ScyllaDbSinkConnectorConfig(settings).topicWiseConfigs.get("a"));
  }

  @Test
  public void shouldAcceptRepeatedSourceWithSurroundingWhitespace() {
    settings.put("topic.a.ks1.t1.mapping", "userid=key.id,userid= key.id ");

    assertNotNull(new ScyllaDbSinkConnectorConfig(settings).topicWiseConfigs.get("a"));
  }

  @Test
  public void shouldRejectMappingEntryWithoutSource() {
    String setting = "topic.a.ks1.t1.mapping";
    settings.put(setting, "userid=");

    ConfigException ex = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(ex.getMessage(), ex.getMessage().contains(setting));
    assertTrue(ex.getMessage(), ex.getMessage().contains("Invalid mapping entry 'userid='"));
    assertTrue(ex.getMessage(), ex.getMessage().contains("column=key.<field>"));
    assertTrue(ex.getMessage(), ex.getMessage().contains("column=value.<field>"));
    assertTrue(ex.getMessage(), ex.getMessage().contains("column=header.<name>"));
  }

  @Test
  public void shouldExplainExpirationMappingWithoutSource() {
    String setting = "topic.a.ks1.t1.mapping";
    settings.put(setting, "__expiration=");

    ConfigException ex = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(ex.getMessage(), ex.getMessage().contains(setting));
    assertTrue(ex.getMessage(), ex.getMessage().contains("__expiration=value.<field>"));
    assertTrue(ex.getMessage(), ex.getMessage().contains("nested fields separated by dots"));
  }

  @Test
  public void shouldAcceptMetadataAndQuotedPhysicalColumnWithSameName() {
    settings.put("topic.a.ks1.t1.mapping",
            "id=key.id,__timestamp=value.ts,\"__timestamp\"=value.saved,__ttl=value.ttl,\"__ttl\"=value.savedTtl");
    settings.put(ScyllaDbSinkConnectorConfig.DELETES_ENABLE_CONFIG, "true");

    assertNotNull(new ScyllaDbSinkConnectorConfig(settings).topicWiseConfigs.get("a"));
  }

  @Test
  public void shouldRejectEquivalentColumnNamesMappedFromDifferentFields() {
    settings.put("topic.a.ks1.t1.mapping", "USERID=value.id, \"userid\"=header.id");

    ConfigException ex = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(ex.getMessage(), ex.getMessage().contains("Column 'userid'"));
  }

  @Test
  public void shouldRejectTtlMappedFromTwoValueFields() {
    String setting = "topic.a.ks1.t1.mapping";
    settings.put(setting, "__ttl=value.a,__ttl=value.b");

    ConfigException ex = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(ex.getMessage(), ex.getMessage().contains(setting));
    assertTrue(ex.getMessage(), ex.getMessage().contains("Column '__ttl'"));
  }

  @Test
  public void shouldRejectTimestampMappedFromTwoValueFields() {
    settings.put("topic.a.ks1.t1.mapping", "__timestamp=value.a,__timestamp=value.b");

    ConfigException ex = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(ex.getMessage(), ex.getMessage().contains("Column '__timestamp'"));
  }

  @Test
  public void shouldAcceptDistinctQuotedColumnNames() {
    settings.put("topic.a.ks1.t1.mapping", "userid=key.id, \"USERID\"=value.id");

    assertNotNull(new ScyllaDbSinkConnectorConfig(settings).topicWiseConfigs.get("a"));
  }

  @Test
  public void shouldKeyTopicSettingsForHyphenatedTopic() {
    settings.put("topic.topic-name.ks.tablename.ttlSeconds", "3600");
    config = new ScyllaDbSinkConnectorConfig(settings);
    assertEquals(Integer.valueOf(3600), config.topicWiseConfigs.get("topic-name").getTtl());
    assertEquals("tablename", config.topicWiseConfigs.get("topic-name").getTable());
  }

  @Test(expected = ConfigException.class)
  public void shouldRejectTwoTargetsForOneTopic() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "id=key.id");
    settings.put("topic.a.b-c.ks1.t2.ttlSeconds", "3600");
    new ScyllaDbSinkConnectorConfig(settings);
  }

  @Test
  public void shouldTreatUnquotedTargetNamesCaseInsensitively() {
    settings.put("topic.a.b-c.ks1.T1.mapping", "id=key.id");
    settings.put("topic.a.b-c.KS1.t1.ttlSeconds", "3600");
    assertNotNull(new ScyllaDbSinkConnectorConfig(settings).topicWiseConfigs.get("a.b-c"));
  }

  @Test
  public void shouldRejectTargetNamesThatAreNotCql() {
    settings.put("topic.a.1ks.t1.ttlSeconds", "3600");
    ConfigException keyspace = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(keyspace.getMessage(), keyspace.getMessage().contains("topic.a.1ks.t1.ttlSeconds"));

    settings.clear();
    settings.put(ScyllaDbSinkConnectorConfig.KEYSPACE_CONFIG, "scylladb");
    settings.put("topic.a.ks1.a-b.ttlSeconds", "3600");
    ConfigException table = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(table.getMessage(), table.getMessage().contains("topic.a.ks1.a-b.ttlSeconds"));
  }

  @Test
  public void shouldRejectEmptyQuotedTargetName() {
    settings.put("topic.a.ks1.\"\".mapping", "id=key.id");
    ConfigException ex = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(ex.getMessage(), ex.getMessage().contains("topic.a.ks1.\"\".mapping"));
  }

  @Test
  public void shouldRejectUndoubledQuoteInQuotedTargetName() {
    settings.put("topic.a.\"a\"b\".t1.ttlSeconds", "3600");
    ConfigException keyspace = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(keyspace.getMessage(), keyspace.getMessage().contains("must be valid CQL names"));

    settings.clear();
    settings.put(ScyllaDbSinkConnectorConfig.KEYSPACE_CONFIG, "scylladb");
    settings.put("topic.a.ks1.\"a\"b\".ttlSeconds", "3600");
    ConfigException table = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(table.getMessage(), table.getMessage().contains("must be valid CQL names"));
  }

  @Test
  public void shouldAcceptDoubledQuoteInQuotedTargetName() {
    settings.put("topic.a.ks1.\"a\"\"b\".ttlSeconds", "3600");
    String table = new ScyllaDbSinkConnectorConfig(settings).topicWiseConfigs.get("a").getTable();
    assertEquals("a\"b", CqlIdentifier.fromCql(table).asInternal());
  }

  @Test
  public void shouldRejectUnbalancedQuoteInTargetName() {
    settings.put("topic.a.ks1.\"abc.ttlSeconds", "3600");
    ConfigException ex = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(ex.getMessage(), ex.getMessage().contains("must be valid CQL names"));
  }

  @Test
  public void shouldUseKafkaTimestampByDefault() {
    config = new ScyllaDbSinkConnectorConfig(settings);
    assertNull(config.writeTimestamp);
  }

  @Test
  public void shouldLetPerTopicTimestampSettingsOverrideConnectorOnes() {
    settings.put(ScyllaDbSinkConnectorConfig.TIMESTAMP_FIELD_CONFIG, "value.lut");
    settings.put(ScyllaDbSinkConnectorConfig.TIMESTAMP_UNIT_CONFIG, "MILLISECONDS");
    settings.put("topic.a.ks.t.timestampUnit", "SECONDS");
    settings.put("topic.b.ks.t.timestampField", "header.lut");
    config = new ScyllaDbSinkConnectorConfig(settings);
    assertNotNull(config.writeTimestamp);
    SinkRecord record = new SinkRecord("a", 0, null, null, null,
        java.util.Collections.singletonMap("lut", 2L), 0L, 0L, null);
    record.headers().addLong("lut", 3L);
    assertEquals(2_000L, config.writeTimestamp.micros(record));
    assertEquals(2_000_000L, config.topicWiseConfigs.get("a").getWriteTimestamp().micros(record));
    assertEquals(3_000L, config.topicWiseConfigs.get("b").getWriteTimestamp().micros(record));
  }

  @Test(expected = ConfigException.class)
  public void shouldRejectInvalidTimestampField() {
    settings.put(ScyllaDbSinkConnectorConfig.TIMESTAMP_FIELD_CONFIG, "lut");
    new ScyllaDbSinkConnectorConfig(settings);
  }

  @Test(expected = ConfigException.class)
  public void shouldRejectInvalidTimestampUnit() {
    settings.put(ScyllaDbSinkConnectorConfig.TIMESTAMP_UNIT_CONFIG, "HOURS");
    new ScyllaDbSinkConnectorConfig(settings);
  }

  @Test(expected = ConfigException.class)
  public void shouldRejectInvalidPerTopicTimestampUnitWithoutField() {
    settings.put("topic.a.ks.t.timestampUnit", "HOURS");
    new ScyllaDbSinkConnectorConfig(settings);
  }

  @Test(expected = ConfigException.class)
  public void shouldRejectInvalidPerTopicTimestampUnit() {
    settings.put("topic.a.ks.t.timestampField", "value.lut");
    settings.put("topic.a.ks.t.timestampUnit", "HOURS");
    new ScyllaDbSinkConnectorConfig(settings);
  }

  @Test
  public void shouldNameInvalidPerTopicTimestampSetting() {
    settings.put("topic.a.ks.t.timestampUnit", "HOURS");
    ConfigException unit = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(unit.getMessage(), unit.getMessage().contains("topic.a.ks.t.timestampUnit"));

    settings.remove("topic.a.ks.t.timestampUnit");
    settings.put("topic.a.ks.t.timestampField", "lut");
    ConfigException field = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(field.getMessage(), field.getMessage().contains("topic.a.ks.t.timestampField"));
  }

  @Test
  public void shouldRetryWithoutLimitByDefault() {
    config = new ScyllaDbSinkConnectorConfig(settings);
    assertEquals(-1, config.maxRetries);
    assertEquals(3000L, config.retryBackoffMs);
  }

  @Test(expected = ConfigException.class)
  public void shouldRejectMaxRetriesBelowMinusOne() {
    settings.put(ScyllaDbSinkConnectorConfig.MAX_RETRIES_CONFIG, "-2");
    new ScyllaDbSinkConnectorConfig(settings);
  }

  @Test(expected = ConfigException.class)
  public void shouldRejectZeroRetryBackoff() {
    settings.put(ScyllaDbSinkConnectorConfig.RETRY_BACKOFF_MS_CONFIG, "0");
    new ScyllaDbSinkConnectorConfig(settings);
  }

  @Test(expected = ConfigException.class)
  public void shouldRejectSerialConsistencyLevel() {
    settings.put(ScyllaDbSinkConnectorConfig.CONSISTENCY_LEVEL_CONFIG, "LOCAL_SERIAL");
    new ScyllaDbSinkConnectorConfig(settings);
  }

  @Test
  public void shouldRejectSerialTopicConsistencyLevel() {
    settings.put("topic.a.b-c.ks1.t1.consistencyLevel", "SERIAL");
    ConfigException ex = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(ex.getMessage(), ex.getMessage().contains("topic.a.b-c.ks1.t1.consistencyLevel"));
  }

  @Test
  public void shouldListOnlyWritableTopicConsistencyLevels() {
    settings.put("topic.a.ks1.t1.consistencyLevel", "FOO");
    DataException ex = assertThrows(DataException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(ex.getMessage(), ex.getMessage().contains("LOCAL_QUORUM"));
    assertFalse(ex.getMessage(), ex.getMessage().contains("SERIAL"));
  }

  @Test
  public void shouldAcceptExpirationOffsetTopicConfig() {
    settings.put(
            "topic.events.scylladb.events.mapping",
            "id=key.id, __expiration=value.validUntil");
    settings.put(
            "topic.events.scylladb.events.expirationOffsetSeconds",
            "86400");
    settings.put("topic.events.scylladb.events.expirationUnit", "MILLISECONDS");

    config = new ScyllaDbSinkConnectorConfig(settings);

    assertNotNull(config.topicWiseConfigs.get("events"));
  }

  @Test
  public void shouldRequireExpirationUnitWithExpirationMapping() {
    settings.put("topic.events.scylladb.events.mapping", "id=key.id, __expiration=value.validUntil");
    ConfigException e = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(e.getMessage(), e.getMessage().contains("topic.events.scylladb.events.expirationUnit"));
  }

  @Test
  public void shouldNameInvalidPerTopicExpirationSettings() {
    settings.put("topic.a.ks.t.mapping", "id=key.id, __expiration=value.validUntil");
    settings.put("topic.a.ks.t.expirationUnit", "HOURS");
    ConfigException unit = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(unit.getMessage(), unit.getMessage().contains("topic.a.ks.t.expirationUnit"));

    settings.put("topic.a.ks.t.expirationUnit", "SECONDS");
    settings.put("topic.a.ks.t.expirationOffsetSeconds", "-1");
    ConfigException offset = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(offset.getMessage(), offset.getMessage().contains("topic.a.ks.t.expirationOffsetSeconds"));

    settings.remove("topic.a.ks.t.expirationOffsetSeconds");
    settings.put("topic.a.ks.t.behaviorOnExpired", "yes");
    ConfigException behavior = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(behavior.getMessage(), behavior.getMessage().contains("topic.a.ks.t.behaviorOnExpired"));
  }

  @Test
  public void shouldNameExpirySettingsAsWrittenForACaseVariantTable() {
    settings.put("topic.a.ks1.T1.mapping", "id=key.id, __expiration=value.validUntil");
    settings.put("topic.a.ks1.t1.expirationUnit", "HOURS");
    ConfigException e = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(e.getMessage(), e.getMessage().contains("topic.a.ks1.t1.expirationUnit"));
    assertFalse(e.getMessage(), e.getMessage().contains("T1.expirationUnit"));
  }

  @Test
  public void shouldRejectExpirySettingWithoutExpirationMapping() {
    settings.put("topic.a.ks.t.mapping", "id=key.id");
    settings.put("topic.a.ks.t.behaviorOnExpired", "FAIL");
    ConfigException e = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(e.getMessage(), e.getMessage().contains("topic.a.ks.t.behaviorOnExpired"));
    assertTrue(e.getMessage(), e.getMessage().contains("no __expiration"));
  }

  @Test
  public void shouldNameMappingWithBothTtlAndExpiration() {
    settings.put("topic.events.scylladb.events.mapping", "id=key.id, __ttl=value.ttl, __expiration=value.validUntil");
    settings.put("topic.events.scylladb.events.expirationUnit", "SECONDS");
    ConfigException e = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(e.getMessage(), e.getMessage().contains("topic.events.scylladb.events.mapping"));
  }

  //TODO: Add more tests

  @Test
  public void shouldTrimPerTopicTimestampField() {
    settings.put("topic.a.ks.t.timestampField", "value.lut ");
    config = new ScyllaDbSinkConnectorConfig(settings);
    SinkRecord record = new SinkRecord("a", 0, null, null, null,
        java.util.Collections.singletonMap("lut", 2L), 0L, 0L, null);
    assertEquals(2L, config.topicWiseConfigs.get("a").getWriteTimestamp().micros(record));
  }

  @Test
  public void shouldTurnOffTimestampFieldWithBlankPerTopicValue() {
    settings.put(ScyllaDbSinkConnectorConfig.TIMESTAMP_FIELD_CONFIG, "value.lut");
    settings.put("topic.a.ks.t.timestampField", "  ");
    config = new ScyllaDbSinkConnectorConfig(settings);
    assertNull(config.topicWiseConfigs.get("a").getWriteTimestamp());
  }

  @Test
  public void shouldNameInvalidConnectorTimestampField() {
    settings.put(ScyllaDbSinkConnectorConfig.TIMESTAMP_FIELD_CONFIG, "lut");
    ConfigException ex = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(ex.getMessage(), ex.getMessage().contains(ScyllaDbSinkConnectorConfig.TIMESTAMP_FIELD_CONFIG));
  }

  @Test
  public void shouldLetPerTopicDeleteSettingsOverrideConnectorOnes() {
    settings.put(ScyllaDbSinkConnectorConfig.DELETES_FIELD_CONFIG, "value.op");
    settings.put(ScyllaDbSinkConnectorConfig.DELETES_VALUES_CONFIG, "delete");
    settings.put("topic.a.ks.t.deletesValues", "d,remove");
    settings.put("topic.b.ks.t.deletesField", "value.metadata.op");
    config = new ScyllaDbSinkConnectorConfig(settings);
    Map<String, Object> value = new HashMap<>();
    value.put("op", "remove");
    value.put("metadata", Collections.singletonMap("op", "delete"));
    SinkRecord record = new SinkRecord("a", 0, null, null, null, value, 0L);
    assertEquals(false, config.deleteFlag.matches(record));
    assertEquals(true, config.topicWiseConfigs.get("a").getDeleteFlag().matches(record));
    assertEquals(true, config.topicWiseConfigs.get("b").getDeleteFlag().matches(record));
  }

  @Test
  public void shouldLeaveDeleteFlagOffByDefault() {
    config = new ScyllaDbSinkConnectorConfig(settings);
    assertNull(config.deleteFlag);
  }

  void assertRejectedNaming(String setting) {
    ConfigException ex = assertThrows(ConfigException.class, () -> new ScyllaDbSinkConnectorConfig(settings));
    assertTrue(ex.getMessage(), ex.getMessage().contains(setting));
  }

  @Test
  public void shouldRejectDeleteFieldWithoutValues() {
    settings.put(ScyllaDbSinkConnectorConfig.DELETES_FIELD_CONFIG, "value.op");
    assertRejectedNaming(ScyllaDbSinkConnectorConfig.DELETES_VALUES_CONFIG);
  }

  @Test
  public void shouldRejectInvalidDeleteField() {
    settings.put(ScyllaDbSinkConnectorConfig.DELETES_FIELD_CONFIG, "op");
    settings.put(ScyllaDbSinkConnectorConfig.DELETES_VALUES_CONFIG, "delete");
    assertRejectedNaming(ScyllaDbSinkConnectorConfig.DELETES_FIELD_CONFIG);
  }

  @Test
  public void shouldRejectBlankPerTopicDeleteValues() {
    settings.put("topic.a.ks.t.deletesField", "value.op");
    settings.put("topic.a.ks.t.deletesValues", " , ");
    assertRejectedNaming("topic.a.ks.t.deletesValues");
  }

  @Test
  public void shouldTurnOffDeleteFlagWithBlankPerTopicField() {
    settings.put(ScyllaDbSinkConnectorConfig.DELETES_FIELD_CONFIG, "value.op");
    settings.put(ScyllaDbSinkConnectorConfig.DELETES_VALUES_CONFIG, "delete");
    settings.put("topic.a.ks.t.deletesField", "  ");
    config = new ScyllaDbSinkConnectorConfig(settings);
    assertNull(config.topicWiseConfigs.get("a").getDeleteFlag());
  }

  @Test
  public void shouldRejectDeleteValuesWithoutAnyField() {
    settings.put(ScyllaDbSinkConnectorConfig.DELETES_VALUES_CONFIG, "delete");
    assertRejectedNaming(ScyllaDbSinkConnectorConfig.DELETES_VALUES_CONFIG);
  }

  @Test
  public void shouldRejectDeleteValuesWithOnlyBlankPerTopicField() {
    settings.put(ScyllaDbSinkConnectorConfig.DELETES_VALUES_CONFIG, "delete");
    settings.put("topic.a.ks.t.deletesField", "  ");
    assertRejectedNaming(ScyllaDbSinkConnectorConfig.DELETES_VALUES_CONFIG);
  }

  @Test
  public void shouldAcceptConnectorDeleteValuesForPerTopicField() {
    settings.put(ScyllaDbSinkConnectorConfig.DELETES_VALUES_CONFIG, "delete");
    settings.put("topic.a.ks.t.deletesField", "value.op");
    assertNotNull(new ScyllaDbSinkConnectorConfig(settings).topicWiseConfigs.get("a").getDeleteFlag());
  }

  @Test
  public void shouldRejectPerTopicDeleteValuesWithoutField() {
    settings.put("topic.a.ks.t.deletesValues", "delete");
    assertRejectedNaming("topic.a.ks.t.deletesValues");
  }

  @Test
  public void shouldNameInvalidPerTopicDeleteField() {
    settings.put("topic.a.ks.t.deletesField", "op");
    settings.put("topic.a.ks.t.deletesValues", "delete");
    assertRejectedNaming("topic.a.ks.t.deletesField");
  }

  @Test
  public void shouldNamePerTopicDeleteFieldWithoutValues() {
    settings.put("topic.a.ks.t.deletesField", "value.op");
    assertRejectedNaming("topic.a.ks.t.deletesField");
  }
}
