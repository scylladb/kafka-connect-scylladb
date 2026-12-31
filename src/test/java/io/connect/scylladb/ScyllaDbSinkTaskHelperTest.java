package io.connect.scylladb;

import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.type.DataTypes;
import io.connect.scylladb.topictotable.TopicConfigs;
import org.apache.kafka.common.record.TimestampType;
import io.connect.scylladb.utils.ScyllaDbConstants;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ScyllaDbSinkTaskHelperTest {

  static final String TOPIC = "a.b-c";
  static final Schema KEY_SCHEMA = SchemaBuilder.struct().name("key")
      .field("id", Schema.INT64_SCHEMA)
      .build();
  static final Schema VALUE_SCHEMA = SchemaBuilder.struct().name("value")
      .field("id", Schema.INT64_SCHEMA)
      .field("name", Schema.STRING_SCHEMA)
      .field("time", Schema.INT32_SCHEMA)
      .build();
  // A delete flagged in the value carries no written fields, only change metadata.
  static final Schema FLAGGED_SCHEMA = SchemaBuilder.struct().name("flagged")
      .field("op", Schema.STRING_SCHEMA)
      .field("time", Schema.INT32_SCHEMA)
      .build();

  Map<String, String> settings;
  ScyllaDbSession session;
  RecordToBoundStatementConverter converter;
  BoundStatement statement;
  ColumnDefinitions variables;

  @Before
  public void before() {
    settings = new HashMap<>();
    settings.put(ScyllaDbSinkConnectorConfig.KEYSPACE_CONFIG, "scylladb");
    session = mock(ScyllaDbSession.class);
    converter = mock(RecordToBoundStatementConverter.class);
    statement = mock(BoundStatement.class, RETURNS_SELF);
    variables = mock(ColumnDefinitions.class);
    PreparedStatement prepared = mock(PreparedStatement.class);
    when(prepared.getVariableDefinitions()).thenReturn(variables);
    when(statement.getPreparedStatement()).thenReturn(prepared);
    RecordToBoundStatementConverter.State state = new RecordToBoundStatementConverter.State(statement);
    state.parameters = 1;
    when(converter.convert(any(), any(), anyString())).thenReturn(state);
    when(session.insert(anyString(), anyString(), any())).thenReturn(converter);
    when(session.delete(anyString(), anyString())).thenReturn(converter);
    when(session.tableExists(anyString(), anyString())).thenReturn(true);
  }

  ScyllaDbSinkTaskHelper helper() {
    return new ScyllaDbSinkTaskHelper(new ScyllaDbSinkConnectorConfig(settings), session);
  }

  static Struct key(long id) {
    return new Struct(KEY_SCHEMA).put("id", id);
  }

  static SinkRecord write(String topic, long id) {
    Struct value = new Struct(VALUE_SCHEMA).put("id", id).put("name", "n").put("time", 100);
    return new SinkRecord(topic, 0, KEY_SCHEMA, key(id), VALUE_SCHEMA, value, 1L, 1000L, null);
  }

  static SinkRecord flagged(String topic, long id, String op) {
    Struct value = new Struct(FLAGGED_SCHEMA).put("op", op).put("time", 100);
    return new SinkRecord(topic, 0, KEY_SCHEMA, key(id), FLAGGED_SCHEMA, value, 3L, 1000L, null);
  }

  static SinkRecord write(String topic, long id, int time) {
    Struct value = new Struct(VALUE_SCHEMA).put("id", id).put("name", "n").put("time", time);
    return new SinkRecord(topic, 0, KEY_SCHEMA, key(id), VALUE_SCHEMA, value, 1L, 1000L, null);
  }

  // A record of an older value schema, in which name was a number.
  static SinkRecord intName(String topic, long id, int time) {
    Schema schema = SchemaBuilder.struct().name("value")
        .field("id", Schema.INT64_SCHEMA)
        .field("name", Schema.INT32_SCHEMA)
        .field("time", Schema.INT32_SCHEMA)
        .build();
    Struct value = new Struct(schema).put("id", id).put("name", 7).put("time", time);
    return new SinkRecord(topic, 0, KEY_SCHEMA, key(id), schema, value, 1L, 1000L, null);
  }

  static SinkRecord tombstone(String topic, long id) {
    return new SinkRecord(topic, 0, KEY_SCHEMA, key(id), null, null, 2L, 1000L, null);
  }

  @Test
  public void bindsTheSameTimestampKeyForWritesAndDeletes() {
    settings.put("topic.a.b-c.ks1.t1.deletesEnabled", "true");
    settings.put("topic.a.b-c.codec.timestamp", "CQL_TIMESTAMP");
    settings.put("topic.a.b-c.codec.timeZone", "Asia/Kolkata");
    PreparedStatement prepared = statement.getPreparedStatement();
    when(prepared.bind()).thenReturn(statement);
    ColumnDefinition id = mock(ColumnDefinition.class);
    when(id.getType()).thenReturn(DataTypes.TIMESTAMP);
    when(variables.get(0)).thenReturn(id);
    when(variables.contains("id")).thenReturn(true);
    RecordToBoundStatementConverter shared = new RecordToBoundStatementConverter(prepared);
    when(session.insert(eq("ks1"), eq("t1"), any())).thenReturn(shared);
    when(session.delete("ks1", "t1")).thenReturn(shared);
    ScyllaDbSinkTaskHelper helper = helper();
    Map<String, String> key = Collections.singletonMap("id", "2024-01-01 12:00");

    helper.getBoundStatementForRecord(new SinkRecord(TOPIC, 0, null, key, null, key, 1L, 1000L, null));
    helper.getBoundStatementForRecord(new SinkRecord(TOPIC, 0, null, key, null, null, 2L, 2000L, null));

    verify(statement, times(2)).setInstant("id", Instant.parse("2024-01-01T06:30:00Z"));
  }

  @Test
  public void shouldApplyPerTopicSettingsToDottedTopic() {
    settings.put("topic.a.b-c.ks1.t1.consistencyLevel", "LOCAL_ONE");
    SinkRecord record = write(TOPIC, 1L);

    helper().getBoundStatementForRecord(record);

    verify(session).createOrAlterTable(eq("ks1"), eq("t1"), eq(record), any(TopicConfigs.class));
    verify(session).insert(eq("ks1"), eq("t1"), any(TopicConfigs.class));
    verify(statement).setConsistencyLevel(DefaultConsistencyLevel.LOCAL_ONE);
  }

  @Test
  public void shouldWriteToSanitizedTopicTableWithoutPerTopicSettings() {
    SinkRecord record = write(TOPIC, 1L);

    helper().getBoundStatementForRecord(record);

    verify(session).insert("scylladb", "a_b_c", null);
    verify(statement).setQueryTimestamp(1000L * 1000);
  }

  @Test
  public void shouldAcceptSettingsWrittenWithSanitizedTopic() {
    settings.put("topic.a_b_c.ks1.t1.consistencyLevel", "LOCAL_ONE");

    helper().getBoundStatementForRecord(write(TOPIC, 1L));

    verify(session).insert(eq("ks1"), eq("t1"), any(TopicConfigs.class));
    verify(statement).setConsistencyLevel(DefaultConsistencyLevel.LOCAL_ONE);
  }

  @Test
  public void shouldDeleteFromPerTopicTable() {
    settings.put("topic.a.b-c.ks1.t1.deletesEnabled", "true");

    helper().getBoundStatementForRecord(tombstone(TOPIC, 1L));

    verify(session).tableExists("ks1", "t1");
    verify(session).delete("ks1", "t1");
  }

  @Test
  public void shouldTakeDeleteTimestampFromKeyField() {
    settings.put(ScyllaDbSinkConnectorConfig.DELETES_ENABLE_CONFIG, "true");
    settings.put(ScyllaDbSinkConnectorConfig.TIMESTAMP_FIELD_CONFIG, "key.id");
    settings.put(ScyllaDbSinkConnectorConfig.TIMESTAMP_UNIT_CONFIG, "MILLISECONDS");

    helper().getBoundStatementForRecord(tombstone(TOPIC, 42L));

    verify(session).delete("scylladb", "a_b_c");
    verify(statement).setQueryTimestamp(42_000L);
  }

  @Test
  public void shouldTakeWriteTimestampFromPerTopicField() {
    settings.put("topic.a.b-c.ks1.t1.timestampField", "value.time");
    settings.put("topic.a.b-c.ks1.t1.timestampUnit", "SECONDS");

    helper().getBoundStatementForRecord(write(TOPIC, 1L));

    verify(statement).setQueryTimestamp(100_000_000L);
  }

  @Test
  public void shouldUseKafkaOffsetForTombstonesAtConnectorLevel() {
    settings.put(ScyllaDbSinkConnectorConfig.DELETES_ENABLE_CONFIG, "true");
    settings.put(ScyllaDbSinkConnectorConfig.TIMESTAMP_FIELD_CONFIG, "kafka.offset");

    helper().getBoundStatementForRecord(tombstone(TOPIC, 42L));

    verify(statement).setQueryTimestamp(2L);
  }

  @Test
  public void shouldUseKafkaOffsetAtTopicLevelOverConnectorTimestampField() {
    settings.put(ScyllaDbSinkConnectorConfig.TIMESTAMP_FIELD_CONFIG, "value.time");
    settings.put("topic.a.b-c.ks1.t1.timestampField", "kafka.offset");

    helper().getBoundStatementForRecord(write(TOPIC, 1L));

    verify(statement).setQueryTimestamp(1L);
  }

  @Test(expected = DataException.class)
  public void shouldFailTombstoneWhenTimestampFieldIsInValue() {
    settings.put(ScyllaDbSinkConnectorConfig.DELETES_ENABLE_CONFIG, "true");
    settings.put(ScyllaDbSinkConnectorConfig.TIMESTAMP_FIELD_CONFIG, "value.time");

    helper().getBoundStatementForRecord(tombstone(TOPIC, 1L));
  }

  @Test
  public void shouldDeleteDespiteValueMappedTtl() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "id=key.id, name=value.name, __ttl=value.time");
    settings.put("topic.a.b-c.ks1.t1.deletesEnabled", "true");

    helper().getBoundStatementForRecord(tombstone(TOPIC, 1L));

    verify(session).delete("ks1", "t1");
  }

  @Test
  public void shouldCompleteValueMappingAfterLeadingTombstone() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "userid=key.id, username=value.name");
    settings.put("topic.a.b-c.ks1.t1.deletesEnabled", "true");
    ScyllaDbSinkTaskHelper helper = helper();

    helper.getBoundStatementForRecord(tombstone(TOPIC, 1L));
    SinkRecord record = write(TOPIC, 2L);
    helper.getBoundStatementForRecord(record);

    ArgumentCaptor<TopicConfigs> topicConfigs = ArgumentCaptor.forClass(TopicConfigs.class);
    verify(session).createOrAlterTable(eq("ks1"), eq("t1"), eq(record), topicConfigs.capture());
    assertEquals(Schema.STRING_SCHEMA,
        topicConfigs.getValue().getTableColumnMap().get("name").getKafkaRecordField().schema());
  }

  @Test
  public void shouldSkipDeleteFromMissingTable() {
    settings.put("topic.a.b-c.ks1.t1.deletesEnabled", "true");
    when(session.tableExists("ks1", "t1")).thenReturn(false);

    assertNull(helper().getBoundStatementForRecord(tombstone(TOPIC, 1L)));
    verify(session, never()).delete(anyString(), anyString());
  }

  @Test
  public void shouldNotBorrowSettingsOfListedSanitizedTopic() {
    settings.put("topics", "a.b-c,a_b_c");
    settings.put("topic.a_b_c.ks1.t1.consistencyLevel", "LOCAL_ONE");

    helper().getBoundStatementForRecord(write(TOPIC, 1L));

    verify(session).insert("scylladb", "a_b_c", null);
  }

  @Test
  public void shouldNotBorrowSanitizedSettingsUnderTopicsRegex() {
    settings.put("topics.regex", "a.*");
    settings.put("topic.a_b_c.ks1.t1.consistencyLevel", "LOCAL_ONE");
    ScyllaDbSinkTaskHelper helper = helper();

    helper.getBoundStatementForRecord(write(TOPIC, 1L));
    helper.getBoundStatementForRecord(write("a_b_c", 2L));

    verify(session).insert("scylladb", "a_b_c", null);
    verify(session).insert(eq("ks1"), eq("t1"), any(TopicConfigs.class));
  }

  @Test
  public void shouldFailDeleteBindingNoKeyColumnAsDataException() {
    settings.put("topic.a.b-c.ks1.t1.deletesEnabled", "true");
    RecordToBoundStatementConverter.State empty = new RecordToBoundStatementConverter.State(statement);
    when(converter.convert(any(), any(), anyString())).thenReturn(empty);

    assertThrows(DataException.class, () -> helper().getBoundStatementForRecord(tombstone(TOPIC, 1L)));
  }

  @Test
  public void shouldFailDeleteLeavingPrimaryKeyColumnUnboundAsDataException() {
    settings.put("topic.a.b-c.ks1.t1.deletesEnabled", "true");
    // The prepared delete has markers for userid and region; the key binds only userid.
    ColumnDefinition region = mock(ColumnDefinition.class);
    when(region.getName()).thenReturn(CqlIdentifier.fromInternal("region"));
    when(variables.size()).thenReturn(2);
    when(variables.get(1)).thenReturn(region);
    when(statement.isSet(0)).thenReturn(true);

    DataException ex = assertThrows(DataException.class,
        () -> helper().getBoundStatementForRecord(tombstone(TOPIC, 1L)));
    assertTrue(ex.getMessage(), ex.getMessage().contains("[region]"));
  }

  @Test
  public void shouldTakeLegacyTimestampMappingInMicroseconds() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "id=key.id, name=value.name, __timestamp=value.id");

    helper().getBoundStatementForRecord(write(TOPIC, 42L));

    verify(statement).setQueryTimestamp(42L);
  }

  @Test
  public void shouldUseKafkaTimestampForLegacyMappingOnTombstone() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "id=key.id, name=value.name, __timestamp=value.id");
    settings.put("topic.a.b-c.ks1.t1.deletesEnabled", "true");
    ScyllaDbSinkTaskHelper helper = helper();

    // The write resolves the mapping, so the tombstone reaches the legacy fallback.
    helper.getBoundStatementForRecord(write(TOPIC, 42L));
    helper.getBoundStatementForRecord(tombstone(TOPIC, 42L));

    verify(statement).setQueryTimestamp(42L);
    verify(statement).setQueryTimestamp(1000L * 1000);
  }

  @Test
  public void shouldPreferTimestampFieldOverLegacyMapping() {
    settings.put(ScyllaDbSinkConnectorConfig.TIMESTAMP_FIELD_CONFIG, "value.id");
    settings.put(ScyllaDbSinkConnectorConfig.TIMESTAMP_UNIT_CONFIG, "MILLISECONDS");
    settings.put("topic.a.b-c.ks1.t1.mapping", "id=key.id, name=value.name, __timestamp=value.id");

    helper().getBoundStatementForRecord(write(TOPIC, 42L));

    verify(statement).setQueryTimestamp(42_000L);
  }

  @Test
  public void shouldNotAlterTableWhenTimestampFieldIsMissing() {
    settings.put(ScyllaDbSinkConnectorConfig.TIMESTAMP_FIELD_CONFIG, "value.lut");

    assertThrows(DataException.class, () -> helper().getBoundStatementForRecord(write(TOPIC, 1L)));

    verify(session, never()).createOrAlterTable(anyString(), anyString(), any(), any());
  }

  @Test
  public void shouldSkipTombstoneWithoutKafkaTimestampForMissingTable() {
    when(session.tableExists(anyString(), anyString())).thenReturn(false);
    SinkRecord tombstone = new SinkRecord("plain", 0, KEY_SCHEMA, key(1L), null, null, 2L, null,
            TimestampType.NO_TIMESTAMP_TYPE);

    assertNull(helper().getBoundStatementForRecord(tombstone));
    verify(session, never()).delete(anyString(), anyString());
  }

  @Test
  public void shouldSkipLeadingTombstoneWithLegacyTimestampMappingForMissingTable() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "id=key.id, name=value.name, __timestamp=value.id");
    when(session.tableExists(anyString(), anyString())).thenReturn(false);
    SinkRecord tombstone = new SinkRecord(TOPIC, 0, KEY_SCHEMA, key(1L), null, null, 2L, null,
            TimestampType.NO_TIMESTAMP_TYPE);

    // The tombstone maps the legacy timestamp, whose fallback needs the Kafka timestamp it lacks.
    assertNull(helper().getBoundStatementForRecord(tombstone));
    verify(session, never()).delete(anyString(), anyString());
  }

  void flagDeletes() {
    settings.put(ScyllaDbSinkConnectorConfig.DELETES_FIELD_CONFIG, "value.op");
    settings.put(ScyllaDbSinkConnectorConfig.DELETES_VALUES_CONFIG, "delete");
  }

  @Test
  public void shouldDeleteRecordFlaggedInValue() {
    flagDeletes();

    helper().getBoundStatementForRecord(flagged(TOPIC, 1L, "delete"));

    verify(session).delete("scylladb", "a_b_c");
    verify(converter).convert(any(), any(), eq(ScyllaDbConstants.DELETE_OPERATION));
    verify(session, never()).insert(anyString(), anyString(), any());
    verify(session, never()).createOrAlterTable(anyString(), anyString(), any(), any());
  }

  @Test
  public void shouldWriteRecordWithOtherFlagValue() {
    flagDeletes();

    helper().getBoundStatementForRecord(flagged(TOPIC, 1L, "write"));

    verify(session).insert("scylladb", "a_b_c", null);
    verify(session, never()).delete(anyString(), anyString());
  }

  @Test
  public void shouldWriteRecordWithoutFlagField() {
    flagDeletes();

    helper().getBoundStatementForRecord(write(TOPIC, 1L));

    verify(session).insert("scylladb", "a_b_c", null);
  }

  @Test(expected = DataException.class)
  public void shouldFailFlaggedDeleteWhenDeletesAreDisabled() {
    flagDeletes();
    settings.put(ScyllaDbSinkConnectorConfig.DELETES_ENABLE_CONFIG, "false");

    helper().getBoundStatementForRecord(flagged(TOPIC, 1L, "delete"));
  }

  @Test
  public void shouldSkipFlaggedDeleteFromMissingTable() {
    flagDeletes();
    // The flagged value lacks it, so reading it before the table check would fail the record.
    settings.put(ScyllaDbSinkConnectorConfig.TIMESTAMP_FIELD_CONFIG, "value.name");
    when(session.tableExists("scylladb", "a_b_c")).thenReturn(false);

    assertNull(helper().getBoundStatementForRecord(flagged(TOPIC, 1L, "delete")));
    verify(session, never()).delete(anyString(), anyString());
  }

  @Test
  public void shouldTakeFlaggedDeleteTimestampFromValueField() {
    flagDeletes();
    settings.put(ScyllaDbSinkConnectorConfig.TIMESTAMP_FIELD_CONFIG, "value.time");
    settings.put(ScyllaDbSinkConnectorConfig.TIMESTAMP_UNIT_CONFIG, "SECONDS");

    helper().getBoundStatementForRecord(flagged(TOPIC, 1L, "delete"));

    verify(session).delete("scylladb", "a_b_c");
    verify(statement).setQueryTimestamp(100_000_000L);
  }

  @Test
  public void shouldCompleteValueMappingAfterLeadingFlaggedDelete() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "userid=key.id, username=value.name, __ttl=value.time");
    settings.put("topic.a.b-c.ks1.t1.deletesField", "value.op");
    settings.put("topic.a.b-c.ks1.t1.deletesValues", "delete");
    ScyllaDbSinkTaskHelper helper = helper();

    helper.getBoundStatementForRecord(flagged(TOPIC, 1L, "delete"));
    SinkRecord record = write(TOPIC, 2L);
    helper.getBoundStatementForRecord(record);

    verify(session).delete("ks1", "t1");
    ArgumentCaptor<TopicConfigs> topicConfigs = ArgumentCaptor.forClass(TopicConfigs.class);
    verify(session).createOrAlterTable(eq("ks1"), eq("t1"), eq(record), topicConfigs.capture());
    assertEquals(Schema.STRING_SCHEMA,
        topicConfigs.getValue().getTableColumnMap().get("name").getKafkaRecordField().schema());
  }

  @Test
  public void shouldTakeLeadingFlaggedDeleteTimestampFromLegacyMapping() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "userid=key.id, username=value.name, __timestamp=value.time");
    settings.put("topic.a.b-c.ks1.t1.deletesEnabled", "true");
    settings.put("topic.a.b-c.ks1.t1.deletesField", "value.op");
    settings.put("topic.a.b-c.ks1.t1.deletesValues", "delete");

    helper().getBoundStatementForRecord(flagged(TOPIC, 1L, "delete"));

    verify(session).delete("ks1", "t1");
    // The mapped field, in microseconds, not the Kafka record timestamp.
    verify(statement).setQueryTimestamp(100L);
  }

  @Test
  public void shouldNotReadMappedTtlFromFlaggedDelete() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "userid=key.id, username=value.name, __ttl=value.time");
    settings.put("topic.a.b-c.ks1.t1.deletesField", "value.op");
    settings.put("topic.a.b-c.ks1.t1.deletesValues", "delete");
    ScyllaDbSinkTaskHelper helper = helper();
    Schema opOnly = SchemaBuilder.struct().name("op").field("op", Schema.STRING_SCHEMA).build();
    SinkRecord delete = new SinkRecord(TOPIC, 0, KEY_SCHEMA, key(1L), opOnly,
        new Struct(opOnly).put("op", "delete"), 3L, 1000L, null);

    helper.getBoundStatementForRecord(write(TOPIC, 1L));
    helper.getBoundStatementForRecord(delete);

    verify(session).delete("ks1", "t1");
  }

  @Test
  public void shouldDeleteRowOfRecordThatHasAlreadyExpired() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "id=key.id, name=value.name, __expiration=value.time");
    settings.put("topic.a.b-c.ks1.t1.expirationUnit", "SECONDS");

    helper().getBoundStatementForRecord(write(TOPIC, 1L));

    verify(session).delete("ks1", "t1");
    verify(session, never()).createOrAlterTable(anyString(), anyString(), any(), any());
    verify(session, never()).insert(anyString(), anyString(), any());
    // At the record's own write timestamp, so a newer version already written survives.
    verify(statement).setQueryTimestamp(1000L * 1000);
  }

  @Test
  public void shouldDeleteRowOfRecordThatHasAlreadyExpiredWhenDeletesAreDisabled() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "id=key.id, name=value.name, __expiration=value.time");
    settings.put("topic.a.b-c.ks1.t1.expirationUnit", "SECONDS");
    settings.put("topic.a.b-c.ks1.t1.deletesEnabled", "false");

    helper().getBoundStatementForRecord(write(TOPIC, 1L));

    verify(session).delete("ks1", "t1");
  }

  @Test
  public void shouldFailExpiredFlaggedDeleteWhenDeletesAreDisabled() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "id=key.id, name=value.name, __expiration=value.time");
    settings.put("topic.a.b-c.ks1.t1.expirationUnit", "SECONDS");
    settings.put("topic.a.b-c.ks1.t1.deletesField", "value.op");
    settings.put("topic.a.b-c.ks1.t1.deletesValues", "delete");
    settings.put("topic.a.b-c.ks1.t1.deletesEnabled", "false");

    // A delete whatever its expiry, so deletesEnabled decides, not behaviorOnExpired.
    DataException e = assertThrows(DataException.class,
        () -> helper().getBoundStatementForRecord(flagged(TOPIC, 1L, "delete")));
    assertTrue(e.getMessage(), e.getMessage().contains("deletesEnabled"));
    verify(session, never()).delete(anyString(), anyString());
  }

  @Test
  public void shouldNameBehaviorOnExpiredWhenKeyOfExpiredRecordLacksThePrimaryKey() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "id=value.id, name=value.name, __expiration=value.time");
    settings.put("topic.a.b-c.ks1.t1.expirationUnit", "SECONDS");
    RecordToBoundStatementConverter.State empty = new RecordToBoundStatementConverter.State(statement);
    when(converter.convert(any(), any(), anyString())).thenReturn(empty);

    DataException ex = assertThrows(DataException.class, () -> helper().getBoundStatementForRecord(write(TOPIC, 1L)));
    assertTrue(ex.getMessage(), ex.getMessage().contains("behaviorOnExpired=SKIP"));
  }

  @Test
  public void shouldNameBehaviorOnExpiredWhenKeyOfExpiredRecordLeavesPrimaryKeyColumnUnbound() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "id=key.id, name=value.name, __expiration=value.time");
    settings.put("topic.a.b-c.ks1.t1.expirationUnit", "SECONDS");
    // The prepared delete has markers for id and region; the key binds only id.
    ColumnDefinition region = mock(ColumnDefinition.class);
    when(region.getName()).thenReturn(CqlIdentifier.fromInternal("region"));
    when(variables.size()).thenReturn(2);
    when(variables.get(1)).thenReturn(region);
    when(statement.isSet(0)).thenReturn(true);

    DataException ex = assertThrows(DataException.class, () -> helper().getBoundStatementForRecord(write(TOPIC, 1L)));
    assertTrue(ex.getMessage(), ex.getMessage().contains("[region]"));
    assertTrue(ex.getMessage(), ex.getMessage().contains("behaviorOnExpired=SKIP"));
  }

  @Test
  public void shouldSkipRecordThatHasAlreadyExpiredForMissingTable() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "id=key.id, name=value.name, __expiration=value.time");
    settings.put("topic.a.b-c.ks1.t1.expirationUnit", "SECONDS");
    when(session.tableExists(anyString(), anyString())).thenReturn(false);

    assertNull(helper().getBoundStatementForRecord(write(TOPIC, 1L)));

    verify(session, never()).delete(anyString(), anyString());
    verify(session, never()).createOrAlterTable(anyString(), anyString(), any(), any());
  }

  @Test
  public void shouldSkipRecordThatHasAlreadyExpiredWhenSetToSkip() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "id=key.id, name=value.name, __expiration=value.time");
    settings.put("topic.a.b-c.ks1.t1.expirationUnit", "SECONDS");
    settings.put("topic.a.b-c.ks1.t1.behaviorOnExpired", "SKIP");

    assertNull(helper().getBoundStatementForRecord(write(TOPIC, 1L)));

    verify(session, never()).createOrAlterTable(anyString(), anyString(), any(), any());
    verify(session, never()).insert(anyString(), anyString(), any());
    verify(session, never()).delete(anyString(), anyString());
  }

  @Test
  public void shouldFailRecordThatHasAlreadyExpiredWhenSetToFail() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "id=key.id, name=value.name, __expiration=value.time");
    settings.put("topic.a.b-c.ks1.t1.expirationUnit", "SECONDS");
    settings.put("topic.a.b-c.ks1.t1.behaviorOnExpired", "FAIL");
    ScyllaDbSinkTaskHelper helper = helper();

    DataException e = assertThrows(DataException.class, () -> helper.getBoundStatementForRecord(write(TOPIC, 1L)));
    assertTrue(e.getMessage(), e.getMessage().contains("expired"));
  }

  @Test
  public void shouldTakeColumnTypesFromLiveRecordAfterSkippedExpiredRecord() {
    assertColumnTypesFromLiveRecordAfterExpiredRecord("SKIP");
    verify(session, never()).delete(anyString(), anyString());
  }

  @Test
  public void shouldTakeColumnTypesFromLiveRecordAfterDeletedExpiredRecord() {
    assertColumnTypesFromLiveRecordAfterExpiredRecord("DELETE");
    verify(session).delete("ks1", "t1");
  }

  // Only a record written as an insert completes the mapping: the expired one is skipped or deleted, so its
  // types must not reach the table the connector creates.
  private void assertColumnTypesFromLiveRecordAfterExpiredRecord(String behaviorOnExpired) {
    settings.put("topic.a.b-c.ks1.t1.mapping", "id=key.id, name=value.name, __expiration=value.time");
    settings.put("topic.a.b-c.ks1.t1.expirationUnit", "SECONDS");
    settings.put("topic.a.b-c.ks1.t1.behaviorOnExpired", behaviorOnExpired);
    ScyllaDbSinkTaskHelper helper = helper();
    final int expiresAt = (int) (System.currentTimeMillis() / 1000) + 3600;

    helper.getBoundStatementForRecord(intName(TOPIC, 1L, 100));
    SinkRecord live = write(TOPIC, 2L, expiresAt);
    helper.getBoundStatementForRecord(live);

    ArgumentCaptor<TopicConfigs> topicConfigs = ArgumentCaptor.forClass(TopicConfigs.class);
    verify(session).createOrAlterTable(eq("ks1"), eq("t1"), eq(live), topicConfigs.capture());
    String create = ddl(null, live, topicConfigs.getValue());
    assertTrue(create, create.contains("name text"));
    // The mapped columns only: the expiry field is not a column.
    assertFalse(create, create.contains("time"));
    // A table with the key only gets the column added.
    TableMetadata.Table keyOnly = mock(TableMetadata.Table.class);
    when(keyOnly.primaryKey()).thenReturn(Collections.singletonList(mock(TableMetadata.Column.class)));
    String add = ddl(keyOnly, live, topicConfigs.getValue());
    assertTrue(add, add.endsWith("ADD name text"));
  }

  // The statement the schema builder executes for the record against the given table, or a missing one.
  private String ddl(TableMetadata.Table table, SinkRecord record, TopicConfigs topicConfigs) {
    ScyllaDbSession ddlSession = mock(ScyllaDbSession.class);
    when(ddlSession.tableMetadata("ks1", "t1")).thenReturn(table);
    new ScyllaDbSchemaBuilder(ddlSession, new ScyllaDbSinkConnectorConfig(settings))
        .build("ks1", "t1", record, topicConfigs);
    ArgumentCaptor<Statement> ddl = ArgumentCaptor.forClass(Statement.class);
    verify(ddlSession).executeStatement(ddl.capture());
    return ((SimpleStatement) ddl.getValue()).getQuery();
  }

  @Test
  public void shouldTakeColumnTypesFromNextRecordWhenTheFirstFails() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "id=key.id, name=value.name");
    ScyllaDbSinkTaskHelper helper = helper();
    // As when the first record's table cannot be created, for a field type no column can hold.
    SinkRecord failing = intName(TOPIC, 1L, 100);
    doThrow(new DataException("unsupported")).when(session)
        .createOrAlterTable(eq("ks1"), eq("t1"), eq(failing), any());

    assertThrows(DataException.class, () -> helper.getBoundStatementForRecord(failing));
    SinkRecord next = write(TOPIC, 2L);
    helper.getBoundStatementForRecord(next);

    ArgumentCaptor<TopicConfigs> topicConfigs = ArgumentCaptor.forClass(TopicConfigs.class);
    verify(session).createOrAlterTable(eq("ks1"), eq("t1"), eq(next), topicConfigs.capture());
    String create = ddl(null, next, topicConfigs.getValue());
    assertTrue(create, create.contains("name text"));
  }

  @Test
  public void shouldKeepColumnTypesWhenALaterRecordFails() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "id=key.id, name=value.name");
    ScyllaDbSinkTaskHelper helper = helper();
    helper.getBoundStatementForRecord(write(TOPIC, 1L));
    SinkRecord failing = intName(TOPIC, 2L, 100);
    doThrow(new DataException("unsupported")).when(session)
        .createOrAlterTable(eq("ks1"), eq("t1"), eq(failing), any());

    assertThrows(DataException.class, () -> helper.getBoundStatementForRecord(failing));
    // The first insert decided the types, so a failing record later must not reopen them.
    SinkRecord next = intName(TOPIC, 3L, 100);
    helper.getBoundStatementForRecord(next);

    ArgumentCaptor<TopicConfigs> topicConfigs = ArgumentCaptor.forClass(TopicConfigs.class);
    verify(session).createOrAlterTable(eq("ks1"), eq("t1"), eq(next), topicConfigs.capture());
    String create = ddl(null, next, topicConfigs.getValue());
    assertTrue(create, create.contains("name text"));
  }

  @Test
  public void shouldNotKeepHeaderColumnOfSkippedExpiredRecord() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "id=key.id, name=value.name, src=header.src, __expiration=value.time");
    settings.put("topic.a.b-c.ks1.t1.expirationUnit", "SECONDS");
    settings.put("topic.a.b-c.ks1.t1.behaviorOnExpired", "SKIP");
    ScyllaDbSinkTaskHelper helper = helper();
    SinkRecord expired = write(TOPIC, 1L, 100);
    expired.headers().addInt("src", 1);

    helper.getBoundStatementForRecord(expired);
    // A header is mapped only when the record carries it, so the next record must not inherit it.
    SinkRecord live = write(TOPIC, 2L, (int) (System.currentTimeMillis() / 1000) + 3600);
    helper.getBoundStatementForRecord(live);

    ArgumentCaptor<TopicConfigs> topicConfigs = ArgumentCaptor.forClass(TopicConfigs.class);
    verify(session).createOrAlterTable(eq("ks1"), eq("t1"), eq(live), topicConfigs.capture());
    assertEquals(Collections.singleton("name"), topicConfigs.getValue().getTableColumnMap().keySet());
  }

  @Test
  public void shouldFailExpiredRecordMissingAMappedField() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "id=key.id, name=value.name, __expiration=value.time");
    settings.put("topic.a.b-c.ks1.t1.expirationUnit", "SECONDS");
    settings.put("topic.a.b-c.ks1.t1.behaviorOnExpired", "SKIP");
    Schema noName = SchemaBuilder.struct().name("value").field("time", Schema.INT32_SCHEMA).build();
    SinkRecord expired = new SinkRecord(TOPIC, 0, KEY_SCHEMA, key(1L), noName,
        new Struct(noName).put("time", 100), 1L, 1000L, null);

    // Until a record is written as an insert, the mapping is resolved before the expiry decides, so a
    // skipped record is still checked against it.
    DataException e = assertThrows(DataException.class, () -> helper().getBoundStatementForRecord(expired));
    assertTrue(e.getMessage(), e.getMessage().contains("name"));
  }

  @Test
  public void shouldDeleteExpiredRecordByRenamedKeyBeforeAnyWrite() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "userid=key.id, name=value.name, __expiration=value.time");
    settings.put("topic.a.b-c.ks1.t1.expirationUnit", "SECONDS");
    // A real delete converter, prepared with a marker for the primary key column userid only.
    PreparedStatement prepared = statement.getPreparedStatement();
    when(prepared.bind()).thenReturn(statement);
    when(variables.contains("userid")).thenReturn(true);
    when(session.delete("ks1", "t1")).thenReturn(new RecordToBoundStatementConverter(prepared));
    ScyllaDbSinkTaskHelper helper = helper();

    // The expired record leaves the mapping incomplete, and its delete must still bind the renamed key.
    helper.getBoundStatementForRecord(write(TOPIC, 1L, 100));
    verify(statement).setLong("userid", 1L);
    verify(statement, never()).setLong(eq("id"), anyLong());

    SinkRecord live = write(TOPIC, 2L, (int) (System.currentTimeMillis() / 1000) + 3600);
    helper.getBoundStatementForRecord(live);
    ArgumentCaptor<TopicConfigs> topicConfigs = ArgumentCaptor.forClass(TopicConfigs.class);
    verify(session).createOrAlterTable(eq("ks1"), eq("t1"), eq(live), topicConfigs.capture());
    assertEquals("userid", topicConfigs.getValue().getTablePartitionKeyMap().get("id").getScyllaColumnName());
  }

  @Test
  public void shouldBindTtlOfEachRecord() {
    settings.put("topic.a.b-c.ks1.t1.mapping", "id=key.id, name=value.name, __expiration=value.time");
    settings.put("topic.a.b-c.ks1.t1.expirationUnit", "SECONDS");
    // id and name, then the anonymous TTL marker.
    when(variables.size()).thenReturn(3);
    ScyllaDbSinkTaskHelper helper = helper();
    final int expiresAt = (int) (System.currentTimeMillis() / 1000) + 3600;

    helper.getBoundStatementForRecord(write(TOPIC, 1L, expiresAt));
    // A record that never expires must not keep the TTL of the one before.
    helper.getBoundStatementForRecord(write(TOPIC, 2L, 0));

    ArgumentCaptor<Integer> ttl = ArgumentCaptor.forClass(Integer.class);
    verify(statement, times(2)).setInt(eq(2), ttl.capture());
    assertEquals(3600, ttl.getAllValues().get(0), 1);
    assertEquals(Integer.valueOf(0), ttl.getAllValues().get(1));
  }
}
