package io.connect.scylladb;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.datastax.oss.driver.api.core.ConsistencyLevel;
import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.shaded.guava.common.base.Strings;
import com.datastax.oss.driver.shaded.guava.common.collect.ImmutableSet;
import io.connect.scylladb.utils.ListRecommender;
import io.connect.scylladb.utils.NullOrReadableFile;
import io.connect.scylladb.utils.VisibleIfEqual;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.sink.SinkTask;


import io.confluent.kafka.connect.utils.config.ConfigUtils;
import io.confluent.kafka.connect.utils.config.ValidEnum;
import io.confluent.kafka.connect.utils.config.ValidPort;
import io.connect.scylladb.topictotable.TopicConfigs;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Configuration class for {@link ScyllaDbSinkConnector}.
 */
public class ScyllaDbSinkConnectorConfig extends AbstractConfig {

  public final int port;
  public final String contactPoints;
  public final ConsistencyLevel consistencyLevel;
  public final boolean securityEnabled;
  public final String username;
  public final String password;
  public final String compression;
  public final boolean sslEnabled;
  public final boolean sslHostnameVerificationEnabled;
  public final boolean deletesEnabled;
  public final String keyspace;
  public final boolean keyspaceCreateEnabled;
  public final int keyspaceReplicationFactor;
  public final boolean offsetEnabledInScyllaDB;
  public final boolean tableManageEnabled;
  public final String tableCompressionAlgorithm;
  public final char[] trustStorePassword;
  public final File trustStorePath;
  public final char[] keyStorePassword;
  public final File keyStorePath;
  public final String offsetStorageTable;
  public final long statementTimeoutMs;
  public final String loadBalancingLocalDc;
  final Map<String, TopicTimestampCodec> timestampCodecs = new HashMap<>();
  public final Map<String, TopicConfigs> topicWiseConfigs;
  public final Integer ttl;
  public final BehaviorOnError behaviourOnError;
  public final List<String> cipherSuites;
  // Topics already warned about deprecated or ignored per-topic setting names, so each is logged once per task.
  final Set<String> topicSettingWarnings = ConcurrentHashMap.newKeySet();
  // Topics listed in the sink's 'topics' setting; empty when it subscribes with 'topics.regex'.
  final Set<String> listedTopics;
  // Whether the sink subscribes with 'topics.regex', so any name may be one of its topics.
  final boolean topicsByRegex;
  public final String timestampField;
  public final String timestampUnit;
  /** Write timestamp source for topics without per-topic overrides; null for the Kafka record timestamp. */
  public final WriteTimestamp writeTimestamp;
  public final int maxRetries;
  public final long retryBackoffMs;
  public final boolean requestCommitAfterEveryBatch;
  public final String deletesField;
  public final List<String> deletesValues;
  /** Marks records with a value as deletes, for topics without per-topic overrides; null when off. */
  public final DeleteFlag deleteFlag;

  // Both picks and parses the topic.<topic>.<keyspace>.<table>.<suffix> settings.
  static final List<String> TOPIC_SETTINGS = Collections.unmodifiableList(Stream.concat(
          Stream.of("mapping", "consistencyLevel", "ttlSeconds", "deletesEnabled", "timestampField",
                  "timestampUnit", "deletesField", "deletesValues"),
          RecordExpiry.SETTINGS.stream()).collect(Collectors.toList()));

  private static final Pattern TOPIC_KS_TABLE_SETTING_PATTERN =
          Pattern.compile("topic\\.([a-zA-Z0-9._-]+)\\.([^.]+|\"[\"]+\")\\.([^.]+|\"[\"]+\")\\.("
                  + String.join("|", TOPIC_SETTINGS) + ")$");

  private static final Logger log = LoggerFactory.getLogger(ScyllaDbSinkConnectorConfig.class);

  static final Set<String> CLIENT_COMPRESSION = ImmutableSet.of("none", "lz4", "snappy");

  static final Set<String> TABLE_COMPRESSORS = ImmutableSet.of("SnappyCompressor", "LZ4Compressor", "DeflateCompressor", "none");


  public ScyllaDbSinkConnectorConfig(Map<?, ?> originals) {
    super(config(), originals);
    this.port = getInt(PORT_CONFIG);
    this.contactPoints = getString(CONTACT_POINTS_CONFIG);
    this.consistencyLevel =
            ConfigUtils.getEnum(DefaultConsistencyLevel.class, this, CONSISTENCY_LEVEL_CONFIG);
    this.username = getString(USERNAME_CONFIG);
    this.password = getPassword(PASSWORD_CONFIG) == null ? null : getPassword(PASSWORD_CONFIG).value();
    this.securityEnabled = getBoolean(SECURITY_ENABLE_CONFIG);
    this.sslEnabled = getBoolean(SSL_ENABLED_CONFIG);
    this.sslHostnameVerificationEnabled = getBoolean(SSL_HOSTNAME_VERIFICATION_CONFIG);
    this.deletesEnabled = getBoolean(DELETES_ENABLE_CONFIG);

    this.keyspace = getString(KEYSPACE_CONFIG);
    this.ttl = getInt(TTL_CONFIG);

    final String trustStorePath = this.getString(SSL_TRUSTSTORE_PATH_CONFIG);
    this.trustStorePath = Strings.isNullOrEmpty(trustStorePath) ? null : new File(trustStorePath);
    this.trustStorePassword =
            getPassword(SSL_TRUSTSTORE_PASSWORD_CONFIG) == null ? null : getPassword(SSL_TRUSTSTORE_PASSWORD_CONFIG).value().toCharArray();

    final String keyStorePath = this.getString(SSL_KEYSTORE_PATH_CONFIG);
    this.keyStorePath = Strings.isNullOrEmpty(keyStorePath) ? null : new File(keyStorePath);
    this.keyStorePassword =
            getPassword(SSL_KEYSTORE_PASSWORD_CONFIG) == null ? null : getPassword(SSL_KEYSTORE_PASSWORD_CONFIG).value().toCharArray();

    this.cipherSuites = getList(SSL_CIPHER_SUITES_CONFIG);

    final String compression = getString(COMPRESSION_CONFIG);
    this.compression = compression;
    this.keyspaceCreateEnabled = getBoolean(KEYSPACE_CREATE_ENABLED_CONFIG);
    this.offsetEnabledInScyllaDB = getBoolean(ENABLE_OFFSET_STORAGE_TABLE);
    this.keyspaceReplicationFactor = getInt(KEYSPACE_REPLICATION_FACTOR_CONFIG);
    this.tableManageEnabled = getBoolean(TABLE_MANAGE_ENABLED_CONFIG);
    this.tableCompressionAlgorithm = getString(TABLE_CREATE_COMPRESSION_ALGORITHM_CONFIG);

    this.offsetStorageTable = getString(OFFSET_STORAGE_TABLE_CONF);
    this.statementTimeoutMs = getLong(EXECUTE_STATEMENT_TIMEOUT_MS_CONF);
    this.loadBalancingLocalDc = getString(LOAD_BALANCING_LOCAL_DC_CONFIG);
    this.behaviourOnError = BehaviorOnError.valueOf(getString(BEHAVIOR_ON_ERROR_CONFIG).toUpperCase());
    this.timestampField = getString(TIMESTAMP_FIELD_CONFIG);
    this.timestampUnit = getString(TIMESTAMP_UNIT_CONFIG);
    this.writeTimestamp = Strings.isNullOrEmpty(timestampField) ? null : WriteTimestamp.of(timestampField, timestampUnit);
    this.maxRetries = getInt(MAX_RETRIES_CONFIG);
    this.retryBackoffMs = getLong(RETRY_BACKOFF_MS_CONFIG);
    this.requestCommitAfterEveryBatch = getBoolean(OFFSET_COMMIT_AFTER_EVERY_BATCH);
    this.deletesField = getString(DELETES_FIELD_CONFIG);
    this.deletesValues = getList(DELETES_VALUES_CONFIG);
    try {
      this.deleteFlag = Strings.isNullOrEmpty(deletesField) ? null : DeleteFlag.of(deletesField, deletesValues);
    } catch (ConfigException e) {
      throw new ConfigException(DELETES_VALUES_CONFIG, String.join(",", deletesValues), e.getMessage());
    }

    final Object topics = originals.get(SinkTask.TOPICS_CONFIG);
    this.listedTopics = topics == null ? Collections.emptySet()
            : Arrays.stream(topics.toString().split(",")).map(String::trim).collect(Collectors.toSet());
    final Object topicsRegex = originals.get(SinkTask.TOPICS_REGEX_CONFIG);
    this.topicsByRegex = topicsRegex != null && !topicsRegex.toString().trim().isEmpty();

    // Keyed by the topic name exactly as it appears in SinkRecord.topic().
    Map<String, Map<String, String>> topicWiseConfigsMap = new HashMap<>();
    // The full name of each per-topic setting, by topic and suffix, for error messages.
    Map<String, Map<String, String>> topicSettingNames = new HashMap<>();
    Map<String, String[]> topicTargets = new HashMap<>();
    // The consistencyLevel setting of each topic, as written, to name it in validation errors.
    Map<String, String> consistencyLevelSettings = new HashMap<>();
    for (final Map.Entry<String, String> entry : ((Map<String, String>) originals).entrySet()) {
      final String name2 = entry.getKey();
      Matcher codec = TopicTimestampCodec.SETTING.matcher(name2);
      if (codec.matches()) {
        String topic = codec.group(1);
        timestampCodecs.computeIfAbsent(topic, t -> new TopicTimestampCodec(t, originals));
        continue;
      }
      if (name2.startsWith("topic.") && hasTopicWiseConfigSuffix(name2)) {
        final Matcher m = this.matchTopicSetting(name2);
        if (entry.getValue() == null) {
          throw new ConfigException(name2, null, "A per-topic setting must have a value: remove it to use the default.");
        }
        final String topicName = m.group(1);
        final String[] target = {cqlName(name2, m.group(2)), cqlName(name2, m.group(3))};
        log.debug("Interpreting " + name2 + " as custom TopicWiseConfig for topic " + topicName);
        final String[] previousTarget = topicTargets.putIfAbsent(topicName, target);
        if (previousTarget != null && !sameTarget(previousTarget, target)) {
          throw new ConfigException(String.format(
                  "Topic '%s' is configured with two different targets: '%s.%s' and '%s.%s'. "
                          + "All topic.%s.<keyspace>.<table>.* settings must use the same keyspace and table.",
                  topicName, previousTarget[0], previousTarget[1], target[0], target[1], topicName));
        }
        final Map<String, String> topicMap = topicWiseConfigsMap.computeIfAbsent(topicName, t -> new HashMap());
        checkTimestampSetting(name2, m.group(4), entry.getValue());
        if ("mapping".equals(m.group(4))) {
          TopicConfigs.validateMapping(name2, entry.getValue());
        }
        topicMap.put(m.group(4), entry.getValue());
        if ("consistencyLevel".equals(m.group(4))) {
          consistencyLevelSettings.put(topicName, name2);
        }
        topicSettingNames.computeIfAbsent(topicName, t -> new HashMap<>()).put(m.group(4), name2);
      }
    }
    // Delete values with no field to test them against would be silently ignored.
    if (Strings.isNullOrEmpty(deletesField) && !deletesValues.isEmpty() && topicWiseConfigsMap.values().stream()
            .allMatch(topicSettings -> topicSettings.get("deletesField") == null
                    || topicSettings.get("deletesField").trim().isEmpty())) {
      throw new ConfigException(DELETES_VALUES_CONFIG, String.join(",", deletesValues),
              "No delete field is set: set " + DELETES_FIELD_CONFIG + " or a per-topic deletesField.");
    }
    topicWiseConfigs = new HashMap<>();
    for (Map.Entry<String, Map<String, String>> topicWiseConfig : topicWiseConfigsMap.entrySet()) {
      checkDeleteSettings(topicWiseConfig.getValue(), topicSettingNames.get(topicWiseConfig.getKey()));
      final String[] target = topicTargets.get(topicWiseConfig.getKey());
      final String consistencyLevelSetting = consistencyLevelSettings.get(topicWiseConfig.getKey());
      if (consistencyLevelSetting != null) {
        ensureNotSerial(consistencyLevelSetting, topicWiseConfig.getValue().get("consistencyLevel"));
      }
      TopicConfigs topicConfigs = new TopicConfigs(target[0], target[1], topicWiseConfig.getValue(), this,
              topicSettingNames.get(topicWiseConfig.getKey()));
      topicWiseConfigs.put(topicWiseConfig.getKey(), topicConfigs);
    }
  }

  public static final String PORT_CONFIG = "scylladb.port";
  private static final String PORT_DOC = "The port the ScyllaDB hosts are listening on. "
          + "Eg. When using a docker image, connect to the port it uses(use docker ps)";

  public static final String CONTACT_POINTS_CONFIG = "scylladb.contact.points";
  static final String CONTACT_POINTS_DOC = "The ScyllaDB hosts to connect to. "
          + "Scylla nodes use this list of hosts to find each other and learn "
          + "the topology of the ring. You must change this if you are running "
          + "multiple nodes. It's essential to put at least 2 hosts in case of "
          + "bigger cluster, since if first host is down, it will contact second "
          + "one and get the state of the cluster from it. Eg. When using the docker "
          + "image, connect to the host it uses. To connect to private Scylla nodes, "
          + "provide a JSON string having all internal private network address:port "
          + "mapped to an external network address:port as key value pairs. "
          + "Need to pass it as {\"private_host1:port1\",\"public_host1:port1\", "
          + "\"private_host2:port2\",\"public_host2:port2\", ...}"
          + "Eg. {\"10.0.24.69:9042\": \"sl-eu-lon-2-portal.3.dblayer.com:15227\", "
          + "\"10.0.24.71:9042\": \"sl-eu-lon-2-portal.2.dblayer.com:15229\", "
          + "\"10.0.24.70:9042\": \"sl-eu-lon-2-portal.1.dblayer.com:15228\"}";

  public static final String CONSISTENCY_LEVEL_CONFIG = "scylladb.consistency.level";
  private static final String CONSISTENCY_LEVEL_DOC = "The requested consistency level "
          + "to use when writing to ScyllaDB. The Consistency Level (CL) determines how "
          + "many replicas in a cluster that must acknowledge read or write operations "
          + "before it is considered successful. Valid values are ANY, ONE, TWO, THREE, "
          + "QUORUM, ALL, LOCAL_QUORUM, EACH_QUORUM, LOCAL_ONE. SERIAL and LOCAL_SERIAL apply only to "
          + "conditional updates, which the connector does not write.";

  public static final String SSL_ENABLED_CONFIG = "scylladb.ssl.enabled";
  private static final String SSL_ENABLED_DOC = "Flag to determine if SSL is enabled when connecting to ScyllaDB.";

  public static final String SECURITY_ENABLE_CONFIG = "scylladb.security.enabled";
  static final String SECURITY_ENABLE_DOC = "To enable security while loading "
          + "the sink connector and connecting to ScyllaDB.";

  public static final String DELETES_ENABLE_CONFIG = "scylladb.deletes.enabled";
  private static final String DELETES_ENABLE_DOC =
          "Flag to determine if the connector should process deletes.";

  public static final String USERNAME_CONFIG = "scylladb.username";
  private static final String USERNAME_DOC = "The username to connect to ScyllaDB with. "
          + "Set scylladb.security.enable = true to use this config.";

  public static final String PASSWORD_CONFIG = "scylladb.password";
  private static final String PASSWORD_DOC = "The password to connect to ScyllaDB with. "
          + "Set scylladb.security.enable = true to use this config.";

  public static final String KEYSPACE_CONFIG = "scylladb.keyspace";
  private static final String KEYSPACE_DOC = "The keyspace to write to. "
          + "This keyspace is like a database in the ScyllaDB cluster.";

  public static final String KEYSPACE_CREATE_ENABLED_CONFIG = "scylladb.keyspace.create.enabled";
  private static final String KEYSPACE_CREATE_ENABLED_DOC = "Flag to determine if the keyspace "
          + "should be created if it does not exist. **Note**: Error if a new keyspace has to "
          + "be created and the config is false.";

  public static final String KEYSPACE_REPLICATION_FACTOR_CONFIG = "scylladb.keyspace.replication.factor";
  private static final String KEYSPACE_REPLICATION_FACTOR_DOC = "The replication factor to use "
          + "if a keyspace is created by the connector. The Replication Factor (RF) is equivalent "
          + "to the number of nodes where data (rows and partitions) are replicated. Data is replicated to multiple (RF=N) nodes";

  public static final String COMPRESSION_CONFIG = "scylladb.compression";
  private static final String COMPRESSION_DOC = "Compression algorithm to use when communicating with ScyllaDB. "
          + "Valid Values are NONE, SNAPPY, LZ4.";

  public static final String TABLE_MANAGE_ENABLED_CONFIG = "scylladb.table.manage.enabled";
  private static final String SCHEMA_MANAGE_CREATE_DOC = "Flag to determine if the connector should manage the table.";

  public static final String TABLE_CREATE_COMPRESSION_ALGORITHM_CONFIG = "scylladb.table.create.compression.algorithm";
  private static final String TABLE_CREATE_COMPRESSION_ALGORITHM_DOC = "Compression algorithm to use when the table is created. "
      + "Valid Values are SnappyCompressor, LZ4Compressor, DeflateCompressor, none.";


  public static final String OFFSET_STORAGE_TABLE_CONF = "scylladb.offset.storage.table";
  private static final String OFFSET_STORAGE_TABLE_DOC = "The table within the ScyllaDB keyspace "
          + "to store the offsets that have been read from Kafka.";

  public static final String ENABLE_OFFSET_STORAGE_TABLE = "scylladb.offset.storage.table.enable";
  private static final Boolean ENABLE_OFFSET_STORAGE_TABLE_DEFAULT = true;
  private static final String ENABLE_OFFSET_STORAGE_TABLE_DOC = "If true, Kafka consumer offsets will "
          + "be stored in ScyllaDB table. If false, connector will skip writing offset information into "
          + "ScyllaDB.";

  public static final String EXECUTE_STATEMENT_TIMEOUT_MS_CONF = "scylladb.execute.timeout.ms";
  public static final Long EXECUTE_STATEMENT_TIMEOUT_MS_DEFAULT = 30000L;
  private static final String EXECUTE_STATEMENT_TIMEOUT_MS_DOC = "The timeout for executing a ScyllaDB statement.";

  public static final String SSL_TRUSTSTORE_PATH_CONFIG = "scylladb.ssl.truststore.path";
  private static final String SSL_TRUSTSTORE_PATH_DOC = "Path to the Java Truststore.";

  public static final String SSL_TRUSTSTORE_PASSWORD_CONFIG = "scylladb.ssl.truststore.password";
  private static final String SSL_TRUSTSTORE_PASSWORD_DOC = "Password to open the Java Truststore with.";

  public static final String SSL_KEYSTORE_PATH_CONFIG = "scylladb.ssl.keystore.path";
  private static final String SSL_KEYSTORE_PATH_DOC = "Path to the Java Keystore";

  public static final String SSL_KEYSTORE_PASSWORD_CONFIG = "scylladb.ssl.keystore.password";
  private static final String SSL_KEYSTORE_PASSWORD_DOC = "Password to open the Java Keystore with.";

  public static final String SSL_CIPHER_SUITES_CONFIG = "scylladb.ssl.cipherSuites";
  private static final String SSL_CIPHER_SUITES_DOC = "The cipher suites to enable. "
          + "Defaults to none, resulting in a ``minimal quality of service`` according to JDK documentation.";

  private static final String SSL_HOSTNAME_VERIFICATION_CONFIG = "scylladb.ssl.hostname.verification";

  private static final String SSL_HOSTNAME_VERIFICATION_DOC = "Whether or not to require validation that the hostname" +
      " of the server certificate's common name matches the hostname of the server being connected to.";
  public static final String TTL_CONFIG = "scylladb.ttl";
  /*If TTL value is not specified then skip setting ttl value while making insert query*/
  public static final Integer TTL_DEFAULT = null;
  private static final String TTL_DOC = "The retention period for the data in ScyllaDB. "
          + "After this interval elapses, ScyllaDB will remove these records. "
          + "If this configuration is not provided, the Sink Connector will perform "
          + "insert operations in ScyllaDB  without TTL setting.";

  public static final String LOAD_BALANCING_LOCAL_DC_CONFIG = "scylladb.loadbalancing.localdc";
  private static final String LOAD_BALANCING_LOCAL_DC_DEFAULT = "";
  private static final String LOAD_BALANCING_LOCAL_DC_DOC = "The case-sensitive Data Center name "
          + "local to the machine on which the connector is running. It is a recommended config if "
          + "we have more than one DC.";

  public static final String BEHAVIOR_ON_ERROR_CONFIG = "behavior.on.error";
  public static final String BEHAVIOR_ON_ERROR_DEFAULT = BehaviorOnError.FAIL.name();
  private static final String BEHAVIOR_ON_ERROR_DISPLAY = "Behavior On Error";
  private static final String BEHAVIOR_ON_ERROR_DOC = "How a record error, a record that ScyllaDB "
          + "rejects or that cannot be converted, is handled. Transient errors are retried and fatal "
          + "errors fail the task whatever this setting is. "
          + "Must be configured to one of the following:\n"
          + "``fail``\n"
          + "The task fails with ConnectException at the first record error. Records after one that "
          + "cannot be converted are not written, but records after one ScyllaDB rejects may be, as "
          + "writes run concurrently. No offsets are committed, so the batch is redelivered.\n"
          + "``ignore``\n"
          + "The record is skipped.\n"
          + "``log``\n"
          + "The error is logged and the record is skipped.\n"
          + "When the Connect worker provides an errant record reporter "
          + "(``errors.deadletterqueue.topic.name`` or ``errors.log.enable`` is set), failed records "
          + "are reported to it instead, ``errors.tolerance`` applies, and this setting is not used.";

  public static final String MAX_RETRIES_CONFIG = "scylladb.max.retries";
  public static final int MAX_RETRIES_DEFAULT = -1;
  private static final String MAX_RETRIES_DOC = "The number of times a batch is retried after "
          + "consecutive transient write failures, such as ScyllaDB being unreachable or a timeout, "
          + "before the task fails. 0 fails the task on the first one; -1 retries without limit.";

  public static final String RETRY_BACKOFF_MS_CONFIG = "scylladb.retry.backoff.ms";
  public static final long RETRY_BACKOFF_MS_DEFAULT = 3000L;
  private static final String RETRY_BACKOFF_MS_DOC = "The time to wait before retrying a batch after "
          + "a transient write failure. The worker never waits past its next offset commit "
          + "(``offset.flush.interval.ms``).";

  public static final String TIMESTAMP_FIELD_CONFIG = "scylladb.timestamp.field";
  private static final String TIMESTAMP_FIELD_DOC = "Record field to take the write timestamp "
          + "(CQL USING TIMESTAMP) from, for both writes and deletes: 'key.<field>', 'value.<field>' "
          + "or 'header.<name>'. Nested fields are separated by dots, e.g. 'value.metadata.updated_at'; "
          + "a header name may contain dots, and the longest matching name wins. "
          + "A record without the field fails. 'kafka.offset' uses the full partition offset as a logical "
          + "timestamp in microseconds, for both writes and tombstones; all events for a row must come "
          + "from one topic-partition. Use a new table: offsets cannot be mixed with epoch timestamps. "
          + "The destination must not use CDC or time-window compaction. "
          + "When empty, the Kafka record timestamp is used.";
  public static final String TIMESTAMP_UNIT_CONFIG = "scylladb.timestamp.unit";
  private static final String TIMESTAMP_UNIT_DEFAULT = "MICROSECONDS";
  private static final String TIMESTAMP_UNIT_DOC = "Unit of the integer in scylladb.timestamp.field, one of "
          + String.join(", ", WriteTimestamp.UNITS) + ". Timestamp-typed fields and kafka.offset ignore it.";

  public static final String DELETES_FIELD_CONFIG = "scylladb.deletes.field";
  private static final String DELETES_FIELD_DOC = "Record field that marks a record with a value as a "
          + "delete, for sources that send deletes as records with a payload rather than as tombstones: "
          + "'key.<field>', 'value.<field>' or 'header.<name>', with nested fields separated by dots, "
          + "e.g. 'value.metadata.op'. A record whose field holds one of scylladb.deletes.values deletes "
          + "its row by primary key, like a tombstone; a missing or null field means a write. "
          + "Requires scylladb.deletes.enabled. When empty, only tombstones are deletes.";
  public static final String DELETES_VALUES_CONFIG = "scylladb.deletes.values";
  private static final String DELETES_VALUES_DOC = "Values of scylladb.deletes.field that mark a delete, "
          + "compared as strings, e.g. 'delete' or 'true'. Required when scylladb.deletes.field is set.";

  public static final String OFFSET_COMMIT_AFTER_EVERY_BATCH = "scylladb.offset.commit.after.every.batch";
  public static final boolean OFFSET_COMMIT_AFTER_EVERY_BATCH_DEFAULT = false;
  private static final String OFFSET_COMMIT_AFTER_EVERY_BATCH_DOC = "Request a Kafka offset commit "
          + "after each successful batch of ScyllaDB writes, in addition to the worker's periodic commits "
          + "using offset.flush.interval.ms. Enabling this can reduce "
          + "replayed records after a restart, but increases offset writes to Kafka and, when enabled, ScyllaDB.";

  public static final String SCYLLADB_GROUP = "ScyllaDB";
  public static final String CONNECTION_GROUP = "Connection";
  public static final String SSL_GROUP = "SSL";
  public static final String KEYSPACE_GROUP = "Keyspace";
  public static final String TABLE_GROUP = "Table";
  public static final String WRITE_GROUP = "Write";

  public static ConfigDef config() {
    return new ConfigDef()
            .define(
                    CONTACT_POINTS_CONFIG,
                    ConfigDef.Type.STRING,
                    "localhost",
                    ConfigDef.Importance.HIGH,
                    CONTACT_POINTS_DOC,
                    CONNECTION_GROUP,
                    0,
                    ConfigDef.Width.SHORT,
                    "Contact Point(s)")
            .define(
                    PORT_CONFIG,
                    ConfigDef.Type.INT,
                    9042,
                    ValidPort.of(),
                    ConfigDef.Importance.MEDIUM,
                    PORT_DOC,
                    CONNECTION_GROUP,
                    1,
                    ConfigDef.Width.SHORT,
                    "Port")
            .define(
                    LOAD_BALANCING_LOCAL_DC_CONFIG,
                    ConfigDef.Type.STRING,
                    LOAD_BALANCING_LOCAL_DC_DEFAULT,
                    ConfigDef.Importance.HIGH,
                    LOAD_BALANCING_LOCAL_DC_DOC,
                    CONNECTION_GROUP,
                    2,
                    ConfigDef.Width.LONG,
                    "Load Balancing Local DC")
            .define(
                    SECURITY_ENABLE_CONFIG,
                    ConfigDef.Type.BOOLEAN,
                    false,
                    ConfigDef.Importance.HIGH,
                    SECURITY_ENABLE_DOC,
                    CONNECTION_GROUP,
                    2,
                    ConfigDef.Width.SHORT,
                    "Security Enabled?")
            .define(
                    USERNAME_CONFIG,
                    ConfigDef.Type.STRING,
                    null,
                    ConfigDef.Importance.HIGH,
                    USERNAME_DOC,
                    CONNECTION_GROUP,
                    3,
                    ConfigDef.Width.SHORT,
                    "Username",
                    Arrays.asList(PASSWORD_CONFIG, SECURITY_ENABLE_CONFIG))
            .define(
                    PASSWORD_CONFIG,
                    ConfigDef.Type.PASSWORD,
                    null,
                    ConfigDef.Importance.HIGH,
                    PASSWORD_DOC,
                    CONNECTION_GROUP,
                    4,
                    ConfigDef.Width.SHORT,
                    "Password",
                    Arrays.asList(USERNAME_CONFIG, SECURITY_ENABLE_CONFIG))
            .define(
                    COMPRESSION_CONFIG,
                    ConfigDef.Type.STRING,
                    "none",
                    ConfigDef.ValidString.in(CLIENT_COMPRESSION.toArray(new String[0])),
                    ConfigDef.Importance.LOW,
                    COMPRESSION_DOC,
                    CONNECTION_GROUP,
                    5,
                    ConfigDef.Width.SHORT,
                    "Compression",
                    new ListRecommender(Arrays.asList(CLIENT_COMPRESSION.toArray())))
            .define(
                    SSL_ENABLED_CONFIG,
                    ConfigDef.Type.BOOLEAN,
                    false,
                    ConfigDef.Importance.HIGH,
                    SSL_ENABLED_DOC,
                    CONNECTION_GROUP,
                    6,
                    ConfigDef.Width.SHORT,
                    "SSL Enabled?")
            .define(
                    SSL_TRUSTSTORE_PATH_CONFIG,
                    ConfigDef.Type.STRING,
                    null,
                    new NullOrReadableFile(),
                    ConfigDef.Importance.MEDIUM,
                    SSL_TRUSTSTORE_PATH_DOC,
                    SSL_GROUP,
                    1,
                    ConfigDef.Width.SHORT,
                    "SSL Truststore Path",
                    Collections.singletonList(SSL_ENABLED_CONFIG),
                    new VisibleIfEqual(SSL_ENABLED_CONFIG, true))
            .define(
                    SSL_TRUSTSTORE_PASSWORD_CONFIG,
                    ConfigDef.Type.PASSWORD,
                    null,
                    ConfigDef.Importance.MEDIUM,
                    SSL_TRUSTSTORE_PASSWORD_DOC,
                    SSL_GROUP,
                    2,
                    ConfigDef.Width.SHORT,
                    "SSL Truststore Password",
                    Collections.singletonList(SSL_ENABLED_CONFIG),
                    new VisibleIfEqual(SSL_ENABLED_CONFIG, true))
            .define(
                    SSL_KEYSTORE_PATH_CONFIG,
                    ConfigDef.Type.STRING,
                    null,
                    new NullOrReadableFile(),
                    ConfigDef.Importance.MEDIUM,
                    SSL_KEYSTORE_PATH_DOC,
                    SSL_GROUP,
                    3,
                    ConfigDef.Width.SHORT,
                    "SSL Keystore Path",
                    Collections.singletonList(SSL_ENABLED_CONFIG),
                    new VisibleIfEqual(SSL_ENABLED_CONFIG, true))
            .define(
                    SSL_KEYSTORE_PASSWORD_CONFIG,
                    ConfigDef.Type.PASSWORD,
                    null,
                    ConfigDef.Importance.MEDIUM,
                    SSL_KEYSTORE_PASSWORD_DOC,
                    SSL_GROUP,
                    4,
                    ConfigDef.Width.SHORT,
                    "SSL Keystore Password",
                    Collections.singletonList(SSL_ENABLED_CONFIG),
                    new VisibleIfEqual(SSL_ENABLED_CONFIG, true))
            .define(
                    SSL_CIPHER_SUITES_CONFIG,
                    ConfigDef.Type.LIST,
                    (Object) Collections.EMPTY_LIST,
                    ConfigDef.Importance.HIGH,
                    SSL_CIPHER_SUITES_DOC,
                    SSL_GROUP,
                    5,
                    ConfigDef.Width.LONG,
                    "The cipher suites to enable",
                    Collections.singletonList(SSL_ENABLED_CONFIG),
                    new VisibleIfEqual(SSL_ENABLED_CONFIG, true))
            .define(SSL_HOSTNAME_VERIFICATION_CONFIG,
                    ConfigDef.Type.BOOLEAN,
                    false,
                    ConfigDef.Importance.MEDIUM,
                    SSL_HOSTNAME_VERIFICATION_DOC,
                    SSL_GROUP,
                    6,
                    ConfigDef.Width.SHORT,
                    "Hostname verification?",
                    new VisibleIfEqual(SSL_ENABLED_CONFIG, true))
            .define(
                    CONSISTENCY_LEVEL_CONFIG,
                    ConfigDef.Type.STRING,
                    ConsistencyLevel.LOCAL_QUORUM.toString(),
                    ConfigDef.CompositeValidator.of(
                            ValidEnum.of(DefaultConsistencyLevel.class),
                            ScyllaDbSinkConnectorConfig::ensureNotSerial),
                    ConfigDef.Importance.HIGH,
                    CONSISTENCY_LEVEL_DOC,
                    WRITE_GROUP,
                    0,
                    ConfigDef.Width.SHORT,
                    "Consistency Level",
                    new ListRecommender(Arrays.stream(DefaultConsistencyLevel.values())
                            .filter(level -> !level.isSerial()).collect(Collectors.toList())))
            .define(
                    DELETES_ENABLE_CONFIG,
                    ConfigDef.Type.BOOLEAN,
                    true,
                    ConfigDef.Importance.HIGH,
                    DELETES_ENABLE_DOC,
                    WRITE_GROUP,
                    1,
                    ConfigDef.Width.SHORT,
                    "Perform Deletes")
            .define(
                    KEYSPACE_CONFIG,
                    ConfigDef.Type.STRING,
                    ConfigDef.Importance.HIGH,
                    KEYSPACE_DOC,
                    KEYSPACE_GROUP,
                    0,
                    ConfigDef.Width.SHORT,
                    "ScyllaDB Keyspace")
            .define(
                    KEYSPACE_CREATE_ENABLED_CONFIG,
                    ConfigDef.Type.BOOLEAN,
                    true,
                    ConfigDef.Importance.HIGH,
                    KEYSPACE_CREATE_ENABLED_DOC,
                    KEYSPACE_GROUP,
                    1,
                    ConfigDef.Width.SHORT,
                    "Create Keyspace")
            .define(
                    KEYSPACE_REPLICATION_FACTOR_CONFIG,
                    ConfigDef.Type.INT,
                    3,
                    ConfigDef.Range.atLeast(1),
                    ConfigDef.Importance.HIGH,
                    KEYSPACE_REPLICATION_FACTOR_DOC,
                    KEYSPACE_GROUP,
                    2,
                    ConfigDef.Width.SHORT,
                    "Keyspace replication factor",
                    Collections.singletonList(KEYSPACE_CREATE_ENABLED_CONFIG),
                    new VisibleIfEqual(KEYSPACE_CREATE_ENABLED_CONFIG, true))
            .define(
                    TABLE_MANAGE_ENABLED_CONFIG,
                    ConfigDef.Type.BOOLEAN,
                    true,
                    ConfigDef.Importance.HIGH,
                    SCHEMA_MANAGE_CREATE_DOC,
                    TABLE_GROUP,
                    0,
                    ConfigDef.Width.SHORT,
                    "Manage Table Schema(s)?")
            .define(
                    TABLE_CREATE_COMPRESSION_ALGORITHM_CONFIG,
                    ConfigDef.Type.STRING,
                    "none",
                    ConfigDef.ValidString.in(TABLE_COMPRESSORS.toArray(new String[0])),
                    ConfigDef.Importance.MEDIUM,
                    TABLE_CREATE_COMPRESSION_ALGORITHM_DOC,
                    TABLE_GROUP,
                    1,
                    ConfigDef.Width.SHORT,
                    "Table Compression",
                    Collections.singletonList(TABLE_MANAGE_ENABLED_CONFIG),
                    new VisibleIfEqual(TABLE_MANAGE_ENABLED_CONFIG, true, Arrays.asList(TABLE_COMPRESSORS.toArray())))
            .define(
                    OFFSET_STORAGE_TABLE_CONF,
                    ConfigDef.Type.STRING,
                    "kafka_connect_offsets",
                    ConfigDef.Importance.LOW,
                    OFFSET_STORAGE_TABLE_DOC,
                    TABLE_GROUP,
                    2,
                    ConfigDef.Width.SHORT,
                    "Offset storage table")
            .define(
                    EXECUTE_STATEMENT_TIMEOUT_MS_CONF,
                    ConfigDef.Type.LONG,
                    EXECUTE_STATEMENT_TIMEOUT_MS_DEFAULT,
                    ConfigDef.Range.atLeast(0),
                    ConfigDef.Importance.LOW,
                    EXECUTE_STATEMENT_TIMEOUT_MS_DOC,
                    WRITE_GROUP,
                    2,
                    ConfigDef.Width.SHORT,
                    "Execute statement timeout (in ms)")
            .define(
                    TTL_CONFIG,
                    ConfigDef.Type.INT,
                    TTL_DEFAULT,
                    ConfigDef.Importance.MEDIUM,
                    TTL_DOC,
                    WRITE_GROUP,
                    3,
                    ConfigDef.Width.SHORT,
                    "Time to live (in seconds)")
            .define(
                    MAX_RETRIES_CONFIG,
                    ConfigDef.Type.INT,
                    MAX_RETRIES_DEFAULT,
                    ConfigDef.Range.atLeast(-1),
                    ConfigDef.Importance.MEDIUM,
                    MAX_RETRIES_DOC,
                    WRITE_GROUP,
                    7,
                    ConfigDef.Width.SHORT,
                    "Max retries")
            .define(
                    RETRY_BACKOFF_MS_CONFIG,
                    ConfigDef.Type.LONG,
                    RETRY_BACKOFF_MS_DEFAULT,
                    ConfigDef.Range.atLeast(1),
                    ConfigDef.Importance.LOW,
                    RETRY_BACKOFF_MS_DOC,
                    WRITE_GROUP,
                    8,
                    ConfigDef.Width.SHORT,
                    "Retry backoff (in ms)")
            .define(
                    ENABLE_OFFSET_STORAGE_TABLE,
                    ConfigDef.Type.BOOLEAN,
                    ENABLE_OFFSET_STORAGE_TABLE_DEFAULT,
                    ConfigDef.Importance.MEDIUM,
                    ENABLE_OFFSET_STORAGE_TABLE_DOC,
                    WRITE_GROUP,
                    4,
                    ConfigDef.Width.SHORT,
                    "Enable offset stored in ScyllaDB")
            .define(
                    BEHAVIOR_ON_ERROR_CONFIG,
                    ConfigDef.Type.STRING,
                    BEHAVIOR_ON_ERROR_DEFAULT,
                    ConfigDef.ValidString.in(toStringArray(BehaviorOnError.values())),
                    ConfigDef.Importance.MEDIUM,
                    BEHAVIOR_ON_ERROR_DOC,
                    SCYLLADB_GROUP,
                    0,
                    ConfigDef.Width.NONE,
                    BEHAVIOR_ON_ERROR_DISPLAY,
                    new ListRecommender(Arrays.asList((Object[]) toStringArray(BehaviorOnError.values())))
            )
            // Write timestamp
            .define(
                    TIMESTAMP_FIELD_CONFIG,
                    ConfigDef.Type.STRING,
                    "",
                    (name, value) -> {
                      if (!Strings.isNullOrEmpty((String) value)) {
                        try {
                          WriteTimestamp.of((String) value, TIMESTAMP_UNIT_DEFAULT);
                        } catch (ConfigException e) {
                          throw new ConfigException(name, value, e.getMessage());
                        }
                      }
                    },
                    ConfigDef.Importance.MEDIUM,
                    TIMESTAMP_FIELD_DOC,
                    WRITE_GROUP,
                    5,
                    ConfigDef.Width.MEDIUM,
                    "Write timestamp field")
            .define(
                    TIMESTAMP_UNIT_CONFIG,
                    ConfigDef.Type.STRING,
                    TIMESTAMP_UNIT_DEFAULT,
                    ConfigDef.CaseInsensitiveValidString.in(WriteTimestamp.UNITS.toArray(new String[0])),
                    ConfigDef.Importance.LOW,
                    TIMESTAMP_UNIT_DOC,
                    WRITE_GROUP,
                    6,
                    ConfigDef.Width.SHORT,
                    "Write timestamp unit",
                    new ListRecommender(new ArrayList<>(WriteTimestamp.UNITS)))
            // Deletes flagged by a field
            .define(
                    DELETES_FIELD_CONFIG,
                    ConfigDef.Type.STRING,
                    "",
                    (name, value) -> {
                      if (!Strings.isNullOrEmpty((String) value)) {
                        try {
                          RecordField.parse((String) value, DeleteFlag.LABEL);
                        } catch (ConfigException e) {
                          throw new ConfigException(name, value, e.getMessage());
                        }
                      }
                    },
                    ConfigDef.Importance.MEDIUM,
                    DELETES_FIELD_DOC,
                    WRITE_GROUP,
                    9,
                    ConfigDef.Width.MEDIUM,
                    "Delete field")
            .define(
                    DELETES_VALUES_CONFIG,
                    ConfigDef.Type.LIST,
                    "",
                    new ConfigDef.NonNullValidator(),
                    ConfigDef.Importance.MEDIUM,
                    DELETES_VALUES_DOC,
                    WRITE_GROUP,
                    10,
                    ConfigDef.Width.MEDIUM,
                    "Delete field values")
            .define(
                    OFFSET_COMMIT_AFTER_EVERY_BATCH,
                    ConfigDef.Type.BOOLEAN,
                    OFFSET_COMMIT_AFTER_EVERY_BATCH_DEFAULT,
                    ConfigDef.Importance.MEDIUM,
                    OFFSET_COMMIT_AFTER_EVERY_BATCH_DOC,
                    WRITE_GROUP,
                    11,
                    ConfigDef.Width.SHORT,
                    "Request offset commit after each batch");
  }

  // ScyllaDB accepts SERIAL and LOCAL_SERIAL only for conditional updates, and rejects every write with them.
  private static void ensureNotSerial(String name, Object value) {
    if (value != null && (DefaultConsistencyLevel.SERIAL.name().equalsIgnoreCase(value.toString())
            || DefaultConsistencyLevel.LOCAL_SERIAL.name().equalsIgnoreCase(value.toString()))) {
      throw new ConfigException(name, value,
              "SERIAL and LOCAL_SERIAL apply only to conditional updates, which the connector does not write.");
    }
  }

  private Matcher matchTopicSetting(final String name) {
    final Matcher m = ScyllaDbSinkConnectorConfig.TOPIC_KS_TABLE_SETTING_PATTERN.matcher(name);
    if (m.matches()) {
      return m;
    }
    throw new IllegalArgumentException("The setting: " + name + " does not match topic.keyspace.table nor topic.codec regular expression pattern");
  }

  // Unquoted CQL names start with a letter and hold only letters, digits and '_', and are not a reserved keyword.
  // Quoted names must double each inner '"', which CqlIdentifier.fromCql does not check.
  private static String cqlName(String setting, String name) {
    if (name.length() >= 2 && name.startsWith("\"") && name.endsWith("\"")
            && name.substring(1, name.length() - 1).replace("\"\"", "").contains("\"")) {
      throw new ConfigException(setting, name,
              "Keyspace and table names must be valid CQL names. A '\"' inside a quoted name must be doubled.");
    }
    try {
      if (CqlIdentifier.fromCql(name).asInternal().isEmpty()) {
        throw new ConfigException(setting, name, "Keyspace and table names must not be empty.");
      }
      return name;
    } catch (IllegalArgumentException e) {
      throw new ConfigException(setting, name, "Keyspace and table names must be valid CQL names. " + e.getMessage());
    }
  }

  // Reports per-topic delete settings that cannot take effect under their own names.
  private void checkDeleteSettings(Map<String, String> topicSettings, Map<String, String> settingNames) {
    final String field = topicSettings.getOrDefault("deletesField", deletesField);
    final boolean ownValues = topicSettings.containsKey("deletesValues");
    if (Strings.isNullOrEmpty(field) || field.trim().isEmpty()) {
      if (ownValues) {
        throw new ConfigException(settingNames.get("deletesValues"), topicSettings.get("deletesValues"),
                "No delete field is set for this topic: set its deletesField or " + DELETES_FIELD_CONFIG + ".");
      }
      return;
    }
    if (topicSettings.containsKey("deletesField")) {
      try {
        RecordField.parse(field.trim(), DeleteFlag.LABEL);
      } catch (ConfigException e) {
        throw new ConfigException(settingNames.get("deletesField"), field, e.getMessage());
      }
    }
    final List<String> values = ownValues
            ? Arrays.asList(topicSettings.get("deletesValues").split(",")) : deletesValues;
    if (values.stream().allMatch(value -> value.trim().isEmpty())) {
      // With both inherited, the connector-level settings have already been rejected.
      final String setting = ownValues ? "deletesValues" : "deletesField";
      throw new ConfigException(settingNames.get(setting), topicSettings.get(setting),
              "No value marks a delete for this topic: set its deletesValues or " + DELETES_VALUES_CONFIG + ".");
    }
  }

  // Reports an invalid per-topic timestamp setting under its own name.
  private static void checkTimestampSetting(String setting, String suffix, String value) {
    try {
      if ("timestampUnit".equals(suffix)) {
        WriteTimestamp.parseUnit(value);
      } else if ("timestampField".equals(suffix) && value != null && !value.trim().isEmpty()) {
        WriteTimestamp.of(value, TIMESTAMP_UNIT_DEFAULT);
      }
    } catch (ConfigException e) {
      throw new ConfigException(setting, value, e.getMessage());
    }
  }

  // Unquoted CQL names are case-insensitive, so 'ks.T1' and 'ks.t1' name the same table.
  private static boolean sameTarget(String[] a, String[] b) {
    return CqlIdentifier.fromCql(a[0]).equals(CqlIdentifier.fromCql(b[0]))
            && CqlIdentifier.fromCql(a[1]).equals(CqlIdentifier.fromCql(b[1]));
  }

  private boolean hasTopicWiseConfigSuffix(final String name) {
    return TOPIC_SETTINGS.stream().anyMatch(suffix -> name.endsWith("." + suffix));
  }

  private static String[] toStringArray(Object[] arr){
    return Arrays.stream(arr).map(Object::toString).toArray(String[]::new);
  }

  /**
   * Enums for behavior on error.
   */
  public enum BehaviorOnError {
    IGNORE,
    LOG,
    FAIL
  }

  public boolean isOffsetEnabledInScyllaDb() {
    return getBoolean(ENABLE_OFFSET_STORAGE_TABLE);
  }

  public static void main(String[] args) {
    System.out.println(config().toEnrichedRst());
  }

}
