package io.connect.scylladb;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.ResolverStyle;
import java.time.temporal.ChronoField;
import java.time.temporal.TemporalAccessor;
import java.time.temporal.TemporalQueries;
import java.util.IllformedLocaleException;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.errors.DataException;

/** Parses string values for CQL timestamp columns independently of the topic's table mapping. */
final class TopicTimestampCodec {
  static final Pattern SETTING = Pattern.compile("topic\\.([a-zA-Z0-9._-]+)\\.codec\\.(locale|timeZone|timestamp)");
  private static final Pattern COMPACT_OFFSET = Pattern.compile("([+-]\\d{2})(\\d{2})$");

  private static final DateTimeFormatter CQL_TIMESTAMP = new DateTimeFormatterBuilder()
          .parseCaseInsensitive()
          .append(DateTimeFormatter.ISO_LOCAL_DATE)
          .optionalStart().appendLiteral('T').append(DateTimeFormatter.ISO_LOCAL_TIME).optionalEnd()
          .optionalStart().appendOffsetId().optionalEnd()
          .toFormatter(Locale.ROOT).withResolverStyle(ResolverStyle.STRICT);

  private final DateTimeFormatter formatter;
  private final boolean cql;

  TopicTimestampCodec(String topic, Map<?, ?> settings) {
    String prefix = "topic." + topic + ".codec.";
    String name = prefix + "locale";
    try {
      Locale locale = new Locale.Builder().setLanguageTag(setting(settings, name, "en_US").replace('_', '-')).build();
      name = prefix + "timeZone";
      ZoneId zone = ZoneId.of(setting(settings, name, "UTC"));
      name = prefix + "timestamp";
      String pattern = setting(settings, name, "CQL_TIMESTAMP");
      cql = "CQL_TIMESTAMP".equals(pattern);
      // Strict resolution rejects impossible dates. Supply the era for patterns using yyyy.
      formatter = (cql ? CQL_TIMESTAMP : new DateTimeFormatterBuilder()
              .appendPattern(pattern).parseDefaulting(ChronoField.ERA, 1)
              .toFormatter(locale).withResolverStyle(ResolverStyle.STRICT)).withZone(zone);
    } catch (IllformedLocaleException | DateTimeException | IllegalArgumentException e) {
      throw new ConfigException(name, settings.get(name), e.getMessage());
    }
  }

  private static String setting(Map<?, ?> settings, String name, String fallback) {
    if (!settings.containsKey(name)) {
      return fallback;
    }
    Object value = settings.get(name);
    if (!(value instanceof String) || ((String) value).trim().isEmpty()) {
      throw new ConfigException(name, value, "Expected a non-empty string");
    }
    return (String) value;
  }

  Instant parse(String field, String value) {
    try {
      if (cql) {
        value = COMPACT_OFFSET.matcher(value.replace(' ', 'T')).replaceFirst("$1:$2");
      }
      TemporalAccessor parsed = formatter.parse(value);
      if (parsed.isSupported(ChronoField.INSTANT_SECONDS)) {
        return Instant.ofEpochMilli(Instant.from(parsed).toEpochMilli());
      }
      // A date without a time can still carry an explicit offset.
      ZoneId offset = parsed.query(TemporalQueries.offset());
      Instant instant = LocalDate.from(parsed).atStartOfDay(offset != null ? offset : ZoneId.from(parsed)).toInstant();
      return Instant.ofEpochMilli(instant.toEpochMilli());
    } catch (DateTimeException | ArithmeticException e) {
      throw new DataException("Field '" + field + "' cannot be converted to a CQL timestamp", e);
    }
  }
}
