// HTTP SQL shim for the reference stack (Apache Spark + Iceberg Java).
//
// One long-lived Spark driver accepts the same request and response shapes as
// the catalog's `POST /v1/sql` route, so the reference workflows can run the
// same scenarios against Spark SQL with the Iceberg runtime and a REST
// catalog such as Apache Polaris. Each request runs in a fresh Spark session
// that registers the requested Iceberg REST catalog, selects the namespace,
// inlines `$n` parameters as SQL literals, and encodes typed results.
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import org.apache.spark.SparkThrowable;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.BinaryType;
import org.apache.spark.sql.types.BooleanType;
import org.apache.spark.sql.types.ByteType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DateType;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.sql.types.DoubleType;
import org.apache.spark.sql.types.FloatType;
import org.apache.spark.sql.types.IntegerType;
import org.apache.spark.sql.types.LongType;
import org.apache.spark.sql.types.MapType;
import org.apache.spark.sql.types.ShortType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.types.TimestampNTZType;
import org.apache.spark.sql.types.TimestampType;
import scala.jdk.javaapi.CollectionConverters;

// stack.mjs copies this file to SparkSqlShim.java before compiling it.
public class SparkSqlShim {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final JsonNodeFactory NODES = JsonNodeFactory.instance;
  private static final int MAX_ROWS = 250_000;
  private static SparkSession base;

  public static void main(String[] args) throws Exception {
    int port = Integer.parseInt(args[0]);
    int cores = args.length > 1 ? Integer.parseInt(args[1]) : 8;
    base = SparkSession.builder()
        .master("local[" + cores + "]")
        .appName("iceberg-reference-shim")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.datetime.java8API.enabled", "true")
        .config("spark.sql.ansi.enabled", "true")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions."
                + "IcebergSparkSessionExtensions")
        .getOrCreate();
    HttpServer server = HttpServer.create(
        new InetSocketAddress("127.0.0.1", port), 128);
    server.createContext("/health", exchange -> {
      ObjectNode body = NODES.objectNode();
      body.put("status", "UP");
      body.put("spark", base.version());
      send(exchange, 200, body, false);
    });
    server.createContext("/sql", SparkSqlShim::handle);
    // Spark adds --jars to the main thread's class loader; request threads
    // need it to load the Iceberg catalog plugin.
    ClassLoader loader = Thread.currentThread().getContextClassLoader();
    server.setExecutor(Executors.newFixedThreadPool(24, task -> {
      Thread thread = new Thread(task, "reference-sql");
      thread.setContextClassLoader(loader);
      thread.setDaemon(true);
      return thread;
    }));
    server.start();
    System.out.println("SHIM_READY " + port);
  }

  private static void handle(HttpExchange exchange) {
    boolean ndjson = exchange.getRequestHeaders()
        .getOrDefault("Accept", List.of()).stream()
        .anyMatch(value -> value.contains("application/x-ndjson"));
    int status = 200;
    ObjectNode body;
    try {
      JsonNode request = JSON.readTree(exchange.getRequestBody());
      SparkSession session = base.newSession();
      // Row conversion reads SQL confs (java8API, time zone) from the
      // thread's active session.
      SparkSession.setActiveSession(session);
      configure(session, request);
      // Setup statements share the session, e.g. a changelog temp view.
      for (JsonNode statement : request.path("setup")) {
        session.sql(inlineParameters(
            statement.asText(), request.path("parameters")));
      }
      String sql = inlineParameters(
          request.path("query").asText(), request.path("parameters"));
      Dataset<Row> frame = session.sql(sql);
      List<Row> rows = frame.limit(MAX_ROWS + 1).collectAsList();
      if (rows.size() > MAX_ROWS) {
        throw new IllegalStateException("Result exceeds shim row limit");
      }
      body = result(frame.schema(), rows);
    } catch (Throwable error) {
      status = statusFor(error);
      body = errorBody(error);
    } finally {
      SparkSession.clearActiveSession();
    }
    send(exchange, status, body, ndjson);
  }

  private static void configure(SparkSession session, JsonNode request) {
    String catalog = request.path("catalog").asText("");
    Iterator<Map.Entry<String, JsonNode>> confs =
        request.path("catalogConf").fields();
    if (!catalog.isEmpty()) {
      session.conf().set(
          "spark.sql.catalog." + catalog,
          "org.apache.iceberg.spark.SparkCatalog");
      while (confs.hasNext()) {
        Map.Entry<String, JsonNode> entry = confs.next();
        session.conf().set(
            "spark.sql.catalog." + catalog + "." + entry.getKey(),
            entry.getValue().asText());
      }
    }
    session.conf().set("spark.sql.datetime.java8API.enabled", "true");
    session.conf().set("spark.sql.session.timeZone", "UTC");
    Iterator<Map.Entry<String, JsonNode>> sparkConfs =
        request.path("sparkConf").fields();
    while (sparkConfs.hasNext()) {
      Map.Entry<String, JsonNode> entry = sparkConfs.next();
      session.conf().set(entry.getKey(), entry.getValue().asText());
    }
    if (catalog.isEmpty()) {
      return;
    }
    StringBuilder namespace = new StringBuilder(quote(catalog));
    for (JsonNode part : request.path("namespace")) {
      namespace.append('.').append(quote(part.asText()));
    }
    try {
      session.sql("USE " + namespace);
    } catch (RuntimeException missingNamespace) {
      session.sql("USE " + quote(catalog));
    }
  }

  private static String quote(String identifier) {
    return "`" + identifier.replace("`", "``") + "`";
  }

  /** Replaces `$n` outside quotes and comments with SQL literal text. */
  static String inlineParameters(String sql, JsonNode parameters) {
    StringBuilder out = new StringBuilder(sql.length() + 16);
    int index = 0;
    while (index < sql.length()) {
      char current = sql.charAt(index);
      char next = index + 1 < sql.length() ? sql.charAt(index + 1) : 0;
      if (current == '\'' || current == '"' || current == '`') {
        int end = skipQuoted(sql, index, current);
        out.append(sql, index, end);
        index = end;
      } else if (current == '-' && next == '-') {
        int end = sql.indexOf('\n', index);
        end = end < 0 ? sql.length() : end;
        out.append(sql, index, end);
        index = end;
      } else if (current == '/' && next == '*') {
        int end = sql.indexOf("*/", index + 2);
        end = end < 0 ? sql.length() : end + 2;
        out.append(sql, index, end);
        index = end;
      } else if (current == '$' && Character.isDigit(next)) {
        int end = index + 1;
        while (end < sql.length() && Character.isDigit(sql.charAt(end))) {
          end += 1;
        }
        int position = Integer.parseInt(sql.substring(index + 1, end));
        if (position < 1 || position > parameters.size()) {
          throw new IllegalArgumentException(
              "Missing SQL parameter $" + position);
        }
        out.append(literal(parameters.get(position - 1)));
        index = end;
      } else {
        out.append(current);
        index += 1;
      }
    }
    return out.toString();
  }

  private static int skipQuoted(String sql, int start, char quote) {
    int index = start + 1;
    while (index < sql.length()) {
      char current = sql.charAt(index);
      if (current == '\\' && quote != '`') {
        index += 2;
      } else if (current == quote) {
        if (index + 1 < sql.length() && sql.charAt(index + 1) == quote) {
          index += 2;
        } else {
          return index + 1;
        }
      } else {
        index += 1;
      }
    }
    return sql.length();
  }

  private static String stringLiteral(String text) {
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'";
  }

  private static String literal(JsonNode value) {
    if (value == null || value.isNull()) {
      return "NULL";
    }
    if (value.isBoolean()) {
      return value.booleanValue() ? "TRUE" : "FALSE";
    }
    if (value.isIntegralNumber()) {
      return value.bigIntegerValue().toString();
    }
    if (value.isNumber()) {
      return doubleLiteral(value.doubleValue());
    }
    if (value.isTextual()) {
      return stringLiteral(value.textValue());
    }
    String text = value.path("value").asText();
    switch (value.path("$type").asText()) {
      case "bigint":
        return new BigInteger(text).toString();
      case "decimal":
        return new BigDecimal(text).toPlainString() + "BD";
      case "date":
        return "DATE " + stringLiteral(LocalDate.parse(text).toString());
      case "timestamp":
        return value.path("withTimeZone").asBoolean(true)
            ? "TIMESTAMP_LTZ " + stringLiteral(instant(text).toString())
            : "TIMESTAMP_NTZ " + stringLiteral(
                LocalDateTime.parse(text).toString());
      case "double":
        return doubleLiteral(Double.parseDouble(text));
      case "binary":
        String encoded = value.has("base64")
            ? value.path("base64").asText() : text;
        StringBuilder hex = new StringBuilder("X'");
        for (byte item : Base64.getDecoder().decode(encoded)) {
          hex.append(String.format("%02X", item));
        }
        return hex.append('\'').toString();
      default:
        throw new IllegalArgumentException(
            "Unsupported reference parameter: " + value);
    }
  }

  private static Instant instant(String text) {
    if (text.endsWith("Z") || text.matches(".*[+-]\\d\\d:\\d\\d$")) {
      return OffsetDateTime.parse(text).toInstant();
    }
    return LocalDateTime.parse(text).toInstant(ZoneOffset.UTC);
  }

  private static String doubleLiteral(double number) {
    if (Double.isNaN(number)) {
      return "CAST('NaN' AS DOUBLE)";
    }
    if (Double.isInfinite(number)) {
      return number > 0
          ? "CAST('Infinity' AS DOUBLE)"
          : "CAST('-Infinity' AS DOUBLE)";
    }
    if (number == 0 && 1 / number < 0) {
      return "CAST('-0.0' AS DOUBLE)";
    }
    return "CAST(" + stringLiteral(Double.toString(number)) + " AS DOUBLE)";
  }

  private static ObjectNode result(StructType schema, List<Row> rows) {
    ObjectNode body = NODES.objectNode();
    ArrayNode columns = body.putArray("columns");
    for (StructField field : schema.fields()) {
      ObjectNode column = columns.addObject();
      column.put("name", field.name());
      column.put("type", field.dataType().simpleString());
      column.put("nullable", field.nullable());
    }
    ArrayNode values = body.putArray("rows");
    for (Row row : rows) {
      ArrayNode encoded = values.addArray();
      for (int index = 0; index < schema.fields().length; index += 1) {
        encoded.add(encode(row.get(index), schema.fields()[index].dataType()));
      }
    }
    body.put("rowCount", rows.size());
    return body;
  }

  private static ObjectNode tagged(String type, String value) {
    ObjectNode node = NODES.objectNode();
    node.put("$type", type);
    node.put("value", value);
    return node;
  }

  @SuppressWarnings("unchecked")
  private static JsonNode encode(Object value, DataType type) {
    if (value == null) {
      return NODES.nullNode();
    }
    if (type instanceof LongType) {
      return tagged("bigint", value.toString());
    }
    if (type instanceof IntegerType || type instanceof ShortType
        || type instanceof ByteType) {
      return NODES.numberNode(((Number) value).intValue());
    }
    if (type instanceof DecimalType) {
      return tagged("decimal", ((BigDecimal) value).toPlainString());
    }
    if (type instanceof DoubleType || type instanceof FloatType) {
      double number = ((Number) value).doubleValue();
      if (Double.isNaN(number)) {
        return tagged("double", "NaN");
      }
      if (Double.isInfinite(number)) {
        return tagged("double", number > 0 ? "Infinity" : "-Infinity");
      }
      if (number == 0 && 1 / number < 0) {
        return tagged("double", "-0");
      }
      return NODES.numberNode(number);
    }
    if (type instanceof BooleanType) {
      return NODES.booleanNode((Boolean) value);
    }
    if (type instanceof DateType) {
      LocalDate date = value instanceof java.sql.Date legacy
          ? legacy.toLocalDate() : (LocalDate) value;
      return tagged("date", date.toString());
    }
    if (type instanceof TimestampType) {
      Instant instant = value instanceof java.sql.Timestamp legacy
          ? legacy.toInstant() : (Instant) value;
      ObjectNode node = tagged(
          "timestamp",
          wallClock(instant.atOffset(ZoneOffset.UTC).toLocalDateTime()));
      node.put("withTimeZone", true);
      return node;
    }
    if (type instanceof TimestampNTZType) {
      ObjectNode node = tagged(
          "timestamp", wallClock((LocalDateTime) value));
      node.put("withTimeZone", false);
      return node;
    }
    if (type instanceof BinaryType) {
      // Same shape as the catalog's SQL codec.
      ObjectNode node = NODES.objectNode();
      node.put("$type", "binary");
      node.put("base64", Base64.getEncoder().encodeToString((byte[]) value));
      return node;
    }
    if (type instanceof ArrayType arrayType) {
      ObjectNode node = NODES.objectNode();
      node.put("kind", "list");
      ArrayNode elements = node.putArray("elements");
      for (Object item : CollectionConverters.asJava(
          (scala.collection.Seq<Object>) value)) {
        elements.add(encode(item, arrayType.elementType()));
      }
      return node;
    }
    if (type instanceof MapType mapType) {
      ObjectNode node = NODES.objectNode();
      node.put("$type", "map");
      ArrayNode entries = node.putArray("entries");
      Map<Object, Object> map = CollectionConverters.asJava(
          (scala.collection.Map<Object, Object>) value);
      for (Map.Entry<Object, Object> entry : map.entrySet()) {
        ArrayNode pair = entries.addArray();
        pair.add(encode(entry.getKey(), mapType.keyType()));
        pair.add(encode(entry.getValue(), mapType.valueType()));
      }
      return node;
    }
    if (type instanceof StructType structType) {
      Row row = (Row) value;
      ObjectNode node = NODES.objectNode();
      node.put("kind", "struct");
      ObjectNode fields = node.putObject("fields");
      StructField[] structFields = structType.fields();
      for (int index = 0; index < structFields.length; index += 1) {
        fields.set(
            structFields[index].name(),
            encode(row.get(index), structFields[index].dataType()));
      }
      return node;
    }
    return NODES.textNode(value.toString());
  }

  private static String wallClock(LocalDateTime value) {
    String text = value.withNano(0).toString();
    if (value.getSecond() == 0 && text.length() == 16) {
      text += ":00";
    }
    int micros = value.getNano() / 1_000;
    if (micros == 0) {
      return text;
    }
    String fraction = String.format("%06d", micros).replaceAll("0+$", "");
    return text + "." + fraction;
  }

  private static String condition(Throwable error) {
    for (Throwable item = error; item != null; item = item.getCause()) {
      if (item instanceof SparkThrowable sparkError
          && sparkError.getCondition() != null) {
        return sparkError.getCondition();
      }
    }
    return null;
  }

  private static Throwable icebergCause(Throwable error) {
    for (Throwable item = error; item != null; item = item.getCause()) {
      if (item.getClass().getName().startsWith("org.apache.iceberg.")) {
        return item;
      }
    }
    return null;
  }

  private static int statusFor(Throwable error) {
    Throwable iceberg = icebergCause(error);
    if (iceberg != null) {
      String name = iceberg.getClass().getSimpleName();
      if (name.contains("CommitFailed") || name.contains("AlreadyExists")) {
        return 409;
      }
      if (name.startsWith("NoSuch")) {
        return 404;
      }
      if (name.contains("Forbidden")) {
        return 403;
      }
      if (name.contains("NotAuthorized")) {
        return 401;
      }
      if (name.contains("Validation") || name.contains("BadRequest")) {
        return 400;
      }
    }
    String condition = condition(error);
    if (condition != null) {
      if (condition.contains("NOT_FOUND")) {
        return 404;
      }
      if (condition.contains("ALREADY_EXISTS")) {
        return 409;
      }
      if (condition.startsWith("ARITHMETIC_OVERFLOW")
          || condition.startsWith("CAST_INVALID_INPUT")
          || condition.startsWith("CAST_OVERFLOW")
          || condition.startsWith("DIVIDE_BY_ZERO")
          || condition.startsWith("NUMERIC_VALUE_OUT_OF_RANGE")
          || condition.startsWith("INVALID_ARRAY_INDEX")) {
        return 422;
      }
      if (condition.startsWith("INTERNAL_ERROR")) {
        return 500;
      }
      return 400;
    }
    if (error instanceof IllegalArgumentException
        || error instanceof UnsupportedOperationException) {
      return 400;
    }
    return 500;
  }

  private static ObjectNode errorBody(Throwable error) {
    Throwable iceberg = icebergCause(error);
    Throwable root = error;
    while (root.getCause() != null && root.getCause() != root) {
      root = root.getCause();
    }
    ObjectNode body = NODES.objectNode();
    ObjectNode detail = body.putObject("error");
    String message = String.valueOf(error.getMessage());
    detail.put("message", message.length() > 2_000
        ? message.substring(0, 2_000) : message);
    detail.put("type", error.getClass().getName());
    detail.put("code", condition(error));
    detail.put("icebergType",
        iceberg == null ? null : iceberg.getClass().getName());
    detail.put("icebergMessage",
        iceberg == null ? null : String.valueOf(iceberg.getMessage()));
    detail.put("rootType", root.getClass().getName());
    return body;
  }

  private static void send(
      HttpExchange exchange, int status, ObjectNode body, boolean ndjson) {
    try (exchange) {
      byte[] bytes = ndjson ? frames(status, body) : JSON
          .writeValueAsString(body).getBytes(StandardCharsets.UTF_8);
      exchange.getResponseHeaders().set(
          "content-type",
          ndjson ? "application/x-ndjson; charset=utf-8"
              : "application/json");
      exchange.sendResponseHeaders(ndjson ? 200 : status, bytes.length);
      try (OutputStream out = exchange.getResponseBody()) {
        out.write(bytes);
      }
    } catch (IOException ignored) {
      // The client went away; nothing else to do.
    }
  }

  private static byte[] frames(int status, ObjectNode body)
      throws IOException {
    StringBuilder out = new StringBuilder();
    if (status != 200) {
      ObjectNode frame = NODES.objectNode();
      frame.put("type", "error");
      frame.set("error", body.path("error"));
      out.append(JSON.writeValueAsString(frame)).append('\n');
      return out.toString().getBytes(StandardCharsets.UTF_8);
    }
    ObjectNode columns = NODES.objectNode();
    columns.put("type", "columns");
    columns.set("columns", body.path("columns"));
    out.append(JSON.writeValueAsString(columns)).append('\n');
    for (JsonNode row : body.path("rows")) {
      ObjectNode frame = NODES.objectNode();
      frame.put("type", "row");
      frame.set("values", row);
      out.append(JSON.writeValueAsString(frame)).append('\n');
    }
    ObjectNode complete = NODES.objectNode();
    complete.put("type", "complete");
    complete.put("rowCount", body.path("rowCount").asInt());
    out.append(JSON.writeValueAsString(complete)).append('\n');
    return out.toString().getBytes(StandardCharsets.UTF_8);
  }
}
