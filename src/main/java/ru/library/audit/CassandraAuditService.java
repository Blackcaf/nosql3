package ru.library.audit;

import com.datastax.oss.driver.api.core.ConsistencyLevel;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.PagingState;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Lazy;
import org.springframework.stereotype.Service;
import ru.library.config.AppProperties;
import ru.library.exception.CassandraUnavailableException;
import ru.library.exception.ValidationException;

@Service
@ConditionalOnProperty(prefix = "library.cassandra", name = "enabled", havingValue = "true")
public class CassandraAuditService {
  private static final Logger log = LoggerFactory.getLogger(CassandraAuditService.class);
  private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z][A-Za-z0-9_]*");
  private static final int MAX_HOURS_BACK = 24 * 14;

  private final CqlSession session;
  private final AppProperties props;
  private final AuditPageTokenCodec pageTokenCodec;
  private PreparedStatement insertByComponent;
  private PreparedStatement insertByEndpoint;
  private PreparedStatement insertByStatus;
  private PreparedStatement insertErrorByComponent;
  private PreparedStatement selectByComponent;
  private PreparedStatement selectByEndpoint;
  private PreparedStatement selectByStatus;
  private PreparedStatement selectErrorsByComponent;
  private PreparedStatement insertProbe;
  private PreparedStatement readProbe;
  private String keyspace;
  private String datacenter;

  public CassandraAuditService(@Lazy CqlSession session, ObjectMapper mapper, AppProperties props) {
    this.session = session;
    this.props = props;
    this.pageTokenCodec = new AuditPageTokenCodec(mapper);
  }

  private volatile boolean initialized;

  private synchronized void ensureInitialized() {
    if (initialized) {
      return;
    }
    keyspace = props.cassandra().keyspace();
    datacenter = props.cassandra().datacenter();
    if (keyspace == null || !IDENTIFIER.matcher(keyspace).matches()) {
      throw new ValidationException(
          "library.cassandra.keyspace должен содержать только [A-Za-z0-9_]");
    }
    if (datacenter == null || !IDENTIFIER.matcher(datacenter).matches()) {
      throw new ValidationException(
          "library.cassandra.datacenter должен содержать только [A-Za-z0-9_]");
    }
    if (props.cassandra().bucketHours() != 1) {
      throw new ValidationException("library.cassandra.bucket-hours должен быть равен 1");
    }
    try {
      createSchema();
      prepareStatements();
      initialized = true;
    } catch (RuntimeException exception) {
      throw new CassandraUnavailableException(
          "Cassandra недоступна: проверьте контактные точки и состояние кластера", exception);
    }
  }

  public void logRequest(
      String component,
      String endpoint,
      String method,
      String path,
      String username,
      int status,
      long durationMs,
      String error) {
    try {
      ensureInitialized();
    } catch (RuntimeException exception) {
      log.warn("Cassandra audit initialization failed: {}", exception.getMessage());
      return;
    }
    Instant eventTime = Instant.now();
    Instant bucket = hourBucket(eventTime);
    UUID requestId = UUID.randomUUID();
    String user = username == null || username.isBlank() ? "anonymous" : username;
    String normalizedError = normalizeError(error, status);
    try {
      executeWrite(
          insertByComponent
              .bind(
                  component,
                  bucket,
                  eventTime,
                  requestId,
                  user,
                  method,
                  path,
                  endpoint,
                  status,
                  durationMs,
                  normalizedError)
              .setConsistencyLevel(ConsistencyLevel.QUORUM));
      executeWrite(
          insertByEndpoint
              .bind(
                  endpoint,
                  bucket,
                  eventTime,
                  requestId,
                  component,
                  user,
                  method,
                  path,
                  status,
                  durationMs,
                  normalizedError)
              .setConsistencyLevel(ConsistencyLevel.QUORUM));
      executeWrite(
          insertByStatus
              .bind(
                  status,
                  bucket,
                  eventTime,
                  requestId,
                  component,
                  endpoint,
                  user,
                  method,
                  path,
                  durationMs,
                  normalizedError)
              .setConsistencyLevel(ConsistencyLevel.QUORUM));
      if (status >= 400) {
        executeWrite(
            insertErrorByComponent
                .bind(
                    component,
                    bucket,
                    eventTime,
                    requestId,
                    endpoint,
                    method,
                    path,
                    user,
                    status,
                    durationMs,
                    normalizedError)
                .setConsistencyLevel(ConsistencyLevel.QUORUM));
      }
    } catch (RuntimeException exception) {
      log.warn("Cassandra audit write failed: {}", exception.getMessage());
    }
  }

  public AuditPage readByComponent(
      String component, int hoursBack, int pageSize, String pageToken) {
    ensureInitialized();
    int boundedHoursBack = normalizeHoursBack(hoursBack);
    return scanBuckets(
        "component:" + component,
        boundedHoursBack,
        normalizePageSize(pageSize),
        pageToken,
        (bucketStart, pagingState, limit) -> {
          BoundStatement statement =
              selectByComponent
                  .bind(component, bucketStart)
                  .setConsistencyLevel(ConsistencyLevel.ONE)
                  .setPageSize(limit);
          return executeBucket(statement, pagingState, this::mapByComponentRow);
        });
  }

  public AuditPage readErrorsByComponent(
      String component, int hoursBack, int pageSize, String pageToken) {
    ensureInitialized();
    int boundedHoursBack = normalizeHoursBack(hoursBack);
    return scanBuckets(
        "errors:" + component,
        boundedHoursBack,
        normalizePageSize(pageSize),
        pageToken,
        (bucketStart, pagingState, limit) -> {
          BoundStatement statement =
              selectErrorsByComponent
                  .bind(component, bucketStart)
                  .setConsistencyLevel(ConsistencyLevel.ONE)
                  .setPageSize(limit);
          return executeBucket(statement, pagingState, this::mapErrorRow);
        });
  }

  public AuditPage readByEndpoint(String endpoint, int hoursBack, int pageSize, String pageToken) {
    ensureInitialized();
    int boundedHoursBack = normalizeHoursBack(hoursBack);
    return scanBuckets(
        "endpoint:" + endpoint,
        boundedHoursBack,
        normalizePageSize(pageSize),
        pageToken,
        (bucketStart, pagingState, limit) -> {
          BoundStatement statement =
              selectByEndpoint
                  .bind(endpoint, bucketStart)
                  .setConsistencyLevel(ConsistencyLevel.ONE)
                  .setPageSize(limit);
          return executeBucket(statement, pagingState, this::mapByEndpointRow);
        });
  }

  public AuditPage readByStatus(int status, int hoursBack, int pageSize, String pageToken) {
    ensureInitialized();
    int boundedHoursBack = normalizeHoursBack(hoursBack);
    return scanBuckets(
        "status:" + status,
        boundedHoursBack,
        normalizePageSize(pageSize),
        pageToken,
        (bucketStart, pagingState, limit) -> {
          BoundStatement statement =
              selectByStatus
                  .bind(status, bucketStart)
                  .setConsistencyLevel(ConsistencyLevel.ONE)
                  .setPageSize(limit);
          return executeBucket(statement, pagingState, this::mapByStatusRow);
        });
  }

  public ConsistencyExperimentResult runConsistencyExperiment(int operations) {
    ensureInitialized();
    int ops = Math.max(10, Math.min(operations, 5_000));
    List<ConsistencyProfile> profiles =
        new ArrayList<>(
            List.of(
                new ConsistencyProfile("QUORUM/ONE", ConsistencyLevel.QUORUM, ConsistencyLevel.ONE),
                new ConsistencyProfile("ONE/ONE", ConsistencyLevel.ONE, ConsistencyLevel.ONE),
                new ConsistencyProfile(
                    "QUORUM/QUORUM", ConsistencyLevel.QUORUM, ConsistencyLevel.QUORUM)));
    Collections.shuffle(profiles, new Random(System.nanoTime()));
    List<ConsistencyProfileResult> results = new ArrayList<>(profiles.size());
    for (ConsistencyProfile profile : profiles) {
      warmUpProfile(profile.writeLevel(), profile.readLevel());
      results.add(runProfile(profile.name(), profile.writeLevel(), profile.readLevel(), ops));
    }
    return new ConsistencyExperimentResult(ops, results);
  }

  public LoadExperimentResult runLoadExperiment(
      String component, int threads, int requestsPerThread, int pageSize, int hoursBack)
      throws Exception {
    ensureInitialized();
    int safeThreads = Math.max(1, Math.min(threads, 128));
    int safeRequests = Math.max(1, Math.min(requestsPerThread, 10_000));
    int total = safeThreads * safeRequests;
    long[] latenciesNs = new long[total];
    AtomicInteger cursor = new AtomicInteger();
    ExecutorService pool = Executors.newFixedThreadPool(safeThreads);
    List<Callable<Void>> tasks = new ArrayList<>();
    Instant start = Instant.now();
    for (int i = 0; i < safeThreads; i++) {
      tasks.add(
          () -> {
            for (int j = 0; j < safeRequests; j++) {
              long t0 = System.nanoTime();
              readErrorsByComponent(component, hoursBack, pageSize, null);
              latenciesNs[cursor.getAndIncrement()] = System.nanoTime() - t0;
            }
            return null;
          });
    }
    long wallNs;
    long executionStart = System.nanoTime();
    try {
      List<Future<Void>> futures = pool.invokeAll(tasks);
      for (Future<Void> future : futures) {
        future.get();
      }
      wallNs = System.nanoTime() - executionStart;
    } finally {
      pool.shutdownNow();
    }
    List<Double> latenciesMs = new ArrayList<>(total);
    for (long latency : latenciesNs) {
      latenciesMs.add(latency / 1_000_000.0);
    }
    latenciesMs.sort(Comparator.naturalOrder());
    double avg = latenciesMs.stream().mapToDouble(Double::doubleValue).average().orElse(0.0);
    int p95Index = Math.max(0, (int) Math.ceil(latenciesMs.size() * 0.95) - 1);
    double p95 = latenciesMs.isEmpty() ? 0.0 : latenciesMs.get(p95Index);
    double throughput = wallNs == 0 ? 0.0 : (total * 1_000_000_000.0) / wallNs;
    return new LoadExperimentResult(
        component, safeThreads, safeRequests, total, start, avg, p95, throughput);
  }

  public CompactionInfo readCompactionInfo() {
    ensureInitialized();
    String query =
        "SELECT table_name, compaction "
            + "FROM system_schema.tables WHERE keyspace_name = ? AND table_name IN (?, ?, ?, ?)";
    ResultSet result =
        session.execute(
            SimpleStatement.builder(query)
                .addPositionalValues(
                    keyspace,
                    "api_access_by_component_hour",
                    "api_access_by_endpoint_hour",
                    "api_access_by_status_hour",
                    "api_errors_by_component_hour")
                .setConsistencyLevel(ConsistencyLevel.ONE)
                .build());
    List<TableCompaction> tables = new ArrayList<>();
    for (Row row : result) {
      tables.add(
          new TableCompaction(
              row.getString("table_name"), row.getMap("compaction", String.class, String.class)));
    }
    return new CompactionInfo(keyspace, tables);
  }

  public record ConsistencyExperimentResult(
      int operations, List<ConsistencyProfileResult> profiles) {}

  public record ConsistencyProfileResult(
      String profile,
      int operations,
      int writeSuccess,
      int readSuccess,
      int successfulPairs,
      double availabilityPercent,
      double writeAvgMs,
      double readAvgMs,
      double writeP95Ms,
      double readP95Ms) {}

  public record LoadExperimentResult(
      String component,
      int threads,
      int requestsPerThread,
      int totalRequests,
      Instant startedAt,
      double avgLatencyMs,
      double p95LatencyMs,
      double throughputOpsPerSec) {}

  public record CompactionInfo(String keyspace, List<TableCompaction> tables) {}

  public record TableCompaction(String table, java.util.Map<String, String> compaction) {}

  private void createSchema() {
    executeSchema(
        "CREATE KEYSPACE IF NOT EXISTS "
            + keyspace
            + " WITH replication = {'class': 'NetworkTopologyStrategy', '"
            + datacenter
            + "': 3}");
    executeSchema(
        "CREATE TABLE IF NOT EXISTS "
            + keyspace
            + ".api_access_by_component_hour ("
            + "component text, bucket_start timestamp, event_time timestamp, request_id uuid, "
            + "username text, method text, path text, endpoint text, status int, duration_ms bigint, error text, "
            + "PRIMARY KEY ((component, bucket_start), event_time, request_id)) "
            + "WITH CLUSTERING ORDER BY (event_time DESC, request_id DESC) "
            + "AND compaction = {'class':'TimeWindowCompactionStrategy','compaction_window_unit':'HOURS','compaction_window_size':'1'}");
    executeSchema(
        "CREATE TABLE IF NOT EXISTS "
            + keyspace
            + ".api_errors_by_component_hour ("
            + "component text, bucket_start timestamp, event_time timestamp, request_id uuid, "
            + "endpoint text, method text, path text, username text, status int, duration_ms bigint, error text, "
            + "PRIMARY KEY ((component, bucket_start), event_time, request_id)) "
            + "WITH CLUSTERING ORDER BY (event_time DESC, request_id DESC) "
            + "AND compaction = {'class':'TimeWindowCompactionStrategy','compaction_window_unit':'HOURS','compaction_window_size':'1'}");
    executeSchema(
        "CREATE TABLE IF NOT EXISTS "
            + keyspace
            + ".api_access_by_endpoint_hour ("
            + "endpoint text, bucket_start timestamp, event_time timestamp, request_id uuid, "
            + "component text, username text, method text, path text, status int, duration_ms bigint, error text, "
            + "PRIMARY KEY ((endpoint, bucket_start), event_time, request_id)) "
            + "WITH CLUSTERING ORDER BY (event_time DESC, request_id DESC) "
            + "AND compaction = {'class':'TimeWindowCompactionStrategy','compaction_window_unit':'HOURS','compaction_window_size':'1'}");
    executeSchema(
        "CREATE TABLE IF NOT EXISTS "
            + keyspace
            + ".api_access_by_status_hour ("
            + "status int, bucket_start timestamp, event_time timestamp, request_id uuid, "
            + "component text, endpoint text, username text, method text, path text, duration_ms bigint, error text, "
            + "PRIMARY KEY ((status, bucket_start), event_time, request_id)) "
            + "WITH CLUSTERING ORDER BY (event_time DESC, request_id DESC) "
            + "AND compaction = {'class':'TimeWindowCompactionStrategy','compaction_window_unit':'HOURS','compaction_window_size':'1'}");
    executeSchema(
        "CREATE TABLE IF NOT EXISTS "
            + keyspace
            + ".consistency_probe (probe_id text PRIMARY KEY, written_at timestamp, payload text)");
  }

  private void prepareStatements() {
    insertByComponent =
        session.prepare(
            "INSERT INTO "
                + keyspace
                + ".api_access_by_component_hour "
                + "(component, bucket_start, event_time, request_id, username, method, path, endpoint, status, duration_ms, error) "
                + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
    insertByEndpoint =
        session.prepare(
            "INSERT INTO "
                + keyspace
                + ".api_access_by_endpoint_hour "
                + "(endpoint, bucket_start, event_time, request_id, component, username, method, path, status, duration_ms, error) "
                + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
    insertByStatus =
        session.prepare(
            "INSERT INTO "
                + keyspace
                + ".api_access_by_status_hour "
                + "(status, bucket_start, event_time, request_id, component, endpoint, username, method, path, duration_ms, error) "
                + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
    insertErrorByComponent =
        session.prepare(
            "INSERT INTO "
                + keyspace
                + ".api_errors_by_component_hour "
                + "(component, bucket_start, event_time, request_id, endpoint, method, path, username, status, duration_ms, error) "
                + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
    selectByComponent =
        session.prepare(
            "SELECT component, endpoint, method, path, username, status, duration_ms, error, event_time, request_id "
                + "FROM "
                + keyspace
                + ".api_access_by_component_hour WHERE component = ? AND bucket_start = ?");
    selectErrorsByComponent =
        session.prepare(
            "SELECT component, endpoint, method, path, username, status, duration_ms, error, event_time, request_id "
                + "FROM "
                + keyspace
                + ".api_errors_by_component_hour WHERE component = ? AND bucket_start = ?");
    selectByEndpoint =
        session.prepare(
            "SELECT component, endpoint, method, path, username, status, duration_ms, error, event_time, request_id "
                + "FROM "
                + keyspace
                + ".api_access_by_endpoint_hour WHERE endpoint = ? AND bucket_start = ?");
    selectByStatus =
        session.prepare(
            "SELECT component, endpoint, method, path, username, status, duration_ms, error, event_time, request_id "
                + "FROM "
                + keyspace
                + ".api_access_by_status_hour WHERE status = ? AND bucket_start = ?");
    insertProbe =
        session.prepare(
            "INSERT INTO "
                + keyspace
                + ".consistency_probe (probe_id, written_at, payload) VALUES (?, ?, ?)");
    readProbe =
        session.prepare(
            "SELECT payload FROM " + keyspace + ".consistency_probe WHERE probe_id = ?");
  }

  private AuditPage scanBuckets(
      String queryScope, int hoursBack, int pageSize, String pageToken, BucketQuery bucketQuery) {
    AuditPageTokenCodec.Cursor cursor = pageTokenCodec.decode(pageToken, queryScope, hoursBack);
    int offset = cursor.bucketOffset();
    String pagingState = cursor.pagingState();
    Instant anchorBucket =
        cursor.anchorBucketEpochSecond() == 0
            ? hourBucket(Instant.now())
            : Instant.ofEpochSecond(cursor.anchorBucketEpochSecond());
    List<AuditLogEntry> rows = new ArrayList<>(pageSize);
    while (rows.size() < pageSize && offset < hoursBack) {
      Instant bucketStart = anchorBucket.minus(offset, ChronoUnit.HOURS);
      BucketChunk chunk = bucketQuery.fetch(bucketStart, pagingState, pageSize - rows.size());
      rows.addAll(chunk.rows());
      if (rows.size() >= pageSize) {
        if (chunk.nextPagingState() != null) {
          return new AuditPage(
              rows,
              pageTokenCodec.encode(
                  new AuditPageTokenCodec.Cursor(
                      offset,
                      chunk.nextPagingState(),
                      queryScope,
                      hoursBack,
                      anchorBucket.getEpochSecond())));
        }
        if (offset + 1 < hoursBack) {
          return new AuditPage(
              rows,
              pageTokenCodec.encode(
                  new AuditPageTokenCodec.Cursor(
                      offset + 1, null, queryScope, hoursBack, anchorBucket.getEpochSecond())));
        }
        return new AuditPage(rows, null);
      }
      if (chunk.nextPagingState() != null) {
        pagingState = chunk.nextPagingState();
        continue;
      }
      offset++;
      pagingState = null;
    }
    return new AuditPage(rows, null);
  }

  private BucketChunk executeBucket(
      BoundStatement statement, String pagingState, RowMapper rowMapper) {
    Statement<?> executable = statement;
    if (pagingState != null && !pagingState.isBlank()) {
      executable = statement.setPagingState(PagingState.fromString(pagingState));
    }
    ResultSet result = session.execute(executable);
    List<AuditLogEntry> rows = new ArrayList<>();
    int rowsOnCurrentPage = result.getAvailableWithoutFetching();
    Iterator<Row> iterator = result.iterator();
    for (int i = 0; i < rowsOnCurrentPage && iterator.hasNext(); i++) {
      rows.add(rowMapper.map(iterator.next()));
    }
    String next = null;
    if (result.getExecutionInfo().getSafePagingState() != null) {
      next = result.getExecutionInfo().getSafePagingState().toString();
    }
    return new BucketChunk(rows, next);
  }

  private ConsistencyProfileResult runProfile(
      String profileName, ConsistencyLevel writeLevel, ConsistencyLevel readLevel, int operations) {
    List<Double> writeLatencies = new ArrayList<>(operations);
    List<Double> readLatencies = new ArrayList<>(operations);
    int writeSuccess = 0;
    int readSuccess = 0;
    int successfulPairs = 0;
    for (int i = 0; i < operations; i++) {
      String probeId = profileName + "-" + UUID.randomUUID();
      boolean writeSucceeded = false;
      long writeStart = System.nanoTime();
      try {
        session.execute(
            insertProbe.bind(probeId, Instant.now(), "probe").setConsistencyLevel(writeLevel));
        writeSuccess++;
        writeSucceeded = true;
      } catch (RuntimeException ignore) {
      }
      writeLatencies.add((System.nanoTime() - writeStart) / 1_000_000.0);

      boolean readSucceeded = false;
      long readStart = System.nanoTime();
      try {
        Row row = session.execute(readProbe.bind(probeId).setConsistencyLevel(readLevel)).one();
        if (row != null) {
          readSuccess++;
          readSucceeded = true;
        }
      } catch (RuntimeException ignore) {
      }
      readLatencies.add((System.nanoTime() - readStart) / 1_000_000.0);
      if (writeSucceeded && readSucceeded) {
        successfulPairs++;
      }
    }
    double availability = operations == 0 ? 0.0 : (100.0 * successfulPairs) / operations;
    return new ConsistencyProfileResult(
        profileName,
        operations,
        writeSuccess,
        readSuccess,
        successfulPairs,
        availability,
        average(writeLatencies),
        average(readLatencies),
        percentile95(writeLatencies),
        percentile95(readLatencies));
  }

  private void warmUpProfile(ConsistencyLevel writeLevel, ConsistencyLevel readLevel) {
    for (int i = 0; i < 100; i++) {
      String probeId = "warmup-" + UUID.randomUUID();
      try {
        session.execute(
            insertProbe.bind(probeId, Instant.now(), "warmup").setConsistencyLevel(writeLevel));
        session.execute(readProbe.bind(probeId).setConsistencyLevel(readLevel));
      } catch (RuntimeException ignored) {
        // Warm-up failures are excluded from the measured sample.
      }
    }
  }

  private AuditLogEntry mapByComponentRow(Row row) {
    return new AuditLogEntry(
        row.getString("component"),
        row.getString("endpoint"),
        row.getString("method"),
        row.getString("path"),
        row.getString("username"),
        row.getInt("status"),
        row.getLong("duration_ms"),
        row.getString("error"),
        row.getInstant("event_time"),
        row.getUuid("request_id"));
  }

  private AuditLogEntry mapErrorRow(Row row) {
    return mapByComponentRow(row);
  }

  private AuditLogEntry mapByEndpointRow(Row row) {
    return mapByComponentRow(row);
  }

  private AuditLogEntry mapByStatusRow(Row row) {
    return mapByComponentRow(row);
  }

  private String normalizeError(String error, int status) {
    if (error != null && !error.isBlank()) {
      return error.length() > 1024 ? error.substring(0, 1024) : error;
    }
    if (status >= 400) {
      return "HTTP " + status;
    }
    return null;
  }

  private void executeSchema(String cql) {
    session.execute(SimpleStatement.newInstance(cql).setConsistencyLevel(ConsistencyLevel.ALL));
  }

  private void executeWrite(Statement<?> statement) {
    session.execute(statement);
  }

  private int normalizePageSize(int requested) {
    int configuredDefault = Math.max(1, props.cassandra().defaultPageSize());
    int configuredMax = Math.max(configuredDefault, props.cassandra().maxPageSize());
    if (requested <= 0) {
      return configuredDefault;
    }
    return Math.min(requested, configuredMax);
  }

  private Instant hourBucket(Instant instant) {
    return HourBuckets.start(instant);
  }

  private int normalizeHoursBack(int hoursBack) {
    return Math.max(1, Math.min(hoursBack, MAX_HOURS_BACK));
  }

  private double average(List<Double> values) {
    return values.stream().mapToDouble(Double::doubleValue).average().orElse(0.0);
  }

  private double percentile95(List<Double> values) {
    if (values.isEmpty()) {
      return 0.0;
    }
    List<Double> sorted = new ArrayList<>(values);
    sorted.sort(Comparator.naturalOrder());
    int index = Math.max(0, (int) Math.ceil(sorted.size() * 0.95) - 1);
    return sorted.get(index);
  }

  private interface BucketQuery {
    BucketChunk fetch(Instant bucketStart, String pagingState, int limit);
  }

  private interface RowMapper {
    AuditLogEntry map(Row row);
  }

  private record BucketChunk(List<AuditLogEntry> rows, String nextPagingState) {}

  private record ConsistencyProfile(
      String name, ConsistencyLevel writeLevel, ConsistencyLevel readLevel) {}
}
