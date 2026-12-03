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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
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
import org.springframework.scheduling.annotation.Scheduled;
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
  private PreparedStatement insertProjectionRepair;
  private PreparedStatement selectProjectionRepairs;
  private PreparedStatement deleteProjectionRepair;
  private PreparedStatement updateProjectionRepair;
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
    AuditEvent event =
        newAuditEvent(component, endpoint, method, path, username, status, durationMs, error);
    for (Map.Entry<String, BoundStatement> projection : projectionStatements(event).entrySet()) {
      try {
        executeIdempotently(projection.getValue());
      } catch (RuntimeException exception) {
        try {
          enqueueProjectionRepair(event, projection.getKey(), exception.getMessage());
          log.warn(
              "Audit event {} is missing projection {}; queued for retry: {}",
              event.requestId(),
              projection.getKey(),
              exception.getMessage());
        } catch (RuntimeException queueException) {
          log.error(
              "Audit projection {} failed and recovery record could not be saved for request {}: {}",
              projection.getKey(),
              event.requestId(),
              queueException.getMessage(),
              exception);
        }
      }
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
    return runConsistencyExperiment(operations, false);
  }

  public ConsistencyExperimentResult runConsistencyOutageExperiment(int operations) {
    return runConsistencyExperiment(operations, true);
  }

  private ConsistencyExperimentResult runConsistencyExperiment(int operations, boolean outage) {
    ensureInitialized();
    int ops = Math.max(10, Math.min(operations, 5_000));
    ConsistencyLevel baselineLevel = outage ? ConsistencyLevel.QUORUM : ConsistencyLevel.ALL;
    List<ConsistencyProfile> profiles =
        new ArrayList<>(
            List.of(
                new ConsistencyProfile("QUORUM/ONE", ConsistencyLevel.QUORUM, ConsistencyLevel.ONE),
                new ConsistencyProfile("ONE/ONE", ConsistencyLevel.ONE, ConsistencyLevel.ONE),
                new ConsistencyProfile("ONE/QUORUM", ConsistencyLevel.ONE, ConsistencyLevel.QUORUM),
                new ConsistencyProfile(
                    "QUORUM/QUORUM", ConsistencyLevel.QUORUM, ConsistencyLevel.QUORUM)));
    Collections.shuffle(profiles, new Random(System.nanoTime()));
    List<ConsistencyProfileResult> results = new ArrayList<>(profiles.size());
    for (ConsistencyProfile profile : profiles) {
      warmUpProfile(profile.writeLevel(), profile.readLevel());
      results.add(
          runProfile(
              profile.name(), profile.writeLevel(), profile.readLevel(), baselineLevel, ops));
    }
    return new ConsistencyExperimentResult(ops, baselineLevel.name(), results);
  }

  public ProjectionRecoveryResult runProjectionRecoveryExperiment() {
    ensureInitialized();
    AuditEvent event =
        newAuditEvent(
            "ProjectionRecoveryExperiment",
            "/lab/projections/recovery",
            "GET",
            "/lab/projections/recovery/" + UUID.randomUUID(),
            "lab",
            598,
            0,
            "Injected missing endpoint projection");
    Map<String, BoundStatement> projections = projectionStatements(event);
    for (Map.Entry<String, BoundStatement> projection : projections.entrySet()) {
      if (!projection.getKey().equals("endpoint")) executeIdempotently(projection.getValue());
    }
    boolean componentPresent = projectionExists(event, "component");
    boolean endpointBefore = projectionExists(event, "endpoint");
    ProjectionRepair repair =
        enqueueProjectionRepair(event, "endpoint", "Injected partial-write experiment");
    boolean recovered = retryProjection(repair);
    boolean endpointAfter = projectionExists(event, "endpoint");
    return new ProjectionRecoveryResult(
        event.requestId(), componentPresent, !endpointBefore, recovered, endpointAfter);
  }

  public ProjectionRetryResult retryPendingProjections(int hoursBack, int limit) {
    ensureInitialized();
    int hours = normalizeHoursBack(hoursBack);
    int maxRows = Math.max(1, Math.min(limit, 1_000));
    int attempted = 0;
    int recovered = 0;
    int failed = 0;
    Instant anchor = hourBucket(Instant.now());
    for (int offset = 0; offset < hours && attempted < maxRows; offset++) {
      ResultSet rows =
          session.execute(
              selectProjectionRepairs
                  .bind(anchor.minus(offset, ChronoUnit.HOURS), maxRows - attempted)
                  .setConsistencyLevel(ConsistencyLevel.ONE));
      for (Row row : rows) {
        attempted++;
        try {
          if (retryProjection(projectionRepairFrom(row))) recovered++;
          else failed++;
        } catch (RuntimeException exception) {
          failed++;
          log.warn("Projection recovery failed: {}", exception.getMessage());
        }
        if (attempted >= maxRows) break;
      }
    }
    return new ProjectionRetryResult(attempted, recovered, failed);
  }

  @Scheduled(fixedDelayString = "${library.cassandra.repair-interval-ms:30000}")
  public void retryPendingProjectionsInBackground() {
    if (!initialized) return;
    try {
      ProjectionRetryResult result = retryPendingProjections(24, 100);
      if (result.attempted() > 0) {
        log.info(
            "Cassandra audit projection recovery: attempted={}, recovered={}, stillPending={}",
            result.attempted(),
            result.recovered(),
            result.failed());
      }
    } catch (RuntimeException exception) {
      log.warn("Background Cassandra audit projection recovery failed: {}", exception.getMessage());
    }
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
      int operations, String baselineWriteLevel, List<ConsistencyProfileResult> profiles) {}

  public record ConsistencyProfileResult(
      String profile,
      int operations,
      int writeSuccess,
      int readSuccess,
      int successfulPairs,
      int correctReads,
      int staleReads,
      int missingReads,
      int writeUnavailable,
      int readUnavailable,
      int writeTimeouts,
      int readTimeouts,
      int writeOtherErrors,
      int readOtherErrors,
      double availabilityPercent,
      double correctReadPercent,
      double writeAvgMs,
      double readAvgMs,
      double writeP95Ms,
      double readP95Ms,
      double throughputOpsPerSec) {}

  public record ProjectionRecoveryResult(
      UUID requestId,
      boolean componentProjectionWritten,
      boolean endpointMissingBeforeRecovery,
      boolean endpointRecovered,
      boolean endpointPresentAfterRecovery) {}

  public record ProjectionRetryResult(int attempted, int recovered, int failed) {}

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
    executeSchema(
        "CREATE TABLE IF NOT EXISTS "
            + keyspace
            + ".audit_projection_repair (repair_bucket timestamp, created_at timestamp, request_id uuid, projection text, "
            + "component text, endpoint text, bucket_start timestamp, event_time timestamp, username text, method text, path text, "
            + "status int, duration_ms bigint, error text, attempts int, last_error text, "
            + "PRIMARY KEY ((repair_bucket), created_at, request_id, projection)) "
            + "WITH CLUSTERING ORDER BY (created_at ASC, request_id ASC, projection ASC)");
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
    insertProjectionRepair =
        session.prepare(
            "INSERT INTO "
                + keyspace
                + ".audit_projection_repair (repair_bucket, created_at, request_id, projection, component, endpoint, bucket_start, event_time, username, method, path, status, duration_ms, error, attempts, last_error) "
                + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
    selectProjectionRepairs =
        session.prepare(
            "SELECT repair_bucket, created_at, request_id, projection, component, endpoint, bucket_start, event_time, username, method, path, status, duration_ms, error, attempts, last_error FROM "
                + keyspace
                + ".audit_projection_repair WHERE repair_bucket = ? LIMIT ?");
    deleteProjectionRepair =
        session.prepare(
            "DELETE FROM "
                + keyspace
                + ".audit_projection_repair WHERE repair_bucket = ? AND created_at = ? AND request_id = ? AND projection = ?");
    updateProjectionRepair =
        session.prepare(
            "UPDATE "
                + keyspace
                + ".audit_projection_repair SET attempts = ?, last_error = ? WHERE repair_bucket = ? AND created_at = ? AND request_id = ? AND projection = ?");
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
      String profileName,
      ConsistencyLevel writeLevel,
      ConsistencyLevel readLevel,
      ConsistencyLevel baselineLevel,
      int operations) {
    List<Double> writeLatencies = new ArrayList<>(operations);
    List<Double> readLatencies = new ArrayList<>(operations);
    int writeSuccess = 0;
    int readSuccess = 0;
    int successfulPairs = 0;
    int correctReads = 0;
    int staleReads = 0;
    int missingReads = 0;
    int writeUnavailable = 0;
    int readUnavailable = 0;
    int writeTimeouts = 0;
    int readTimeouts = 0;
    int writeOtherErrors = 0;
    int readOtherErrors = 0;
    long experimentStart = System.nanoTime();
    for (int i = 0; i < operations; i++) {
      String probeId = profileName + "-" + UUID.randomUUID();
      String baselinePayload = "baseline-" + UUID.randomUUID();
      String payload = UUID.randomUUID().toString();
      session.execute(
          insertProbe
              .bind(probeId, Instant.now(), baselinePayload)
              .setConsistencyLevel(baselineLevel));
      boolean writeSucceeded = false;
      long writeStart = System.nanoTime();
      try {
        session.execute(
            insertProbe.bind(probeId, Instant.now(), payload).setConsistencyLevel(writeLevel));
        writeSuccess++;
        writeSucceeded = true;
      } catch (RuntimeException exception) {
        if (isUnavailable(exception)) writeUnavailable++;
        else if (isTimeout(exception)) writeTimeouts++;
        else writeOtherErrors++;
      }
      writeLatencies.add((System.nanoTime() - writeStart) / 1_000_000.0);

      boolean readSucceeded = false;
      long readStart = System.nanoTime();
      try {
        Row row = session.execute(readProbe.bind(probeId).setConsistencyLevel(readLevel)).one();
        if (row != null && payload.equals(row.getString("payload"))) {
          readSuccess++;
          readSucceeded = true;
          correctReads++;
        } else if (row == null) {
          missingReads++;
        } else {
          readSuccess++;
          staleReads++;
        }
      } catch (RuntimeException exception) {
        if (isUnavailable(exception)) readUnavailable++;
        else if (isTimeout(exception)) readTimeouts++;
        else readOtherErrors++;
      }
      readLatencies.add((System.nanoTime() - readStart) / 1_000_000.0);
      if (writeSucceeded && readSucceeded) {
        successfulPairs++;
      }
    }
    double availability = operations == 0 ? 0.0 : (100.0 * successfulPairs) / operations;
    double correctPercent = operations == 0 ? 0.0 : (100.0 * correctReads) / operations;
    double seconds = (System.nanoTime() - experimentStart) / 1_000_000_000.0;
    return new ConsistencyProfileResult(
        profileName,
        operations,
        writeSuccess,
        readSuccess,
        successfulPairs,
        correctReads,
        staleReads,
        missingReads,
        writeUnavailable,
        readUnavailable,
        writeTimeouts,
        readTimeouts,
        writeOtherErrors,
        readOtherErrors,
        availability,
        correctPercent,
        average(writeLatencies),
        average(readLatencies),
        percentile95(writeLatencies),
        percentile95(readLatencies),
        seconds == 0.0 ? 0.0 : (operations * 2.0) / seconds);
  }

  private boolean isUnavailable(Throwable exception) {
    for (Throwable cause = exception; cause != null; cause = cause.getCause()) {
      if (cause.getClass().getSimpleName().contains("Unavailable")) return true;
    }
    return false;
  }

  private boolean isTimeout(Throwable exception) {
    for (Throwable cause = exception; cause != null; cause = cause.getCause()) {
      if (cause.getClass().getSimpleName().contains("Timeout")) return true;
    }
    return false;
  }

  private void warmUpProfile(ConsistencyLevel writeLevel, ConsistencyLevel readLevel) {
    for (int i = 0; i < 100; i++) {
      String probeId = "warmup-" + UUID.randomUUID();
      try {
        session.execute(
            insertProbe.bind(probeId, Instant.now(), "warmup").setConsistencyLevel(writeLevel));
        session.execute(readProbe.bind(probeId).setConsistencyLevel(readLevel));
      } catch (RuntimeException ignored) {
      }
    }
  }

  private AuditEvent newAuditEvent(
      String component,
      String endpoint,
      String method,
      String path,
      String username,
      int status,
      long durationMs,
      String error) {
    Instant eventTime = Instant.now();
    return new AuditEvent(
        component,
        endpoint,
        method,
        path,
        username == null || username.isBlank() ? "anonymous" : username,
        status,
        durationMs,
        normalizeError(error, status),
        eventTime,
        hourBucket(eventTime),
        UUID.randomUUID());
  }

  private Map<String, BoundStatement> projectionStatements(AuditEvent event) {
    Map<String, BoundStatement> statements = new LinkedHashMap<>();
    statements.put(
        "component",
        insertByComponent
            .bind(
                event.component(),
                event.bucketStart(),
                event.eventTime(),
                event.requestId(),
                event.username(),
                event.method(),
                event.path(),
                event.endpoint(),
                event.status(),
                event.durationMs(),
                event.error())
            .setConsistencyLevel(ConsistencyLevel.QUORUM));
    statements.put(
        "endpoint",
        insertByEndpoint
            .bind(
                event.endpoint(),
                event.bucketStart(),
                event.eventTime(),
                event.requestId(),
                event.component(),
                event.username(),
                event.method(),
                event.path(),
                event.status(),
                event.durationMs(),
                event.error())
            .setConsistencyLevel(ConsistencyLevel.QUORUM));
    statements.put(
        "status",
        insertByStatus
            .bind(
                event.status(),
                event.bucketStart(),
                event.eventTime(),
                event.requestId(),
                event.component(),
                event.endpoint(),
                event.username(),
                event.method(),
                event.path(),
                event.durationMs(),
                event.error())
            .setConsistencyLevel(ConsistencyLevel.QUORUM));
    if (event.status() >= 400) {
      statements.put(
          "errors",
          insertErrorByComponent
              .bind(
                  event.component(),
                  event.bucketStart(),
                  event.eventTime(),
                  event.requestId(),
                  event.endpoint(),
                  event.method(),
                  event.path(),
                  event.username(),
                  event.status(),
                  event.durationMs(),
                  event.error())
              .setConsistencyLevel(ConsistencyLevel.QUORUM));
    }
    return statements;
  }

  private void executeIdempotently(BoundStatement statement) {
    RuntimeException last = null;
    for (int attempt = 0; attempt < 2; attempt++) {
      try {
        executeWrite(statement);
        return;
      } catch (RuntimeException exception) {
        last = exception;
      }
    }
    throw last;
  }

  private ProjectionRepair enqueueProjectionRepair(
      AuditEvent event, String projection, RuntimeException failure) {
    return enqueueProjectionRepair(
        event, projection, failure == null ? "unknown failure" : failure.getMessage());
  }

  private ProjectionRepair enqueueProjectionRepair(
      AuditEvent event, String projection, String failureMessage) {
    Instant createdAt = Instant.now();
    Instant repairBucket = hourBucket(createdAt);
    String message = failureMessage == null ? "unknown failure" : failureMessage;
    session.execute(
        insertProjectionRepair
            .bind(
                repairBucket,
                createdAt,
                event.requestId(),
                projection,
                event.component(),
                event.endpoint(),
                event.bucketStart(),
                event.eventTime(),
                event.username(),
                event.method(),
                event.path(),
                event.status(),
                event.durationMs(),
                event.error(),
                0,
                message.length() > 1024 ? message.substring(0, 1024) : message)
            .setConsistencyLevel(ConsistencyLevel.QUORUM));
    return new ProjectionRepair(repairBucket, createdAt, event, projection, 0, message);
  }

  private boolean retryProjection(ProjectionRepair repair) {
    BoundStatement statement = projectionStatements(repair.event()).get(repair.projection());
    if (statement == null)
      throw new IllegalArgumentException("Unknown projection: " + repair.projection());
    try {
      executeIdempotently(statement);
      session.execute(
          deleteProjectionRepair
              .bind(
                  repair.repairBucket(),
                  repair.createdAt(),
                  repair.event().requestId(),
                  repair.projection())
              .setConsistencyLevel(ConsistencyLevel.QUORUM));
      return true;
    } catch (RuntimeException exception) {
      String message = exception.getMessage() == null ? "unknown failure" : exception.getMessage();
      if (message.length() > 1024) message = message.substring(0, 1024);
      try {
        session.execute(
            updateProjectionRepair
                .bind(
                    repair.attempts() + 1,
                    message,
                    repair.repairBucket(),
                    repair.createdAt(),
                    repair.event().requestId(),
                    repair.projection())
                .setConsistencyLevel(ConsistencyLevel.QUORUM));
      } catch (RuntimeException updateException) {
        log.error(
            "Could not update retry metadata for request {}: {}",
            repair.event().requestId(),
            updateException.getMessage());
      }
      log.warn(
          "Projection {} remains pending for request {}: {}",
          repair.projection(),
          repair.event().requestId(),
          exception.getMessage());
      return false;
    }
  }

  private ProjectionRepair projectionRepairFrom(Row row) {
    AuditEvent event =
        new AuditEvent(
            row.getString("component"),
            row.getString("endpoint"),
            row.getString("method"),
            row.getString("path"),
            row.getString("username"),
            row.getInt("status"),
            row.getLong("duration_ms"),
            row.getString("error"),
            row.getInstant("event_time"),
            row.getInstant("bucket_start"),
            row.getUuid("request_id"));
    return new ProjectionRepair(
        row.getInstant("repair_bucket"),
        row.getInstant("created_at"),
        event,
        row.getString("projection"),
        row.getInt("attempts"),
        row.getString("last_error"));
  }

  private boolean projectionExists(AuditEvent event, String projection) {
    String partitionColumn;
    Object partitionValue;
    String table;
    switch (projection) {
      case "component" -> {
        table = "api_access_by_component_hour";
        partitionColumn = "component";
        partitionValue = event.component();
      }
      case "endpoint" -> {
        table = "api_access_by_endpoint_hour";
        partitionColumn = "endpoint";
        partitionValue = event.endpoint();
      }
      case "status" -> {
        table = "api_access_by_status_hour";
        partitionColumn = "status";
        partitionValue = event.status();
      }
      case "errors" -> {
        table = "api_errors_by_component_hour";
        partitionColumn = "component";
        partitionValue = event.component();
      }
      default -> throw new IllegalArgumentException("Unknown projection: " + projection);
    }
    String query =
        "SELECT request_id FROM "
            + keyspace
            + "."
            + table
            + " WHERE "
            + partitionColumn
            + " = ? AND bucket_start = ? AND event_time = ? AND request_id = ?";
    Row row =
        session
            .execute(
                SimpleStatement.builder(query)
                    .addPositionalValues(
                        partitionValue, event.bucketStart(), event.eventTime(), event.requestId())
                    .setConsistencyLevel(ConsistencyLevel.ONE)
                    .build())
            .one();
    return row != null;
  }

  private record AuditEvent(
      String component,
      String endpoint,
      String method,
      String path,
      String username,
      int status,
      long durationMs,
      String error,
      Instant eventTime,
      Instant bucketStart,
      UUID requestId) {}

  private record ProjectionRepair(
      Instant repairBucket,
      Instant createdAt,
      AuditEvent event,
      String projection,
      int attempts,
      String lastError) {}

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
