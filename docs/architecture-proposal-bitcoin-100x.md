# Architecture Proposal: EasyTrade Bitcoin Support at 100x Order Load

## Executive Summary

This document proposes a redesigned architecture for EasyTrade to support Bitcoin trading
at 100x current order volume (~36,700 orders/min vs. today's ~367/min). The redesign
addresses five critical bottlenecks identified in production:

1. Single-instance MSSQL database handling all reads and writes
2. Synchronous, blocking trade execution in broker-service
3. No horizontal scaling (single pod, no HPA)
4. Connection-per-query anti-pattern in easyTradeManager
5. Monolithic long-trade processing (loads ALL open trades into memory)

The proposed architecture introduces **event-driven order processing**, **read/write
separation (CQRS)**, **horizontal auto-scaling**, and **dedicated Bitcoin infrastructure**
to safely absorb the 100x load increase.

---

## Current Architecture (As-Is)

```
                        +------------------+
                        |    Frontend      |
                        +--------+---------+
                                 |
                        +--------v---------+
                        | Reverse Proxy    |
                        +--------+---------+
                                 |
              +------------------+------------------+
              |                  |                  |
     +--------v------+  +-------v-------+  +------v--------+
     | broker-service|  |pricing-service|  | login-service |
     | (.NET, 1 pod) |  |  (Go, 1 pod) |  | (.NET, 1 pod) |
     +-------+-------+  +-------+-------+  +-------+-------+
              |                  |                  |
              +------------------+------------------+
                                 |
                        +--------v---------+
                        |  MSSQL (single)  |
                        |  TradeManagement |
                        +------------------+
```

### Critical Path for a Trade Order (Current)

```
User -> Reverse Proxy -> broker-service -> [validate balance (DB)]
                                        -> [get price (HTTP to pricing-service)]
                                        -> [insert Trade (DB)]
                                        -> [update Balance (DB)]
                                        -> [update OwnedInstrument (DB)]
                                        -> [commit transaction (DB)]
                                        -> response to user
```

**Problem:** Everything is synchronous, single-threaded per request, and hits one DB.

---


## Proposed Architecture (To-Be)

```
                              +------------------+
                              |    Frontend      |
                              +--------+---------+
                                       |
                              +--------v---------+
                              |  API Gateway /   |
                              |  Reverse Proxy   |
                              |  (rate limiting) |
                              +--------+---------+
                                       |
                 +---------------------+---------------------+
                 |                     |                     |
        +--------v------+    +--------v--------+    +-------v-------+
        | Order Intake  |    | Query Service   |    | pricing-svc   |
        | Service (new) |    | (new, read-only)|    | (Go, scaled)  |
        | (accepts &    |    | (serves trade   |    +-------+-------+
        |  validates)   |    |  history, etc.) |            |
        +-------+-------+    +--------+--------+    +-------v-------+
                |                      |            | Price Cache   |
                v                      |            | (Redis)       |
        +-------+-------+             |            +---------------+
        | Message Broker |             |
        | (RabbitMQ /    |             |
        |  partitioned)  |    +--------v--------+
        +-------+-------+    | Read Replica DB |
                |             | (MSSQL, async   |
       +--------+--------+   |  replication)   |
       |        |        |   +-----------------+
  +----v---+ +--v----+ +-v----+
  |Worker 1| |Worker2| |Wkr N |    <-- Trade Execution Workers (new)
  +----+---+ +--+----+ +--+---+        Horizontally scaled
       |        |          |
       +--------+----------+
                |
       +--------v---------+
       |  Primary DB      |
       |  (MSSQL, writes  |
       |   only, tuned)   |
       +------------------+
```

---

## Key Architectural Changes

### 1. Event-Driven Order Intake (CQRS Command Side)

**Current:** broker-service processes the entire trade synchronously — validate, price
lookup, DB insert, balance update, commit — all in one HTTP request.

**Proposed:** Split into two phases:

| Phase | Component | Responsibility |
|-------|-----------|---------------|
| **Accept** | Order Intake Service | Validate inputs, check account exists, enqueue order |
| **Execute** | Trade Execution Workers | Dequeue order, get price, execute DB transaction |

```csharp
// NEW: Order Intake Service (lightweight, fast)
[HttpPost("v1/trade/buy")]
public async Task<OrderAcknowledgement> QuickBuy(QuickTradeDTO dto)
{
    // 1. Lightweight validation (no DB calls for balance)
    ValidateInput(dto);

    // 2. Publish to message broker with correlation ID
    var orderId = Guid.NewGuid();
    await _messageBroker.PublishAsync("orders.bitcoin.buy", new OrderMessage
    {
        OrderId = orderId,
        AccountId = dto.AccountId,
        InstrumentId = dto.InstrumentId,
        Amount = dto.Amount,
        Timestamp = DateTimeOffset.UtcNow
    });

    // 3. Return immediately with order tracking ID
    return new OrderAcknowledgement(orderId, "accepted");
}
```

**Benefits:**
- User gets instant response (~5ms vs. current ~80ms)
- System absorbs bursts via queue buffering
- Failed executions can be retried without user re-submitting
- Natural backpressure via queue depth monitoring


### 2. Trade Execution Workers (Horizontally Scaled Consumers)

**Current:** A single broker-service pod handles all trades sequentially.

**Proposed:** Dedicated worker pods consuming from partitioned queues:

```
RabbitMQ Queue Layout:
  orders.bitcoin.buy    ──> [Worker Pool A: 5-20 pods, HPA]
  orders.bitcoin.sell   ──> [Worker Pool B: 5-20 pods, HPA]
  orders.legacy.buy     ──> [Worker Pool C: 2-5 pods]
  orders.legacy.sell    ──> [Worker Pool D: 2-5 pods]
  orders.long.process   ──> [Worker Pool E: 3-10 pods, partitioned by accountId]
```

Each worker:
- Consumes one order at a time (or in small batches)
- Executes the full DB transaction (balance check, trade insert, balance update)
- Publishes result to `orders.results` topic for status tracking
- Uses **optimistic concurrency** with row versioning on the Balance table

```csharp
// Trade Execution Worker (simplified)
public class TradeExecutionWorker : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        await foreach (var order in _consumer.ConsumeAsync(ct))
        {
            try
            {
                using var scope = _serviceProvider.CreateScope();
                var db = scope.ServiceProvider.GetRequiredService<BrokerDbContext>();

                await using var tx = await db.Database.BeginTransactionAsync(
                    IsolationLevel.ReadCommitted, ct);

                // Execute trade with optimistic concurrency
                var result = await ExecuteTrade(db, order, ct);
                await tx.CommitAsync(ct);

                await _resultPublisher.PublishAsync(result);
                _consumer.Acknowledge(order);
            }
            catch (DbUpdateConcurrencyException)
            {
                // Retry with fresh data (optimistic lock conflict)
                _consumer.Nack(order, requeue: true);
            }
        }
    }
}
```

**Scaling strategy:**
- HPA based on queue depth (target: <100 messages pending per worker)
- Scale from 5 to 20 pods for Bitcoin queues
- Each pod handles ~30-50 trades/sec (conservative, given 7ms DB avg latency)
- 20 pods = 600-1000 trades/sec capacity (well above 612 req/sec target)


### 3. Read/Write Separation (CQRS Query Side)

**Current:** All reads (trade history, balance checks, instrument lists) and writes
(trade inserts, balance updates) hit the same single MSSQL instance.

**Proposed:** Separate read and write paths:

```
WRITE PATH (Primary DB):
  Trade inserts, balance updates, owned instrument updates
  ~1,900 writes/sec at 100x
  Connection pool: max 200 connections, pre-warmed

READ PATH (Read Replica + Cache):
  Trade history queries     -> Read Replica (async replication, <1s lag)
  Balance lookups (display) -> Read Replica
  Instrument lists          -> Redis cache (TTL: 60s)
  Latest prices             -> Redis cache (TTL: 5s, refreshed by pricing-service)
```

**Database configuration for Primary:**
```sql
-- Enable Read Committed Snapshot Isolation (eliminates read-write lock contention)
ALTER DATABASE TradeManagement SET READ_COMMITTED_SNAPSHOT ON;

-- Optimize for high-write workload
ALTER DATABASE TradeManagement SET DELAYED_DURABILITY = FORCED;  -- for non-critical trades
-- OR: ALLOWED (per-transaction choice for Bitcoin vs legacy)

-- Add row versioning to Balance table for optimistic concurrency
ALTER TABLE Balances ADD RowVersion ROWVERSION;

-- Partition Trades table by InstrumentId range (Bitcoin instruments in own partition)
CREATE PARTITION FUNCTION pf_InstrumentType (INT)
AS RANGE LEFT FOR VALUES (1000);  -- IDs > 1000 = Bitcoin/crypto instruments

CREATE PARTITION SCHEME ps_InstrumentType
AS PARTITION pf_InstrumentType TO ([PRIMARY], [CRYPTO_FG]);
```

**Benefits:**
- Read traffic (currently ~600K selects/day from easyTradeManager) moves off the primary
- Write contention drops by ~70% (no reader locks)
- RCSI eliminates the 24.8-second lock-wait outliers we observed in production


### 4. Price Cache Layer (Redis)

**Current:** Every trade calls pricing-service over HTTP (35ms avg), which queries
MSSQL and then publishes to RabbitMQ on every request.

**Proposed:** Pricing-service writes to a shared Redis cache; consumers read from cache:

```
pricing-service (Go):
  - On schedule (every 5s): query DB for latest prices
  - Write to Redis: SET prices:latest JSON TTL=10s
  - Write per-instrument: SET prices:instrument:{id} JSON TTL=10s
  - Still publish to RabbitMQ for downstream analytics

Trade Workers / Order Intake:
  - Read from Redis: GET prices:latest  (~0.5ms vs 35ms HTTP)
  - Fallback to HTTP call if cache miss
```

```go
// pricing-service: cache refresh loop (new)
func refreshPriceCache(ctx context.Context, db *gorm.DB, redis *redis.Client) {
    ticker := time.NewTicker(5 * time.Second)
    for {
        select {
        case <-ctx.Done():
            return
        case <-ticker.C:
            var prices []price
            db.Where("Timestamp = (?)",
                db.Table("Pricing").Select("max(Timestamp)")).Find(&prices)

            data, _ := json.Marshal(pricesResult{Results: prices})
            redis.Set(ctx, "prices:latest", data, 10*time.Second)

            for _, p := range prices {
                pData, _ := json.Marshal(p)
                redis.Set(ctx, fmt.Sprintf("prices:instrument:%d", p.InstrumentId),
                    pData, 10*time.Second)
            }
        }
    }
}
```

**Impact at 100x:**
- Eliminates ~15,000 HTTP calls/day to pricing-service from trade workers
- Reduces pricing-service DB load from query-per-request to 1 query/5s
- Sub-millisecond price lookups in the hot trade execution path


### 5. Long Trade Processing Redesign

**Current:** `ProcessLongRunningTransactions()` loads ALL open trades into memory,
iterates them one by one, and executes them in a single massive transaction.
At 100x volume with longer-lived Bitcoin positions, this becomes catastrophic.

**Proposed:** Partitioned, incremental processing:

```
BEFORE (current):
  Engine scheduler (every 60s)
    -> POST /v1/trade/long/process
    -> Loads ALL open trades (could be 100K+ at 100x)
    -> Single DB transaction for all closures
    -> 4-13 seconds per batch (already observed)

AFTER (proposed):
  Scheduler (every 10s)
    -> Publishes "process-long-trades" event to queue
    -> N workers each claim a PARTITION of trades (by accountId hash)
    -> Each worker processes max 100 trades per batch
    -> Independent transactions per trade (no cascading rollback)
```

```csharp
// NEW: Partitioned Long Trade Worker
public class LongTradeWorker : BackgroundService
{
    private readonly int _partitionId;
    private readonly int _totalPartitions;
    private const int BatchSize = 100;

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            var trigger = await _consumer.WaitForTriggerAsync(ct);

            // Only process trades belonging to this partition
            var openTrades = await _db.Trades
                .Where(t => !t.TradeClosed)
                .Where(t => t.AccountId % _totalPartitions == _partitionId)
                .OrderBy(t => t.TimestampClose)
                .Take(BatchSize)
                .ToListAsync(ct);

            foreach (var trade in openTrades)
            {
                await using var tx = await _db.Database
                    .BeginTransactionAsync(IsolationLevel.ReadCommitted, ct);
                try
                {
                    await ProcessSingleTrade(trade, ct);
                    await _db.SaveChangesAsync(ct);
                    await tx.CommitAsync(ct);
                }
                catch (Exception ex)
                {
                    await tx.RollbackAsync(ct);
                    _logger.LogError(ex, "Failed trade {Id}", trade.Id);
                    // Individual failure doesn't block other trades
                }
            }
        }
    }
}
```

**Benefits:**
- No single mega-transaction (eliminates the 13-second p99 we observed)
- Individual trade failures are isolated (no cascading rollback)
- Horizontally scalable (10 partitions = 10 workers = 10x throughput)
- Overdue trade closure happens in parallel across partitions


### 6. Connection Pooling & Database Access Patterns

**Current problems observed in production:**
- `easyTradeManager`: 603K CONNECTs = 603K SELECTs (connect-per-query)
- `broker-service`: 418 ROLLBACKs from IDENTITY_INSERT bug
- Max outlier: 24.8 seconds (lock wait)

**Proposed fixes:**

```yaml
# Connection pool configuration (per service)
broker-service:
  connectionString: "...;Max Pool Size=50;Min Pool Size=10;Connection Lifetime=300;"
  # EF Core: use DbContextPool for connection reuse
  services.AddDbContextPool<BrokerDbContext>(options => ..., poolSize: 128);

easyTradeManager:
  connectionString: "...;Max Pool Size=100;Min Pool Size=20;Connection Lifetime=300;"
  # Fix: reuse connections (currently opens/closes per query)

pricing-service (Go/GORM):
  # Configure underlying sql.DB pool
  sqlDB.SetMaxOpenConns(50)
  sqlDB.SetMaxIdleConns(20)
  sqlDB.SetConnMaxLifetime(5 * time.Minute)
```

**Total connection budget at 100x:**

| Service | Pods | Pool Size | Max Connections |
|---------|------|-----------|-----------------|
| Trade Workers (Bitcoin buy) | 20 | 50 | 1,000 |
| Trade Workers (Bitcoin sell) | 20 | 50 | 1,000 |
| Trade Workers (legacy) | 5 | 30 | 150 |
| Long Trade Workers | 10 | 30 | 300 |
| Query Service (read replica) | 5 | 50 | 250 |
| easyTradeManager | 3 | 100 | 300 |
| **Total to Primary** | — | — | **~2,750** |
| **Total to Read Replica** | — | — | **~250** |

SQL Server `max worker threads` should be set to 4,096 (from default 256 on most configs).


### 7. Horizontal Pod Autoscaling (HPA)

**Current:** Single pod per service, no autoscaling configured.

**Proposed HPA configuration:**

```yaml
# Broker-service / Order Intake HPA
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: order-intake-hpa
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: order-intake
  minReplicas: 3
  maxReplicas: 15
  metrics:
  - type: Resource
    resource:
      name: cpu
      target:
        type: Utilization
        averageUtilization: 65
  - type: Resource
    resource:
      name: memory
      target:
        type: Utilization
        averageUtilization: 75
  behavior:
    scaleUp:
      stabilizationWindowSeconds: 30
      policies:
      - type: Pods
        value: 4
        periodSeconds: 60
    scaleDown:
      stabilizationWindowSeconds: 300

---
# Trade Execution Workers HPA (KEDA - queue-depth based)
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: trade-worker-bitcoin-buy
spec:
  scaleTargetRef:
    name: trade-worker-bitcoin-buy
  minReplicaCount: 5
  maxReplicaCount: 30
  triggers:
  - type: rabbitmq
    metadata:
      queueName: orders.bitcoin.buy
      host: amqp://rabbitmq:5672
      mode: QueueLength
      value: "50"  # Scale up when >50 messages pending per pod
```

**Resource limits (revised for 100x):**

| Service | CPU Request | CPU Limit | Memory Request | Memory Limit |
|---------|------------|-----------|----------------|--------------|
| Order Intake | 100m | 500m | 256Mi | 512Mi |
| Trade Worker (Bitcoin) | 200m | 1000m | 512Mi | 1Gi |
| Trade Worker (Legacy) | 100m | 500m | 256Mi | 512Mi |
| Long Trade Worker | 150m | 750m | 512Mi | 1Gi |
| Query Service | 100m | 500m | 256Mi | 512Mi |
| Pricing Service | 50m | 300m | 64Mi | 128Mi |
| Redis | 200m | 1000m | 512Mi | 1Gi |
| MSSQL Primary | 4000m | 8000m | 8Gi | 16Gi |
| MSSQL Read Replica | 2000m | 4000m | 4Gi | 8Gi |


### 8. Dedicated Bitcoin Infrastructure

**Rationale:** Bitcoin's 100x volume dwarfs existing stock traffic. Isolating it
prevents Bitcoin load from degrading the existing stock trading experience.

```
                    +--------------------+
                    |   API Gateway      |
                    | (route by asset)   |
                    +--------+-----------+
                             |
              +--------------+--------------+
              |                             |
    +---------v---------+        +---------v---------+
    | Bitcoin Order      |        | Legacy Order      |
    | Intake (dedicated) |        | Intake (existing) |
    +--------+----------+        +--------+----------+
             |                             |
    +--------v----------+        +--------v----------+
    | orders.bitcoin.*  |        | orders.legacy.*   |
    | (dedicated vhost) |        | (original queues) |
    +--------+----------+        +--------+----------+
             |                             |
    +--------v----------+        +--------v----------+
    | Bitcoin Workers   |        | Legacy Workers    |
    | (20 pods, own DB  |        | (5 pods, shared   |
    |  connection pool) |        |  connection pool) |
    +--------+----------+        +--------+----------+
             |                             |
             +-------------+---------------+
                           |
                  +--------v---------+
                  |  MSSQL Primary   |
                  | (partitioned by  |
                  |  instrument type)|
                  +------------------+
```

**Isolation benefits:**
- Bitcoin queue backlog doesn't block stock order processing
- Bitcoin worker failures/crashes don't affect stock trading SLOs
- Independent scaling policies (Bitcoin: aggressive, Stocks: conservative)
- Circuit breaker between domains (if Bitcoin DB partition is slow, stocks unaffected)
- Independent monitoring, alerting, and SLOs per asset class


---

## Infrastructure Changes Required

### New Components

| Component | Technology | Purpose |
|-----------|-----------|---------|
| Order Intake Service | .NET 8 (minimal API) | Accept orders, validate, enqueue |
| Trade Execution Workers | .NET 8 (BackgroundService) | Consume orders, execute DB transactions |
| Long Trade Workers | .NET 8 (BackgroundService) | Partitioned processing of open positions |
| Query Service | .NET 8 (read-only API) | Serve trade history, balances (from replica) |
| Redis | Redis 7.x | Price cache, order status cache |
| MSSQL Read Replica | SQL Server 2022 | Always-On async replica for read traffic |
| KEDA | KEDA 2.x | Queue-depth based autoscaling for workers |

### Modified Components

| Component | Change |
|-----------|--------|
| broker-service | Becomes Order Intake (strip execution logic to workers) |
| pricing-service | Add Redis cache writer, remove per-request RabbitMQ publish |
| engine | Replace HTTP scheduler with queue-based trigger |
| RabbitMQ | Add partitioned queues, virtual hosts for isolation |
| MSSQL Primary | Enable RCSI, partition Trades table, tune for writes |
| Helm chart | Add HPAs, KEDA ScaledObjects, Redis, read replica |

### Removed Anti-Patterns

| Anti-Pattern | Fix |
|--------------|-----|
| HighCpuUsage middleware (chaos flag in prod) | Disable flag; remove middleware from production image |
| IDENTITY_INSERT bug | Let EF Core handle identity columns (remove explicit Id set) |
| Connect-per-query in easyTradeManager | Use DbContextPool with persistent connections |
| Load-all-trades in ProcessLongRunningTransactions | Partitioned batch processing with size limits |
| Fire-and-forget notifications (Task.Run) | Publish to notification queue instead |

---

## Capacity Model

### Throughput Targets

| Metric | Current | Target (100x) | Architecture Capacity |
|--------|---------|---------------|----------------------|
| Orders/min (total) | 367 | 36,700 | 60,000 (with 20 workers) |
| Orders/sec (peak) | ~10 | ~1,000 | ~1,500 |
| DB writes/sec | 19 | 1,900 | 3,000 (with pooling + RCSI) |
| DB reads/sec | 19 | 1,900 | Offloaded to replica + cache |
| Price lookups/sec | 0.4 | 40 | ~10,000 (Redis, <1ms) |
| Long trade processing | 1,437/day (one batch) | 143,700/day | Continuous (10 workers) |

### Latency Targets

| Operation | Current p50 | Current p99 | Target p50 | Target p99 |
|-----------|-------------|-------------|------------|------------|
| Order submission | 80ms | 1,097ms | <10ms | <50ms |
| Order execution (async) | N/A | N/A | <100ms | <500ms |
| Trade history query | 153ms | N/A | <50ms | <200ms |
| Price lookup | 35ms (HTTP) | N/A | <1ms | <5ms |
| Long trade processing | 4,054ms | 13,846ms | <200ms | <1,000ms |


---

## Migration Strategy

The redesign is implemented incrementally, maintaining backward compatibility at every step.

### Phase 1: Fix Blockers (Week 1-2) — No Architecture Change

These are code fixes to the existing architecture:

1. **Fix IDENTITY_INSERT bug** in `Trade.cs` / `TradeService.cs`
   - Remove explicit `Id` assignment in `Trade.QuickTrade()` and `Trade.LongTrade()`
   - Configure EF Core: `modelBuilder.Entity<Trade>().Property(t => t.Id).ValueGeneratedOnAdd()`

2. **Disable HighCpuUsage feature flag**
   - `curl -X PUT "http://feature-flag-service/v1/flags/HighCpuUsage/" -d '{"enabled": false}'`
   - Remove `app.UseMiddleware<HighCpuUsageMiddleware>()` from production build

3. **Fix connection pooling in easyTradeManager**
   - Ensure connection string includes `Max Pool Size=100;Min Pool Size=20`
   - Verify `using` statements aren't disposing connections prematurely

4. **Set resource limits** on all pods (apply values.yaml to production)

5. **Enable RCSI** on TradeManagement database

### Phase 2: Add Caching & Read Replica (Week 3-4)

1. Deploy **Redis** (single instance or cluster)
2. Modify **pricing-service** to write prices to Redis on a 5s schedule
3. Deploy **MSSQL read replica** with Always-On async replication
4. Split **trade history queries** (GET endpoints) to read from replica
5. Modify **broker-service** to read prices from Redis (fallback to HTTP)

### Phase 3: Introduce Message Broker & Workers (Week 5-7)

1. Configure **RabbitMQ** with new queues:
   - `orders.bitcoin.buy`, `orders.bitcoin.sell`
   - `orders.legacy.buy`, `orders.legacy.sell`
   - `orders.long.process`
   - `orders.results`
2. Create **Order Intake Service** (refactored from broker-service)
   - Accepts HTTP requests, validates, publishes to queue
   - Returns order acknowledgement with tracking ID
3. Create **Trade Execution Workers**
   - Consume from order queues
   - Execute full trade transaction against primary DB
4. Deploy **KEDA** for queue-depth based autoscaling
5. Implement **order status tracking** (Redis + orders.results queue)

### Phase 4: Partition & Isolate Bitcoin (Week 8-9)

1. **Partition Trades table** by instrument type
2. Set up **dedicated RabbitMQ vhost** for Bitcoin queues
3. Configure **separate HPA policies** for Bitcoin vs. legacy workers
4. Add **circuit breakers** between Bitcoin and legacy paths
5. Implement **rate limiting** in API gateway per asset class

### Phase 5: Load Test & Go-Live (Week 10-12)

1. **Canary deployment** with synthetic Bitcoin load (1% traffic)
2. Ramp to 10x → monitor DB connections, queue depth, latency
3. Ramp to 50x → verify HPA scaling behavior
4. Ramp to 100x → confirm SLO adherence under full load
5. **Go-live** with progressive traffic ramp and automated rollback

---


## Observability & SLOs

### Proposed SLOs for Bitcoin Trading

| SLO | Target | Measurement |
|-----|--------|-------------|
| Order acceptance availability | 99.95% | % of non-5xx responses from Order Intake |
| Order execution success rate | 99.5% | % of queued orders successfully executed |
| Order execution latency (p95) | <500ms | Time from queue entry to DB commit |
| End-to-end order latency (p99) | <2s | Time from user submission to execution confirmation |
| Long trade processing freshness | <30s | Max age of unprocessed overdue trade |
| Price staleness | <10s | Max age of cached price data |

### Key Metrics to Monitor

```yaml
# KEDA/HPA scaling indicators
- rabbitmq_queue_messages{queue="orders.bitcoin.buy"}  # target: <50/pod
- rabbitmq_queue_messages{queue="orders.bitcoin.sell"} # target: <50/pod

# Database health
- mssql_connections_active / mssql_connections_max     # target: <80%
- mssql_lock_wait_time_ms                             # target: <100ms p99
- mssql_transactions_per_sec                          # capacity indicator

# Application health
- trade_execution_duration_seconds{quantile="0.95"}   # target: <0.5s
- trade_execution_errors_total                        # rate: <0.5%
- order_intake_duration_seconds{quantile="0.99"}      # target: <0.05s
- redis_cache_hit_ratio{cache="prices"}               # target: >99%

# Business metrics
- trades_completed_total{asset_class="bitcoin"}       # throughput
- trades_failed_total{asset_class="bitcoin",reason=*} # error breakdown
```

---

## Risk Assessment

| Risk | Likelihood | Impact | Mitigation |
|------|-----------|--------|------------|
| MSSQL still bottlenecks at 100x | Medium | High | Phase 2 read replica + RCSI first; monitor. If needed, move to PostgreSQL with Citus for horizontal writes |
| Message loss in RabbitMQ | Low | Critical | Durable queues + publisher confirms + dead-letter exchange |
| Price cache staleness causes bad trades | Medium | High | TTL-based invalidation + fallback to HTTP; validate price age before execution |
| Migration breaks existing stock trading | Medium | High | Feature flags for new path; run old + new in parallel during migration |
| Workers process same order twice | Low | High | Idempotency key on OrderId; unique constraint on (OrderId) in Trades table |
| HPA scales too slowly for Bitcoin spikes | Medium | Medium | Pre-scale before known events; set aggressive scale-up policy (4 pods/min) |

---

## Alternative Considered: Full Event Sourcing

For a higher-ambition redesign, the trade domain could be modeled as an event-sourced
system where every state change (order placed, validated, price locked, executed, settled)
is an immutable event. This would provide:

- Perfect audit trail for regulatory compliance
- Replay capability for reconciliation
- Natural separation of command and query models

**Why not now:** Event sourcing requires significant domain modeling effort, new
infrastructure (event store like EventStoreDB or Kafka), and retraining of the team.
The CQRS + message broker approach proposed here captures 80% of the benefit at 20%
of the complexity, and can evolve toward full event sourcing later if needed.

---

## Summary of New Components

```
BEFORE (5 stateful services + 1 DB):
  frontend -> reverseproxy -> broker-service -> MSSQL
                           -> pricing-service -> MSSQL
                           -> engine -> broker-service

AFTER (decomposed, scaled, cached):
  frontend -> API gateway -> Order Intake (3-15 pods, stateless)
                          -> Query Service (3-5 pods, reads from replica)
                          -> pricing-service (2-3 pods, cache writer)

  RabbitMQ -> Trade Workers (5-30 pods per queue, writes to primary)
           -> Long Trade Workers (3-10 pods, partitioned)
           -> Notification Workers (2-3 pods)

  Redis: price cache + order status cache
  MSSQL Primary: writes only, RCSI, partitioned, pooled connections
  MSSQL Replica: reads only, async replication
```

**Total pod count at steady state:** ~40-60 pods (vs. current ~15)
**Total pod count at peak 100x:** ~80-120 pods (auto-scaled)
**Estimated infrastructure cost increase:** 3-5x (justified by 100x revenue from Bitcoin)

---

## Next Steps

1. Review and approve this architecture proposal
2. Begin Phase 1 (bug fixes) immediately — no architecture change needed
3. Provision Redis and read replica in staging environment
4. Prototype Order Intake + single Trade Worker in a feature branch
5. Establish Bitcoin SLO baselines with synthetic load test

---

*Document generated from production analysis via Bluebox (conversation: f0efe823-aa54-4a19-8d86-373ebdffbe95)*
*Based on 24h production telemetry captured June 17, 2026*
