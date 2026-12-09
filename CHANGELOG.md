# Changelog

Package versions are assigned by CI on every push to `main` as `yyyy.MM.dd.<run number>` (see `.github/workflows/tests.yml`).
Changes not yet published are listed under "Unreleased" (the "Generate version number" step of the publishing run prints the exact
number). **Every** `CrossCloudKit.*` package is packed and published at that one version, and the workflow refuses to publish a partial set.

## Unreleased

### Fixed
- **`DatabaseServiceBasic`: paginated scans repeated some items and missed others** once a table had more than one page
  (`ScanTablePaginatedAsync` and `ScanTableWithFilterPaginatedAsync`; a regression in `2026.12.1.83`). The scan collected items in a
  `ConcurrentBag`, whose order depended on the threads the file reads resumed on, while the page token is an offset into a fresh scan.
  Scans now return items in the ordinal order of their file names, the same on every call. An offset token still shifts if items are
  added or removed between two pages. Other providers are unchanged.
  Test: `PagedScanTests.Pages_of_a_scan_list_every_item_exactly_once`.

## 2026.12.1.83

Run 81 (the first commit of the hang fix) published nothing: 14 of its new shared database tests failed on the real DynamoDB and the
remote MongoDB (attribute order, fixed 30 s limit; both test problems, fixed in the tests), and the workflow publishes only when 10 or
fewer tests fail. Run 82 had one failing test (a Mongo timing test, see below) and packed all 26 packages, but its new pack guard
looked for file names with the un-normalized version and stopped the release (fixed). Run 83 published.

### Added
- **Credentials without long-lived keys** (items for CloudShell / SSO / IAM roles / ECS task roles):
  - `DatabaseServiceAWS(AWSCredentials credentials, string region, IMemoryService, Action<string>? = null, string? serviceUrl = null)`
    for session, assumed-role or SSO credentials.
  - `DatabaseServiceAWS(IAmazonDynamoDB client, IMemoryService, Action<string>? = null)`: bring your own, caller-owned client (never disposed by the service).
  - `DatabaseServiceAWS.CreateWithDefaultCredentials(region, memoryService, errorAction, serviceUrl)`: AWS SDK default chain
    (env vars, `AWS_PROFILE` / SSO profile, CloudShell, ECS task role, EC2 role).
  - `FileServiceAWS(AWSCredentials, region, serviceUrl = null)`, `FileServiceAWS(AmazonS3Client, region)` (caller-owned) and
    `FileServiceAWS.CreateWithDefaultCredentials(region, serviceUrl = null)`. `serviceUrl` points at an S3 emulator and uses path-style addressing.
  - Same "bring your own client" option for the other providers: `DatabaseServiceGC(DatastoreDb, IMemoryService, Action<string>? = null)`,
    `DatabaseServiceMongo(IMongoClient, string database, IMemoryService, Action<string>? = null)`,
    `FileServiceGC(string projectId, StorageClient, ServiceAccountCredential? signingCredential, Action<string>? errorAction)`
    (both trailing parameters are required so existing `new FileServiceGC(project, null)` calls stay unambiguous).
  - Existing constructors are unchanged. `Database.AWS` and `File.AWS` now reference `AWSSDK.SSO` / `AWSSDK.SSOOIDC` (needed by SSO profiles);
    this raises the resolved `AWSSDK.Core` to >= 4.0.103 (still 4.x).
  - Note for callers: passing a bare `null` literal as the first argument of the new `IAmazonDynamoDB` / `AWSCredentials` / `IMongoClient`
    overloads can be ambiguous with the string overloads; cast the null.
  - Tests: `DatabaseServiceAWS_WithSessionCredentials_ShouldReadAndWrite`, `..._WithInjectedClient_ShouldWorkAndLeaveClientUndisposed`,
    `..._WithDefaultCredentialChain_ShouldReadAndWrite` (DynamoDB Local), `FileServiceAWSCredentialTests` (local fake S3 endpoint asserting
    the session token and path-style addressing), plus mock-based ownership tests for the Mongo, GC and File.GC injected clients.

- **`TableNamePrefix`** on every database provider (implemented once in `DatabaseServiceBase`): an optional prefix applied to every table a
  service creates, including its system (registry) table, so several applications can share one account/database.
  `new DatabaseServiceAWS(...) { TableNamePrefix = "rf-" }`. Default is `null` (unchanged behaviour). Tables are still addressed by their logical
  name; `GetTableNamesAsync` returns only this instance's tables (prefix stripped) and never a system table. The prefix accepts letters, digits,
  `_ - .`, and must be set before the first operation. Backup and restore only touch the instance's own tables and store logical table names
  (a backup can be restored into another prefix). Tests: `TableNamePrefix_ShouldIsolateTablesAndSystemRegistry`,
  `TableNamePrefix_ShouldBeValidatedAndLockedAfterFirstUse` (all providers),
  `DatabaseServiceAWS_WithTableNamePrefix_ShouldPrefixEveryDynamoDbTableIncludingTheSystemTable` (raw `ListTables`),
  `TakeBackupThenRestore_WithTableNamePrefix_ShouldOnlyTouchOwnTablesAndStoreLogicalNames`.
  Behaviour note: `GetTableNamesAsync` of an unprefixed service now also hides the system tables of other prefixes.

### Changed
- **`DatabaseServiceAWS` clients that the service creates itself pin the SDK's standard retry mode and allow 14 retries** (`RetryMode = Standard`,
  `MaxErrorRetry = 14`), so one dropped connection or throttled request does not fail a write that a retry completes. The AWS SDK 4.0.4.1 default is
  already `Standard` with 10 retries; what changes is 14 retries (backoff is capped at 20 s, so a persistent outage now takes up to ~1 minute longer to
  surface as a failure) and that the mode can no longer be switched to legacy/adaptive by `AWS_RETRY_MODE` or the shared config file. A client
  injected through `DatabaseServiceAWS(IAmazonDynamoDB, ...)` keeps the caller's configuration. As with any retried request, a request whose response
  was lost can have been applied once already (an `IncrementAttributeAsync` can count twice, a conditional put can report `Conflict` for an item it
  just wrote); that already held with the default of 10 retries. Tests: `ClientsCreatedByTheService_ShouldUseStandardRetryModeWithFifteenAttempts`,
  `AClientInjectedByTheCaller_ShouldKeepTheCallersRetryConfiguration`.

### CI
- The pack step now fails (before anything is published) unless **every** shippable `CrossCloudKit.*` project is in the package list and exactly one
  package per project was produced, so a release can no longer silently miss packages (2026.11.29.79 / .80 incidents: `Memory.Basic`, `Utilities.Common`).
  NuGet writes the *normalized* version into the file names (`2026.12.01.82` becomes `...2026.12.1.82.nupkg`), and the guard searches for that form.
- Known flaky test, not understood: `RfNewEntityUpserts_FreshTables_16Writers` on the remote shared MongoDB of the CI (twice 0 of 16 writers done at the limit while the
  sequential run took 16.6 s; the 32-writer and 4-thread variants pass). It never fails locally (24 of 24 direct runs, 24 of 24 through a latency proxy with two
  concurrent processes; the profiler shows the minimum number of `createCollection` commands). It cannot block a release on its own (the gate is more than 10 failures).

### Documented
- **`FileServiceBasic` root directory.** The constructor already takes `basePath` (since it was introduced); everything (buckets, `.metadata`,
  `.tokens`) is stored under `{basePath}/CrossCloudKit.File.Basic/`, and the system temp directory (`$TMPDIR`) is used only when `basePath` is null.
  No API change: the parameter is now documented and covered by `CustomBasePath_ShouldStoreEverythingUnderItAndNothingUnderTemp`.
  Consumers that want a fixed location must pass `basePath` (ReflectiveForms' `RfBuilder` passes none).

### Fixed
- **Concurrent writers hang ("0 of 64 completed" with ReflectiveForms, N >= 6 writers).** Two independent defects, both of the
  "thread-affine OS mutex vs. async" kind that 2026.11.30.80 fixed for the publish path only. Found and fixed with stack and lock-table evidence:
  1. **`FileSystemUtilities.WriteToFileEnsureWrittenToDisk` was `WriteToFileEnsureWrittenToDiskAsync(...).Wait()`**, and
     `MemoryServiceBasic` (lock files), `PubSubServiceBasic` and `VectorServiceBasic` call it **inside a named OS mutex**. The async write
     needs a free thread (the caller's synchronization context, or a pool thread) to complete. When every thread that could run it was itself
     parked on that mutex, the holder waited for a thread that was waiting for the holder: nothing finished. The lock table showed RF's global id
     counter (`indexes` / `Id:last_entity_index`) taken and never released; the stacks showed one thread in
     `MemoryScopeMutex.LockAsync > MemoryMutexLock > SaveMutexData > WriteToFileEnsureWrittenToDisk > Task.Wait()` and every other thread in
     `AutoMutex..ctor > WaitOne` (`MemoryServiceBasic.CreateMutex`). It is store independent (Basic and DynamoDB Local alike) because it is in
     the lock layer. It is also why the hang depends on how many threads the host has and not on the number of cores of the machine: a container
     CPU quota, `DOTNET_PROCESSOR_COUNT`, a UI / ASP.NET-classic / test-runner context all shrink it. With real ReflectiveForms (package
     2026.1002.45, `PutOneAsync`) and the pool's thread budget cut with `DOTNET_PROCESSOR_COUNT`: 2 threads hung at 8, 16 and 32 writers (2 to 11 of
     48-64 entities done after 20-41 s); 3 threads at 4 and 16; 4 threads at 32 (all on Basic). After the fix every combination of 2, 3, 4, 6 and 24
     threads x 4, 8, 16, 32 writers finishes: 0.7-0.9 s for 48 entities on Basic, 2-4 s for 64 entities on DynamoDB Local (1.25.1 and 3.3.2), with the
     debug panel on and off and with RF's warm-up scan and title-uniqueness scans on. Throughput does not grow with the number of writers (N = 1, 4
     and 32 all take about 1 s for 64 entities): every create still goes through RF's one global id counter lock and fsync'ed lock files.
     **What reproduces it (old code, real RF `PutOneAsync`, DynamoDB Local 1.25.1 and Basic):** the hang appears when the number of in-flight
     writers outgrows the threads available to run them. With the pool minimum at 4 (`DOTNET_PROCESSOR_COUNT=4`) and `Parallel.ForEachAsync`:
     N = 1, 2, 4, 5 finish in 1-2 s and N = 6, 7, 8, 16, 32 hang with 0 of 64 completed (on Basic N = 6 still squeaks through in 2.5 s and
     N >= 7 hangs). That is the pattern in the QA report. Callers that block a pool thread per write (`Parallel.For`, `Task.Run(... .GetAwaiter().GetResult())`,
     which use about 2 threads per writer) or `Parallel.ForEachAsync` hit the same wall at the default 24-thread pool, at N = 32 (31 threads parked in
     `MemoryMutexLock > AutoMutex..ctor > WaitOne`, 4 poll threads parked on the PubSub topic mutex, 0 of 48 done after 40 s); at a pool minimum of 12 at N = 16;
     at 8 at N = 12-16. After the fix every one of 144 combinations (pool minimum 2, 4, 6, 8, 12, 24 x 4, 6, 8, 12, 16, 32 writers x four caller
     patterns, Basic) completes 48/48 in at most 6 s, the DynamoDB Local runs of the old-code hangs complete in about 1 s, and four processes x three
     workers contending for one lock-protected file still produce exactly the expected count (720 of 720, as before the change).
     **A lead on the 24-core case, not a conclusion:** with a second process subscribed (async handler) to RF's entity-changed topic, the old code
     stalled at the default 24-thread pool in 5 of 10 runs at N = 6-8 (35-40 of 48 entities done after 40-60 s; N = 1 and 5 were fine); the fixed code
     finished 5 of 5 (N = 1, 5, 6, 8, 16) in a single pass. It is consistent with the PubSub poll bug above (a poll in the subscriber process leaking the
     topic mutex that the writers' `PublishAsync` then blocks on), but I did not capture stacks for it and did not repeat the fixed-code runs.
     **Not established:** why QA's 24-core box needed only N = 6 to hang. A threshold of 6 matches an effective pool of about 4 threads (a container CPU
     quota, a restricted host) or callers that block threads, not 24 free threads. If a hang remains on the fixed build, capture
     `dotnet-stack report -p <pid>`, `Environment.ProcessorCount`, `ThreadPool.GetMinThreads` / `ThreadCount` / `PendingWorkItemCount`, and the files
     `*_mutex.json` in `<temp>/CrossCloudKit.Memory.Basic`.
     - `WriteToFileEnsureWrittenToDisk` is now plain synchronous I/O (no task, no continuation, no pool thread needed): a critical section must
       not depend on anybody else making progress.
     - New `ScopeLock` in Memory.Basic: an in-process gate per OS mutex name (shared by all `MemoryServiceBasic` instances of the process) is
       **awaited** by `MemoryMutexLock` / `MemoryMutexUnlock` (and waited synchronously by the other methods), and only then is the OS mutex taken
       for the synchronous critical section. In-process waiters no longer park pool threads on an OS mutex; the OS mutex only excludes other
       processes. Lock/unlock honour the caller's `CancellationToken` while waiting (they ignored it), and an unlock is never skipped
       because the token is already cancelled.
     - `MemoryScopeMutex`: the sync `CreateEntityScope` / `CreateMasterScope` / `Dispose` run on the thread pool (they deadlocked on the caller's
       synchronization context), internal awaits use `ConfigureAwait(false)`, unlock uses `CancellationToken.None` (a cancelled operation used to
       leave its lock taken until the 1 minute TTL on providers that honour the token), failures carry the status code.
     - `DatabaseServiceBasic.InternalScanTableUnsafeAsync`: `.Result` replaced by `await`.
  2. **`PubSubServiceBasic.PollForMessagesAsync` awaited the subscribers while holding the topic's OS mutex** (the same bug as the memory
     service had), and its 2 s timer started a new poll every tick even when the previous one had not finished. With a subscriber that yields,
     the mutex stayed owned by an idle pool thread, every `PublishAsync` on that topic (RF publishes on every create/update) blocked until the pool
     retired that thread (about 20 s) and every later tick parked one more thread behind it. The poll now reads and prunes the topic file inside
     the mutex, releases it, and only then delivers; ticks do not overlap. `DebugPanelCoordinator.EnsureServerRunningAsync` had the same await
     under a named mutex (one-time, at service construction): it now takes the mutex, starts the server and releases it in one synchronous block.
  - Tests (new). Verified to FAIL on the previous code and pass now (the whole new test set was run against the previous code):
    `SynchronousFileWriteTests.WriteToFileEnsureWrittenToDisk_OnAContextWithOneThread_ShouldNotDeadlock` (root cause, unit level; times out),
    `MemoryServiceBasicConcurrencyTests.EntityLocks_FromMoreTasksThanContextThreads_ShouldNotDeadlock` with 4 threads (0 of 240 locks completed),
    `PubSubServiceBasicPollingTests.PollingASubscriberThatYields_ShouldNotLeaveTheTopicMutexOwned` (publish blocked), and the shared database tests
    `RfNewEntityUpserts_{FreshTables_{8,16,32},ExistingTables_16}Writers_On4Threads_...` (Basic and DynamoDB Local; hang), plus
    `DatabaseServiceBasicLockFailureTests` (3 of 5), `ClientsCreatedByTheService_...` and `AFailedDynamoDbRequest_...`.
    Guards (they passed on the previous code at the default pool size, where nothing hangs): the shared database tests (Basic and DynamoDB Local)
    `RfNewEntityUpserts_{FreshTables,ExistingTables}_{8,16,32}Writers_ShouldCompleteAndMatchSequential` (ReflectiveForms' `PutOneAsync` sequence:
    increment of a global id counter, a caller-side mutex on the new id, PutItem, UpdateItem on `<entity>-peek-overview`, GetItem; ids must be exactly
    1..N and the rows must equal a sequential run) and their `..._On4Threads_...` variants, which run the writers on a context with only 4 threads
    (`LimitedThreadSyncContext`, in `CrossCloudKit.Memory.Tests.Common`). Rows are compared with their property names sorted (real DynamoDB returns an item's
    attributes in a different order from item to item), and the limit for the concurrent phase is 30 s or twice the sequential run plus 30 s, whichever is larger
    (a remote shared MongoDB needs seconds per operation). These pass on Basic, DynamoDB Local, Mongo and Redis locally and on real Google Datastore in CI.
  - **Stale locks.** `MemoryServiceBasic` locks live in files that outlive the process and expire after their 1 minute TTL. A run that was
    killed while hung leaves them behind (ReflectiveForms' per-entity `Id:<n>` locks included), and the next run on a fresh database
    (ids restart at 1) waits for them: this is the "finished after ~59 s" run. When verifying this release, wait 60 s or delete
    `<temp>/CrossCloudKit.Memory.Basic/*_mutex.json` between runs of the old and the new build.
- **The same classes of bug in the other services (audit of every shippable project).** Each item has a test; "fails before" means the new test was
  run against the previous code and failed.
  - **`FileServiceBasic.CopyFileAsync` lock-order cycle.** It locked the source bucket and then the destination bucket in argument order, so a copy A to B racing
    a copy B to A held one lock each and waited for the other until the 1 minute TTL (a stall of exactly the lock TTL; not part of QA's workload, which does not use files). The two bucket
    locks are now taken in a fixed (ordinal) order. Test: `FileServiceBasicLockOrderTests.CopyFile_InOppositeDirectionsAtTheSameTime_ShouldNotDeadlock`
    (fails before: 0 of 25 rounds in 25 s). No other place takes two locks; `DatabaseServiceBase` already orders them (documented hierarchy).
  - **Constructors deadlocked on a single-threaded `SynchronizationContext`** (UI thread, classic ASP.NET): the service constructors block on async code
    (`GetAwaiter().GetResult()`) whose awaits captured the caller's context, so the continuation was posted to the very thread that was blocked.
    Fixed with `ConfigureAwait(false)` in: `DebugPanelCoordinator` (hit **every** `*Basic` service constructor and `Dispose` while the debug panel is on, which is the
    default: Memory, Database, File, PubSub, Vector, LLM.Basic), `RedisCommonFunctionalities` (`MemoryServiceRedis`, `PubSubServiceRedis`),
    `DatabaseServiceBase.RegisterBackupSystem` (the `DatabaseServiceBackup` constructor) and the `IDistributedCache` / `IFileProvider` adapters
    (`MemoryServiceDistributedCache`, `FileServiceFileProvider`). ASP.NET Core and console apps have no such context and were not affected.
    Tests: `ServiceConstructionContextTests` (4 of 5 services fail before; the 5th depends on timing), `RedisServiceConstructionContextTests` (memory fails
    before; pub/sub depends on timing), `MemoryServiceDistributedCacheContextTests` (4 of 4 fail before), `DatabaseServiceBackupContextTests` (fails before).
  - **`MonitorBasedPubSub` (file notifications) fanned out one task and one `GetFileMetadataAsync` per file of the bucket, all at once, every 3 s cycle**, while holding
    the observation lock. It is now bounded to 16 concurrent requests; events are unchanged. Test:
    `MonitorBasedPubSubConcurrencyTests` (150 files: 150 simultaneous requests before, at most 16 now, all 150 events still published).
  - **MongoDB.** `TableExists` was the synchronous driver call `ListCollectionNames(...).Any()` wrapped in `Task.FromResult`: it parked a thread inside the operation's lock
    and could not be cancelled (no deadlock was observed from it); it is now truly asynchronous. A connection failure during table creation was swallowed into a bare `Failed to get table`; it now
    reaches the caller as the real exception (`TimeoutException: A timeout occurred after 1500ms selecting a server ...`). Failure messages of the Mongo and GC providers
    use `Exception.Describe()` like the others. Test: `PutItem_WhenTheServerIsUnreachable_ShouldReportTheRealExceptionNotAGenericMessage` (fails before; needs no server).
  - **Providers checked and found to need no change:** Redis as the lock service (fully async, no OS mutex; writers on 2- and 4-thread contexts completed with
    Mongo and Basic databases on old and new code), `PubSubServiceAWS` (cancellable poll loop with its own error handling), the debug panel's per-operation HTTP post
    (3000 RF creates: 40-42 s with it on vs 40 s off, thread pool unchanged), `Vector.Basic` (OS mutex, no awaits inside it). **Not run:** Google Cloud Datastore
    (`DatabaseServiceGC`, no emulator here; reviewed only: no blocking calls or OS mutexes of its own, locking goes through the shared base class).
  - MongoDB passes the new concurrency tests (`RfNewEntityUpserts_*`, `ConcurrentWrites_*`: 12 of 12 against a real Mongo 7); on the previous code its four
    4-thread variants fail like the other stores', because it takes its locks from the same `MemoryServiceBasic`.
- **Failures are reported, not thrown.** A lock that cannot be taken or released (memory service down, a lock file that cannot be written) used to
  escape every public `IDatabaseService` method as a thrown `Exception`. `DatabaseServiceBase` now returns `OperationResult.Failure` (500) such as
  `Could not acquire the lock for the operation: Exception: Memory service - Lock failed with: ... (503 ServiceUnavailable)`; if only the release
  fails, the result says the operation completed/failed and that its lock stays taken until the TTL. `OperationCanceledException` still propagates.
  Tests: `DatabaseServiceBasicLockFailureTests`.
- **Real exception type and message everywhere.** Error messages of `DatabaseServiceBasic`, `DatabaseServiceAWS`, `MemoryServiceBasic` and
  `PubSubServiceBasic` used `ex.Message` only. They now use `Exception.Describe()` (new, `CrossCloudKit.Utilities.Common`):
  `IOException: disk full <- UnauthorizedAccessException: ...`. `DatabaseServiceAWS` adds, for DynamoDB errors, the service error code, HTTP status
  and request id: `AmazonDynamoDBException: ... [AWS ErrorCode=ValidationException, StatusCode=400, RequestId=...]`.
  Tests: `ExceptionDescribeTests`, `AFailedDynamoDbRequest_ShouldReturnTheExceptionTypeAwsErrorCodeAndRequestId`.
- **Date-looking strings no longer come back as culture-formatted strings.** A string written as `"2026-01-09T10:00:00.0000000Z"` was parsed with
  Newtonsoft's default `DateParseHandling.DateTime` on read, became a Date token and then rendered as `"01/09/2026 10:00:00"`, so every unchanged row
  looked changed. All parses of stored data now use `JsonUtilities.ParseJObjectPreservingStrings` / `ParseJArrayPreservingStrings`
  (`DateParseHandling.None`): `DatabaseServiceBasic` item files, all 10 reads in `DatabaseServiceAWS`, `DatabaseServiceMongo.BsonToJObject`
  and the backup restore. GC already read strings as strings; its write side now stores a `DateTime` *token* as ISO text like the other providers
  (it used to store the culture format). `MemoryServiceBasic` was checked and already round-trips these strings byte-identically.
  Test: `PutItem_WithIsoDateStrings_ShouldRoundTripAsIdenticalStrings` (Get, GetItems, Scan; Z / offset / local / date-only / nested / array / Date token).
  Rows already stored as culture-formatted text stay as they are.
- **DatabaseServiceAWS: empty strings (`""`).** Writing an item that contained `""` failed (`Collection was modified; enumeration operation may not
  execute`, a bug in the `NullEmptyStrings` helper, which has been removed), and where it did not fail the value was nulled or dropped. DynamoDB has
  accepted empty strings for non-key attributes since 2020, so `""` is now stored and read back as `""`, like every other provider; tables are built with
  `isEmptyStringValueEnabled` so the SDK's document model does not drop them either. Test: `PutAndUpdateItem_WithEmptyStrings_ShouldRoundTripEmptyStrings`
  (top level, nested object, array; Put + Update + Get; all providers). Rows written earlier with a nulled `""` stay null.
- **Behaviour change, all providers: an empty-string key is rejected with `400 BadRequest`** (DynamoDB cannot store it; it used to fail with a 500, and
  Basic/GC/Mongo accepted it). Test: `Operations_WithEmptyStringKey_ShouldReturnBadRequest`.
- **MemoryServiceBasic: writers could hang forever after a handful of operations.**
  `MemoryServiceBasic` held a thread-affine, named OS mutex across `await PublishChangeNotificationAsync`. With a
  pub/sub service attached (`new MemoryServiceBasic(pubSubService)`) and a subscriber whose handler yields, the
  continuation resumed on another thread, `ReleaseMutex` failed (the failure was swallowed), the mutex stayed owned by
  a pool thread and every other writer on that scope blocked in `WaitOne()` ("The wait completed due to an abandoned
  mutex"). The mutex is now released on the acquiring thread before any publish is awaited (14 methods).
  Test: `MemoryServiceBasicConcurrencyTests.ConcurrentPublishingWrites_WithYieldingSubscriber_ShouldAllSucceed`.
- Added `ConcurrentWrites_OnDistinctKeys_{8,16}Writers_ShouldCompleteAndMatchSequential` to the shared database tests
  (runs on every provider). Plain database operations on distinct keys did not hang in CCK alone; these are guards.
