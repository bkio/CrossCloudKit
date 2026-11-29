# Changelog

Package versions are assigned by CI on every push to `main` as `yyyy.MM.dd.<run number>` (see `.github/workflows/tests.yml`).
Entries below are listed under the next version, which is `<push date>.79` if no other run starts first.

## Unreleased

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

### Documented
- **`FileServiceBasic` root directory.** The constructor already takes `basePath` (since it was introduced); everything (buckets, `.metadata`,
  `.tokens`) is stored under `{basePath}/CrossCloudKit.File.Basic/`, and the system temp directory (`$TMPDIR`) is used only when `basePath` is null.
  No API change: the parameter is now documented and covered by `CustomBasePath_ShouldStoreEverythingUnderItAndNothingUnderTemp`.
  Consumers that want a fixed location must pass `basePath` (ReflectiveForms' `RfBuilder` passes none).

### Fixed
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
