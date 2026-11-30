// Copyright (c) 2022- Burak Kara, MIT License
// See LICENSE file in the project root for full license information.

using System.Net;
using CrossCloudKit.Interfaces.Enums;
using CrossCloudKit.Interfaces.Records;
using CrossCloudKit.Utilities.Common;
using Newtonsoft.Json.Linq;
using System.Runtime.CompilerServices;

[assembly: InternalsVisibleTo("CrossCloudKit.Database.Tests.Common")]

namespace CrossCloudKit.Interfaces.Classes;

public abstract class DatabaseServiceBase(IMemoryService memoryService, string? databaseNameIfApplicable = null) : IDatabaseService
{
    internal readonly IMemoryService MemoryService = memoryService;

    private static JToken FromPrimitiveToJToken(Primitive primitive)
    {
        return primitive.Kind switch
        {
            PrimitiveKind.Double => primitive.AsDouble,
            PrimitiveKind.Boolean => primitive.AsBoolean,
            PrimitiveKind.Integer => primitive.AsInteger,
            PrimitiveKind.ByteArray => Convert.ToBase64String(primitive.AsByteArray),
            PrimitiveKind.String => primitive.AsString,
            _ => primitive.ToString()
        };
    }

    protected static void AddKeyToJson(JObject destination, string keyName, Primitive keyValue)
    {
        destination[keyName] = FromPrimitiveToJToken(keyValue);
    }

    /// <inheritdoc />
    public abstract bool IsInitialized { get; }

    public void SetOptions(DbOptions newOptions)
    {
        Options = newOptions ?? throw new ArgumentNullException(nameof(newOptions));
    }
    protected DbOptions Options { get; private set; } = new();

    /// <inheritdoc />
    public async Task<OperationResult<bool>> ItemExistsAsync(
        string tableName,
        DbKey key,
        ConditionCoupling? conditions = null,
        CancellationToken cancellationToken = default)
    {
        await EnsureReadyForOperation();
        tableName = ToPhysicalTableName(tableName);
        if (!IsKeyValid(key, out var keyError))
            return OperationResult<bool>.Failure(keyError, HttpStatusCode.BadRequest);
        return await WithEntityLockAsync(tableName, key, () => ItemExistsCoreAsync(tableName, key, conditions, cancellationToken), cancellationToken);
    }

    /// <inheritdoc cref="ItemExistsAsync"/>
    protected abstract Task<OperationResult<bool>> ItemExistsCoreAsync(
        string tableName,
        DbKey key,
        ConditionCoupling? conditions = null,
        CancellationToken cancellationToken = default);

    /// <inheritdoc />
    public async Task<OperationResult<JObject?>> GetItemAsync(
        string tableName,
        DbKey key,
        string[]? attributesToRetrieve = null,
        CancellationToken cancellationToken = default)
    {
        await EnsureReadyForOperation();
        tableName = ToPhysicalTableName(tableName);
        if (!IsKeyValid(key, out var keyError))
            return OperationResult<JObject?>.Failure(keyError, HttpStatusCode.BadRequest);
        return await WithEntityLockAsync(tableName, key, () => GetItemCoreAsync(tableName, key, attributesToRetrieve, cancellationToken), cancellationToken);
    }

    /// <inheritdoc cref="GetItemAsync"/>
    protected abstract Task<OperationResult<JObject?>> GetItemCoreAsync(
        string tableName,
        DbKey key,
        string[]? attributesToRetrieve = null,
        CancellationToken cancellationToken = default);

    /// <inheritdoc />
    public async Task<OperationResult<IReadOnlyList<JObject>>> GetItemsAsync(
        string tableName,
        DbKey[] keys,
        string[]? attributesToRetrieve = null,
        CancellationToken cancellationToken = default)
    {
        await EnsureReadyForOperation();
        tableName = ToPhysicalTableName(tableName);
        if (!IsKeyValid(keys, out var keyError))
            return OperationResult<IReadOnlyList<JObject>>.Failure(keyError, HttpStatusCode.BadRequest);
        return await WithLockAsync(async () => await CreateEntityMutexesAsync(tableName, keys, cancellationToken), () => GetItemsCoreAsync(tableName, keys, attributesToRetrieve, cancellationToken));
    }

    /// <inheritdoc cref="GetItemsAsync"/>
    protected abstract Task<OperationResult<IReadOnlyList<JObject>>> GetItemsCoreAsync(
        string tableName,
        DbKey[] keys,
        string[]? attributesToRetrieve = null,
        CancellationToken cancellationToken = default);

    /// <inheritdoc />
    public async Task<OperationResult<JObject?>> PutItemAsync(
        string tableName,
        DbKey key,
        JObject item,
        DbReturnItemBehavior returnBehavior = DbReturnItemBehavior.DoNotReturn,
        bool overwriteIfExists = false,
        CancellationToken cancellationToken = default)
    {
        await EnsureReadyForOperation();
        tableName = ToPhysicalTableName(tableName);
        if (!IsKeyValid(key, out var keyError))
            return OperationResult<JObject?>.Failure(keyError, HttpStatusCode.BadRequest);
        return await WithEntityLockAsync(tableName, key, () => PutItemCoreAsync(tableName, key, item, returnBehavior, overwriteIfExists, cancellationToken), cancellationToken);
    }

    /// <inheritdoc cref="PutItemAsync"/>
    protected internal abstract Task<OperationResult<JObject?>> PutItemCoreAsync(
        string tableName,
        DbKey key,
        JObject item,
        DbReturnItemBehavior returnBehavior = DbReturnItemBehavior.DoNotReturn,
        bool overwriteIfExists = false,
        CancellationToken cancellationToken = default);

    /// <inheritdoc />
    public async Task<OperationResult<JObject?>> UpdateItemAsync(
        string tableName,
        DbKey key,
        JObject updateData,
        DbReturnItemBehavior returnBehavior = DbReturnItemBehavior.DoNotReturn,
        ConditionCoupling? conditions = null,
        CancellationToken cancellationToken = default)
    {
        await EnsureReadyForOperation();
        tableName = ToPhysicalTableName(tableName);
        if (!IsKeyValid(key, out var keyError))
            return OperationResult<JObject?>.Failure(keyError, HttpStatusCode.BadRequest);
        return await WithEntityLockAsync(tableName, key, () => UpdateItemCoreAsync(tableName, key, updateData, returnBehavior, conditions, cancellationToken), cancellationToken);
    }

    /// <inheritdoc cref="UpdateItemAsync"/>
    protected abstract Task<OperationResult<JObject?>> UpdateItemCoreAsync(
        string tableName,
        DbKey key,
        JObject updateData,
        DbReturnItemBehavior returnBehavior = DbReturnItemBehavior.DoNotReturn,
        ConditionCoupling? conditions = null,
        CancellationToken cancellationToken = default);

    /// <inheritdoc />
    public async Task<OperationResult<JObject?>> DeleteItemAsync(
        string tableName,
        DbKey key,
        DbReturnItemBehavior returnBehavior = DbReturnItemBehavior.DoNotReturn,
        ConditionCoupling? conditions = null,
        CancellationToken cancellationToken = default)
    {
        await EnsureReadyForOperation();
        tableName = ToPhysicalTableName(tableName);
        if (!IsKeyValid(key, out var keyError))
            return OperationResult<JObject?>.Failure(keyError, HttpStatusCode.BadRequest);
        return await WithEntityLockAsync(tableName, key, () => DeleteItemCoreAsync(tableName, key, returnBehavior, conditions, cancellationToken), cancellationToken);
    }

    /// <inheritdoc cref="DeleteItemAsync"/>
    protected abstract Task<OperationResult<JObject?>> DeleteItemCoreAsync(
        string tableName,
        DbKey key,
        DbReturnItemBehavior returnBehavior = DbReturnItemBehavior.DoNotReturn,
        ConditionCoupling? conditions = null,
        CancellationToken cancellationToken = default);

    /// <inheritdoc />
    public async Task<OperationResult<JObject?>> AddElementsToArrayAsync(
        string tableName,
        DbKey key,
        string arrayAttributeName,
        Primitive[] elementsToAdd,
        DbReturnItemBehavior returnBehavior = DbReturnItemBehavior.DoNotReturn,
        ConditionCoupling? conditions = null,
        CancellationToken cancellationToken = default)
    {
        await EnsureReadyForOperation();
        tableName = ToPhysicalTableName(tableName);
        if (!IsKeyValid(key, out var keyError))
            return OperationResult<JObject?>.Failure(keyError, HttpStatusCode.BadRequest);
        return await WithEntityLockAsync(tableName, key, () => AddElementsToArrayCoreAsync(tableName, key, arrayAttributeName, elementsToAdd, returnBehavior, conditions, false, cancellationToken), cancellationToken);
    }

    /// <inheritdoc cref="AddElementsToArrayAsync"/>
    protected abstract Task<OperationResult<JObject?>> AddElementsToArrayCoreAsync(
        string tableName,
        DbKey key,
        string arrayAttributeName,
        Primitive[] elementsToAdd,
        DbReturnItemBehavior returnBehavior = DbReturnItemBehavior.DoNotReturn,
        ConditionCoupling? conditions = null,
        bool isCalledFromPostInsert = false,
        CancellationToken cancellationToken = default);

    /// <inheritdoc />
    public async Task<OperationResult<JObject?>> RemoveElementsFromArrayAsync(
        string tableName,
        DbKey key,
        string arrayAttributeName,
        Primitive[] elementsToRemove,
        DbReturnItemBehavior returnBehavior = DbReturnItemBehavior.DoNotReturn,
        ConditionCoupling? conditions = null,
        CancellationToken cancellationToken = default)
    {
        await EnsureReadyForOperation();
        tableName = ToPhysicalTableName(tableName);
        if (!IsKeyValid(key, out var keyError))
            return OperationResult<JObject?>.Failure(keyError, HttpStatusCode.BadRequest);
        return await WithEntityLockAsync(tableName, key, () => RemoveElementsFromArrayCoreAsync(tableName, key, arrayAttributeName, elementsToRemove, returnBehavior, conditions, cancellationToken), cancellationToken);
    }

    /// <inheritdoc cref="RemoveElementsFromArrayAsync"/>
    protected abstract Task<OperationResult<JObject?>> RemoveElementsFromArrayCoreAsync(
        string tableName,
        DbKey key,
        string arrayAttributeName,
        Primitive[] elementsToRemove,
        DbReturnItemBehavior returnBehavior = DbReturnItemBehavior.DoNotReturn,
        ConditionCoupling? conditions = null,
        CancellationToken cancellationToken = default);

    /// <inheritdoc />
    public async Task<OperationResult<double>> IncrementAttributeAsync(
        string tableName,
        DbKey key,
        string numericAttributeName,
        double incrementValue,
        ConditionCoupling? conditions = null,
        CancellationToken cancellationToken = default)
    {
        await EnsureReadyForOperation();
        tableName = ToPhysicalTableName(tableName);
        if (!IsKeyValid(key, out var keyError))
            return OperationResult<double>.Failure(keyError, HttpStatusCode.BadRequest);
        return await WithEntityLockAsync(tableName, key, () => IncrementAttributeCoreAsync(tableName, key, numericAttributeName, incrementValue, conditions, cancellationToken), cancellationToken);
    }

    /// <inheritdoc cref="IncrementAttributeAsync"/>
    protected abstract Task<OperationResult<double>> IncrementAttributeCoreAsync(
        string tableName,
        DbKey key,
        string numericAttributeName,
        double incrementValue,
        ConditionCoupling? conditions = null,
        CancellationToken cancellationToken = default);

    /// <inheritdoc />
    public async Task<OperationResult<(IReadOnlyList<string> Keys, IReadOnlyList<JObject> Items)>> ScanTableAsync(
        string tableName,
        CancellationToken cancellationToken = default)
    {
        await EnsureReadyForOperation();
        tableName = ToPhysicalTableName(tableName);
        return await WithMasterLockAsync(tableName, () => ScanTableCoreAsync(tableName, cancellationToken), cancellationToken);
    }

    /// <inheritdoc cref="ScanTableAsync"/>
    protected internal abstract Task<OperationResult<(IReadOnlyList<string> Keys, IReadOnlyList<JObject> Items)>> ScanTableCoreAsync(
        string tableName,
        CancellationToken cancellationToken = default);

    /// <inheritdoc />
    public async Task<OperationResult<(IReadOnlyList<string>? Keys, IReadOnlyList<JObject> Items, string? NextPageToken, long? TotalCount)>> ScanTablePaginatedAsync(
        string tableName,
        int pageSize,
        string? pageToken = null,
        CancellationToken cancellationToken = default)
    {
        await EnsureReadyForOperation();
        tableName = ToPhysicalTableName(tableName);
        return await WithMasterLockAsync(tableName, () => ScanTablePaginatedCoreAsync(tableName, pageSize, pageToken, cancellationToken), cancellationToken);
    }

    /// <inheritdoc cref="ScanTablePaginatedAsync"/>
    protected abstract Task<OperationResult<(IReadOnlyList<string>? Keys, IReadOnlyList<JObject> Items, string? NextPageToken, long? TotalCount)>> ScanTablePaginatedCoreAsync(
        string tableName,
        int pageSize,
        string? pageToken = null,
        CancellationToken cancellationToken = default);

    /// <inheritdoc />
    public async Task<OperationResult<(IReadOnlyList<string> Keys, IReadOnlyList<JObject> Items)>> ScanTableWithFilterAsync(
        string tableName,
        ConditionCoupling filterConditions,
        CancellationToken cancellationToken = default)
    {
        await EnsureReadyForOperation();
        tableName = ToPhysicalTableName(tableName);
        return await WithMasterLockAsync(tableName, () => ScanTableWithFilterCoreAsync(tableName, filterConditions, cancellationToken), cancellationToken);
    }

    /// <inheritdoc cref="ScanTableWithFilterAsync"/>
    protected abstract Task<OperationResult<(IReadOnlyList<string> Keys, IReadOnlyList<JObject> Items)>> ScanTableWithFilterCoreAsync(
        string tableName,
        ConditionCoupling filterConditions,
        CancellationToken cancellationToken = default);

    /// <inheritdoc />
    public async Task<OperationResult<(IReadOnlyList<string>? Keys, IReadOnlyList<JObject> Items, string? NextPageToken, long? TotalCount)>> ScanTableWithFilterPaginatedAsync(
        string tableName,
        ConditionCoupling filterConditions,
        int pageSize,
        string? pageToken = null,
        CancellationToken cancellationToken = default)
    {
        await EnsureReadyForOperation();
        tableName = ToPhysicalTableName(tableName);
        return await WithMasterLockAsync(tableName, () => ScanTableWithFilterPaginatedCoreAsync(tableName, filterConditions, pageSize, pageToken, cancellationToken), cancellationToken);
    }

    /// <inheritdoc cref="ScanTableWithFilterPaginatedAsync"/>
    protected abstract Task<OperationResult<(IReadOnlyList<string>? Keys, IReadOnlyList<JObject> Items, string? NextPageToken, long? TotalCount)>> ScanTableWithFilterPaginatedCoreAsync(
        string tableName,
        ConditionCoupling filterConditions,
        int pageSize,
        string? pageToken = null,
        CancellationToken cancellationToken = default);

    /// <inheritdoc />
    public async Task<OperationResult<IReadOnlyList<string>>> GetTableNamesAsync(CancellationToken cancellationToken = default)
    {
        await EnsureReadyForOperation();
        var own = await GetOwnPhysicalTableNamesAsync(cancellationToken);
        return !own.IsSuccessful
            ? own
            : OperationResult<IReadOnlyList<string>>.Success(own.Data.Select(ToLogicalTableName).ToList());
    }

    /// <summary>
    /// The tables that belong to this instance, by physical name: with a <see cref="TableNamePrefix"/> only the tables
    /// carrying the prefix; system (registry) tables of any prefix are always excluded.
    /// </summary>
    internal async Task<OperationResult<IReadOnlyList<string>>> GetOwnPhysicalTableNamesAsync(CancellationToken cancellationToken = default)
    {
        LockTableNamePrefix();
        var result = await GetTableNamesCoreAsync(cancellationToken);
        if (!result.IsSuccessful) return result;

        var prefix = _tableNamePrefix;
        IReadOnlyList<string> own = result.Data
            .Where(name => !name.Contains(SystemTableNamePrefix, StringComparison.Ordinal))
            .Where(name => prefix == null || name.StartsWith(prefix, StringComparison.Ordinal))
            .ToList();
        return OperationResult<IReadOnlyList<string>>.Success(own);
    }

    private string? _tableNamePrefix;
    private bool _tableNamePrefixLocked;

    /// <summary>
    /// Optional prefix applied to the name of every table this instance creates, including its system (registry)
    /// table, so several applications can share one database / account without their tables mixing.
    /// Tables are addressed by their logical name everywhere in the API; the prefix is added and removed internally,
    /// and <see cref="GetTableNamesAsync"/> returns only this instance's tables, without the prefix.
    /// Default: null (no prefix, the behaviour of earlier versions).
    /// </summary>
    /// <remarks>
    /// Allowed characters: letters, digits, '_', '-' and '.'. Must be set before the first operation
    /// (e.g. in an object initializer), because changing it later would orphan existing tables.
    /// A prefix that is itself the start of another instance's prefix (e.g. "a-" and "a-b-") does not isolate them.
    /// </remarks>
    public string? TableNamePrefix
    {
        get => _tableNamePrefix;
        set
        {
            if (_tableNamePrefixLocked)
                throw new InvalidOperationException("TableNamePrefix can only be set before the first database operation.");
            if (!string.IsNullOrEmpty(value) && !value.All(c => char.IsAsciiLetterOrDigit(c) || c is '_' or '-' or '.'))
                throw new ArgumentException("TableNamePrefix may only contain letters, digits, '_', '-' and '.'.", nameof(value));
            _tableNamePrefix = string.IsNullOrEmpty(value) ? null : value;
        }
    }

    private void LockTableNamePrefix() => _tableNamePrefixLocked = true;

    /// <summary>
    /// An empty string cannot be a key value on every provider (DynamoDB rejects it), so all providers reject it
    /// the same way, before touching storage.
    /// </summary>
    private static bool IsKeyValid(DbKey key, out string error)
    {
        if (key.Value.Kind == PrimitiveKind.String && key.Value.AsString.Length == 0)
        {
            error = $"The value of the key '{key.Name}' cannot be an empty string.";
            return false;
        }
        error = "";
        return true;
    }
    private static bool IsKeyValid(DbKey[] keys, out string error)
    {
        foreach (var key in keys)
            if (!IsKeyValid(key, out error))
                return false;
        error = "";
        return true;
    }

    /// <summary>Logical table name (what callers use) to physical table name (what the provider stores).</summary>
    internal string ToPhysicalTableName(string tableName)
    {
        LockTableNamePrefix();
        return _tableNamePrefix == null ? tableName : _tableNamePrefix + tableName;
    }

    /// <summary>Physical table name to logical table name; names without this instance's prefix are returned unchanged.</summary>
    internal string ToLogicalTableName(string physicalTableName)
    {
        LockTableNamePrefix();
        return _tableNamePrefix != null && physicalTableName.StartsWith(_tableNamePrefix, StringComparison.Ordinal)
            ? physicalTableName[_tableNamePrefix.Length..]
            : physicalTableName;
    }

    /// <inheritdoc cref="GetTableNamesAsync"/>
    protected internal abstract Task<OperationResult<IReadOnlyList<string>>> GetTableNamesCoreAsync(CancellationToken cancellationToken = default);

    /// <inheritdoc />
    public async Task<OperationResult<bool>> DropTableAsync(string tableName, CancellationToken cancellationToken = default)
    {
        await EnsureReadyForOperation();
        tableName = ToPhysicalTableName(tableName);
        return await WithMasterLockAsync(tableName, () => DropTableCoreAsync(tableName, cancellationToken), cancellationToken);
    }

    /// <inheritdoc cref="DropTableAsync"/>
    protected internal abstract Task<OperationResult<bool>> DropTableCoreAsync(string tableName, CancellationToken cancellationToken = default);

    /// <inheritdoc />
    public abstract Condition AttributeExists(string attributeName);

    /// <inheritdoc />
    public abstract Condition AttributeNotExists(string attributeName);

    /// <inheritdoc />
    public abstract Condition AttributeEquals(string attributeName, Primitive value);

    /// <inheritdoc />
    public abstract Condition AttributeNotEquals(string attributeName, Primitive value);

    /// <inheritdoc />
    public abstract Condition AttributeIsGreaterThan(string attributeName, Primitive value);

    /// <inheritdoc />
    public abstract Condition AttributeIsGreaterOrEqual(string attributeName, Primitive value);

    /// <inheritdoc />
    public abstract Condition AttributeIsLessThan(string attributeName, Primitive value);

    /// <inheritdoc />
    public abstract Condition AttributeIsLessOrEqual(string attributeName, Primitive value);

    /// <inheritdoc />
    public abstract Condition ArrayElementExists(string attributeName, Primitive elementValue);

    /// <inheritdoc />
    public abstract Condition ArrayElementNotExists(string attributeName, Primitive elementValue);

    /// <inheritdoc />
    public async Task<OperationResult<IReadOnlyList<string>>> GetTableKeysAsync(
        string tableName,
        CancellationToken cancellationToken = default)
    {
        await EnsureReadyForOperation();
        tableName = ToPhysicalTableName(tableName);
        return await GetTableKeysCoreAsync(tableName, cancellationToken);
    }

    /// <inheritdoc cref="GetTableKeysAsync"/>
    protected async Task<OperationResult<IReadOnlyList<string>>> GetTableKeysCoreAsync(
        string tableName,
        CancellationToken cancellationToken = default)
    {
        var systemKey = new DbKey(SystemTableKeyName, tableName);

        await using var mutex = await CreateEntityMutexAsync(PrefixedSystemTableName, systemKey, cancellationToken); //System table lock

        var getResult = await GetItemCoreAsync(
            PrefixedSystemTableName,
            systemKey,
            [SystemTableKeysAttributeName],
            cancellationToken);
        if (!getResult.IsSuccessful)
            return OperationResult<IReadOnlyList<string>>.Failure(getResult.ErrorMessage, getResult.StatusCode);
        if (getResult.Data == null
            || !getResult.Data.TryGetTypedValue(SystemTableKeysAttributeName, out List<string> result))
            result = [];
        return OperationResult<IReadOnlyList<string>>.Success(result);
    }
    protected async Task<OperationResult<bool>> PostInsertItemAsync(
        string tableName,
        DbKey key,
        CancellationToken cancellationToken)
    {
        if (tableName == PrefixedSystemTableName)
            return OperationResult<bool>.Success(true);

        var systemKey = new DbKey(SystemTableKeyName, tableName);

        await using var mutex = await CreateEntityMutexAsync(PrefixedSystemTableName, systemKey, cancellationToken); //System table lock

        var addElementResult = await AddElementsToArrayCoreAsync(
            PrefixedSystemTableName,
            systemKey,
            SystemTableKeysAttributeName,
            [new Primitive(key.Name)],
            DbReturnItemBehavior.DoNotReturn,
            new ArrayCondition(
                ConditionType.ArrayElementNotExists,
                SystemTableKeysAttributeName,
                key.Name),
            true,
            cancellationToken);
        if (addElementResult.IsSuccessful || addElementResult.StatusCode == HttpStatusCode.PreconditionFailed)
            return OperationResult<bool>.Success(true);
        return OperationResult<bool>.Failure(addElementResult.ErrorMessage, addElementResult.StatusCode);
    }
    protected async Task<OperationResult<bool>> PostDropTableAsync(
        string tableName,
        CancellationToken cancellationToken)
    {
        if (tableName == PrefixedSystemTableName)
            return OperationResult<bool>.Success(true);

        var systemKey = new DbKey(SystemTableKeyName, tableName);

        await using var mutex = await CreateEntityMutexAsync(PrefixedSystemTableName, systemKey, cancellationToken); //System table lock

        // Remove only the dropped table's entry from the system table.
        // Previously this deleted with ReturnNewValues, which a delete cannot return: Data was always null,
        // so the whole system table was dropped and every OTHER table lost its key registry (a later
        // DropTableAsync on them found no keys and silently dropped nothing). The system table is tiny;
        // it is not dropped here.
        var deleteResult = await DeleteItemCoreAsync(
            PrefixedSystemTableName,
            systemKey,
            DbReturnItemBehavior.DoNotReturn,
            null,
            cancellationToken);
        if (!deleteResult.IsSuccessful)
            return OperationResult<bool>.Failure(deleteResult.ErrorMessage, deleteResult.StatusCode);
        return OperationResult<bool>.Success(true);
    }
    protected async Task<OperationResult<bool>> AttributeNamesSanityCheck(
        DbKey key,
        string tableName,
        JObject item,
        CancellationToken cancellationToken)
    {
        if (tableName == PrefixedSystemTableName)
            return OperationResult<bool>.Success(true);

        var conditions = new ConditionCoupling();
        var conditionNo = 0;
        foreach (var attr in item)
        {
            if (attr.Key == key.Name) continue;
            conditions = conditions.And(
                ArrayElementNotExists(
                    SystemTableKeysAttributeName,
                    new Primitive(attr.Key)));
            conditionNo++;
        }
        if (conditionNo == 0)
            return OperationResult<bool>.Success(true);

        var systemKey = new DbKey(SystemTableKeyName, tableName);

        await using var mutex = await CreateEntityMutexAsync(PrefixedSystemTableName, systemKey, cancellationToken); //System table lock

        var ifKeyAttrUsedSanityCheckResult = await ItemExistsCoreAsync(
            PrefixedSystemTableName,
            systemKey,
            conditions,
            cancellationToken);

        return !ifKeyAttrUsedSanityCheckResult.IsSuccessful
                ? ifKeyAttrUsedSanityCheckResult.StatusCode == HttpStatusCode.NotFound
                    ? OperationResult<bool>.Success(true)
                    : OperationResult<bool>.Failure(ifKeyAttrUsedSanityCheckResult.ErrorMessage, ifKeyAttrUsedSanityCheckResult.StatusCode)
                : OperationResult<bool>.Success(true);
    }

    protected const string SystemTableKeyName = "table";
    private const string SystemTableKeysAttributeName = "keys";
    protected const string SystemTableNamePrefix = "cross-cloud-kit-database-system-table";
    internal static string SystemTableNamePostfix { private get; set; }  = "";
    protected static string SystemTableName => SystemTableNamePrefix + SystemTableNamePostfix;

    /// <summary>
    /// The physical name of this instance's system (registry) table: <see cref="SystemTableName"/> with <see cref="TableNamePrefix"/> applied.
    /// </summary>
    protected internal string PrefixedSystemTableName => (_tableNamePrefix ?? "") + SystemTableName;

    private async Task EnsureReadyForOperation()
    {
        LockTableNamePrefix();
        if (_backupInActionMemoryService.Value)
        {
            await using var mutex = await DatabaseServiceBackup.CreateBackupMutexScopeAsync(MemoryService);
        }
    }

    internal async Task<OperationResult<bool>> RegisterBackupSystem(
        IPubSubService pubsubService,
        Action<Exception>? onError,
        CancellationToken cancellationToken)
    {
        // ConfigureAwait(false): DatabaseServiceBackup's constructor blocks on this method (GetAwaiter().GetResult()); capturing a
        // single-threaded SynchronizationContext would post the continuation to the thread that is blocked waiting for it.
        return await pubsubService.SubscribeAsync(BackupCheckTopicName, (_, message) =>
        {
            if (cancellationToken.IsCancellationRequested) return Task.CompletedTask;

            switch (message)
            {
                case BackupCheckPubSubStartedMessage:
                {
                    _backupInActionMemoryService.SetValue(true);
                    break;
                }
                case BackupCheckPubSubEndedMessage:
                {
                    _backupInActionMemoryService.SetValue(false);
                    break;
                }
            }
            return Task.CompletedTask;
        }, onError, cancellationToken).ConfigureAwait(false);
    }

    private const string BackupCheckTopicName = "CrossCloudKit.Interfaces.Classes.DatabaseServiceBase:BackupCheck";
    private const string BackupCheckPubSubStartedMessage = "started";
    private const string BackupCheckPubSubEndedMessage = "ended";

    internal async Task<OperationResult<bool>> BackupOrRestoreOperationStarts(
        IPubSubService pubsubService,
        CancellationToken cancellationToken)
    {
        var publishResult = await pubsubService.PublishAsync(BackupCheckTopicName, BackupCheckPubSubStartedMessage, cancellationToken);
        if (!publishResult.IsSuccessful) return publishResult;

        _backupInActionMemoryService.SetValue(true);

        // Wait for 10 seconds to allow other services to realize the backup is in progress.
        await Task.Delay(10000, cancellationToken);

        return OperationResult<bool>.Success(true);
    }
    internal async Task<OperationResult<bool>> BackupOrRestoreOperationEnded(
        IPubSubService pubsubService,
        CancellationToken cancellationToken)
    {
        var publishResult = await pubsubService.PublishAsync(BackupCheckTopicName, BackupCheckPubSubEndedMessage, cancellationToken);
        if (!publishResult.IsSuccessful) return publishResult;

        _backupInActionMemoryService.SetValue(false);
        return OperationResult<bool>.Success(true);
    }
    private readonly Atomicable<bool> _backupInActionMemoryService = new(false, ThreadSafetyMode.MultipleProducers);

    // ---- Locking wrappers used by every public operation -------------------------------------------------------------
    //
    // Lock hierarchy (never acquire against this order, never nest a scope that is already held):
    //   1. the operation's own lock: entity mutex (table, key) or master mutex (table)
    //   2. the system-table entity mutex (PrefixedSystemTableName, table name) -- taken inside the Core methods only
    // The backup mutex (EnsureReadyForOperation) is taken and released before 1. Nothing takes 1. while holding 2.
    // Locks are always released by 'await using' semantics below, on every path (result, failure, exception, cancellation).
    //
    // A failure to lock or to unlock (the memory service is down, a lock file cannot be written, ...) used to escape the public
    // methods as a thrown Exception instead of an OperationResult. It is now reported like every other failure, with the real
    // exception type and message. Cancellation still propagates as OperationCanceledException.

    private Task<OperationResult<T>> WithEntityLockAsync<T>(
        string tableName,
        DbKey key,
        Func<Task<OperationResult<T>>> core,
        CancellationToken cancellationToken)
        => WithLockAsync<T>(async () => await CreateEntityMutexAsync(tableName, key, cancellationToken), core);

    private Task<OperationResult<T>> WithMasterLockAsync<T>(
        string tableName,
        Func<Task<OperationResult<T>>> core,
        CancellationToken cancellationToken)
        => WithLockAsync<T>(async () => await CreateMasterMutexAsync(tableName, cancellationToken), core);

    private static async Task<OperationResult<T>> WithLockAsync<T>(
        Func<Task<IAsyncDisposable>> acquire,
        Func<Task<OperationResult<T>>> core)
    {
        IAsyncDisposable mutex;
        try
        {
            mutex = await acquire();
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception e)
        {
            return OperationResult<T>.Failure($"Could not acquire the lock for the operation: {e.Describe()}", HttpStatusCode.InternalServerError);
        }

        OperationResult<T> result;
        try
        {
            result = await core();
        }
        catch (OperationCanceledException)
        {
            await ReleaseQuietlyAsync(mutex);
            throw;
        }
        catch (Exception e)
        {
            result = OperationResult<T>.Failure($"Unexpected failure: {e.Describe()}", HttpStatusCode.InternalServerError);
        }

        try
        {
            await mutex.DisposeAsync();
        }
        catch (Exception e)
        {
            // The operation itself has completed (its outcome is in 'result'); only the release failed, so the lock stays
            // taken until its TTL expires. Say so, rather than hiding it or losing the operation's own error.
            return OperationResult<T>.Failure(
                $"The operation {(result.IsSuccessful ? "completed" : "failed (" + result.ErrorMessage + ")")}, but releasing its lock failed (it stays taken until its 1 minute TTL expires): {e.Describe()}",
                HttpStatusCode.InternalServerError);
        }
        return result;
    }

    private static async Task ReleaseQuietlyAsync(IAsyncDisposable mutex)
    {
        try { await mutex.DisposeAsync(); }
        catch { /* the caller is already unwinding with a more relevant exception */ }
    }

    private async Task<MemoryScopeMutex> CreateMasterMutexAsync(
        string tableName,
        CancellationToken cancellationToken)
    {
        return await MemoryScopeMutex.CreateMasterScopeAsync(
            MemoryService,
            new MemoryScopeLambda($"{MutexScopeConst}{_mutexScopePrefix}{tableName}"),
            TimeSpan.FromMinutes(1),
            cancellationToken);
    }
    private async Task<MemoryScopeMutex> CreateEntityMutexAsync(
        string tableName,
        DbKey key,
        CancellationToken cancellationToken)
    {
        return await MemoryScopeMutex.CreateEntityScopeAsync(
            MemoryService,
            new MemoryScopeLambda($"{MutexScopeConst}{_mutexScopePrefix}{tableName}"),
            $"{key.Name}:{key.Value}",
            TimeSpan.FromMinutes(1),
            cancellationToken);
    }
    private async Task<CompositeAsyncDisposable> CreateEntityMutexesAsync(
        string tableName,
        DbKey[] keys,
        CancellationToken cancellationToken)
    {
        var orderedKeys = keys
            .OrderBy(k => k.Name.ToString(), StringComparer.Ordinal)
            .ThenBy(k => k.Value.ToString(), StringComparer.Ordinal)
            .ToArray();
        var acquiredLocks = new List<MemoryScopeMutex>();

        try
        {
            foreach (var key in orderedKeys)
            {
                var mutex = await MemoryScopeMutex.CreateEntityScopeAsync(
                    MemoryService,
                    new MemoryScopeLambda($"{MutexScopeConst}{_mutexScopePrefix}{tableName}"),
                    $"{key.Name}:{key.Value}",
                    TimeSpan.FromMinutes(1),
                    cancellationToken);

                acquiredLocks.Add(mutex);
            }

            // Return a composite disposable that releases all acquired locks
            return new CompositeAsyncDisposable(acquiredLocks);
        }
        catch
        {
            foreach (var mutex in acquiredLocks)
                await mutex.DisposeAsync();
            throw;
        }
    }
    private const string MutexScopeConst = "CrossCloudKit.Interfaces.Classes.DatabaseServiceBase:";
    private readonly string _mutexScopePrefix = databaseNameIfApplicable != null ? $"{databaseNameIfApplicable}:" : "";

    private sealed class CompositeAsyncDisposable(IReadOnlyList<IAsyncDisposable> resources) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            foreach (var resource in resources)
                await resource.DisposeAsync();
        }
    }
}
