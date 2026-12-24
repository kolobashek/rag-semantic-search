using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using Windows.Win32;
using Windows.Win32.Foundation;
using Windows.Win32.Storage.CloudFilters;
using Windows.Win32.Storage.FileSystem;

namespace RagCloudFiles;

internal sealed partial class CloudFilesProvider : IAsyncDisposable
{
    private const int Alignment = 4096;
    private const int TransferChunkBytes = 4 * 1024 * 1024;
    private const int UnsuccessfulNtStatus = unchecked((int)0xC0000001);
    private static CloudFilesProvider? _current;

    private readonly ProviderConfig _config;
    private readonly ConfigStore _store;
    private readonly CloudDriveApi _api;
    private readonly ClientStatusModel _status;
    private readonly ProviderState _state;
    private readonly object _nodesSync = new();
    private readonly Dictionary<string, CloudNode> _nodes = new(StringComparer.OrdinalIgnoreCase);
    private readonly HashSet<string> _pendingRemoteChanges = new(StringComparer.OrdinalIgnoreCase);
    private HashSet<string> _visiblePaths = new(StringComparer.OrdinalIgnoreCase);
    private bool _hasSnapshot;
    private readonly HydrationRequests _hydrations = new();
    private readonly SemaphoreSlim _hydrationSlots = new(4, 4);
    private readonly VerifiedDownloads _verifiedDownloads = new();
    private readonly ConcurrentDictionary<string, DateTimeOffset> _pendingLocalChanges =
        new(StringComparer.OrdinalIgnoreCase);
    private readonly HashSet<string> _busyLocalFiles = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, DateTimeOffset> _internalDeletePaths =
        new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, byte> _explicitLocalDeletes =
        new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, DateTimeOffset> _lastAccessUtc =
        new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, int> _openFiles =
        new(StringComparer.OrdinalIgnoreCase);
    private readonly CancellationTokenSource _localSyncShutdown = new();
    private readonly SemaphoreSlim _refreshLock = new(1, 1);
    private readonly AccessDeniedRetries _accessDeniedRetries = new();
    private readonly string _root;
    private FileSystemWatcher? _watcher;
    private Task? _localSyncTask;
    private Task? _integrityTask;
    private CF_CONNECTION_KEY _connectionKey;
    private bool _connected;
    private string _cursor = "";
    private string _aclRevision = "";
    private DateTimeOffset _lastFullSnapshot = DateTimeOffset.MinValue;
    private DateTimeOffset _lastScanYield = DateTimeOffset.MinValue;
    private volatile bool _scanWaiting;
    private DateTimeOffset _lastLocalRecovery = DateTimeOffset.MinValue;
    private DateTimeOffset _nextCacheCheck = DateTimeOffset.MinValue;
    private int _cacheCheckRequested = 1;
    private bool _namespaceIncomplete;
    private bool _localScanIncomplete;
    private int _localChangeOverflowVersion;
    private int _recoveredOverflowVersion;
    private int _deferredPlaceholders;
    private int _preservedPlaceholders;
    private int _createdPlaceholders;

    public CloudFilesProvider(
        ProviderConfig config,
        ConfigStore store,
        CloudDriveApi api,
        ClientStatusModel? status = null)
    {
        _config = config;
        _store = store;
        _api = api;
        _status = status ?? new ClientStatusModel();
        _state = store.LoadState();
        _root = Path.GetFullPath(config.RootPath);
        foreach ((string path, string value) in _state.LastAccessedUtc)
        {
            if (DateTimeOffset.TryParse(value, out DateTimeOffset timestamp))
            {
                _lastAccessUtc[path] = timestamp.ToUniversalTime();
            }
        }
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        _status.SetState(ClientRunState.Syncing, "Подготовка облачной папки…");
        Directory.CreateDirectory(_root);
        await SyncRootRegistrar.EnsureRegisteredAsync(_config, _root, cancellationToken);
        _integrityTask = Task.Run(() => IntegrityLoopAsync(_localSyncShutdown.Token));
        ConnectSyncRoot();
        if (_config.MountAsDrive)
        {
            string driveLetter = VirtualDriveManager.EnsureMounted(_root, _config.DriveLetter);
            if (!driveLetter.Equals(_config.DriveLetter, StringComparison.OrdinalIgnoreCase))
            {
                AppLog.Info(
                    $"Preferred drive {_config.DriveLetter}: was unavailable; using {driveLetter}:.");
            }
        }
        else
        {
            VirtualDriveManager.RemoveForRoot(_root);
        }

        WindowsBootstrap.RefreshContextMenu(_root);

        await InitializeNamespaceAsync(cancellationToken);
        await TryApplyCachePolicyAsync(cancellationToken);
        ReportIncompleteNamespace();
    }

    private bool OnDemandOnly =>
        !_config.KeepAllOffline && _config.OfflinePaths.Count == 0 &&
        !_state.AppliedAllOffline && _state.AppliedOfflinePaths.Count == 0 &&
        _state.AppliedOfflineVersions.Count == 0;

    private async Task InitializeNamespaceAsync(CancellationToken cancellationToken)
    {
        // Pinning can hydrate files, so retain the pre-policy recovery whenever
        // offline state exists. Otherwise scan once, with the watcher already armed.
        bool singlePass = OnDemandOnly;
        Stopwatch startup = Stopwatch.StartNew();
        await NetworkRecovery.ExecuteAsync(async () =>
        {
            _status.SetState(ClientRunState.Syncing, "Подготовка облачной папки…");
            await RefreshFullSnapshotAsync(cancellationToken, deferToStartupWatcher: singlePass);
            return true;
        }, cancellationToken, (error, wait) => NetworkRecovery.Report(_status, error, wait));
        if (!singlePass) await ApplyOfflinePolicyAsync(cancellationToken);
        await _refreshLock.WaitAsync(cancellationToken);
        try
        {
            StartLocalChangeTracking();
            long beforeRecovery = startup.ElapsedMilliseconds;
            await RecoverLocalChangesAsync(cancellationToken);
            if (singlePass) _lastFullSnapshot = DateTimeOffset.UtcNow;
            _status.SetInventory(GetObjectCount(), DateTimeOffset.Now);
            AppLog.Info($"Startup namespace: single_pass={singlePass}, watched_recovery_ms={startup.ElapsedMilliseconds - beforeRecovery}, total_ms={startup.ElapsedMilliseconds}.");
        }
        finally
        {
            _refreshLock.Release();
        }
    }

    public static void Unregister(string rootPath)
    {
        string root = Path.GetFullPath(rootPath);
        if (!Directory.Exists(root))
        {
            return;
        }

        SyncRootRegistrar.Unregister(root);
    }

    internal static async Task TestNativePlaceholdersAsync(string? snapshotFixture = null)
    {
        string fixture = Path.Combine(Path.GetTempPath(), "rag-native-test-" + Guid.NewGuid().ToString("N"));
        string root = Path.Combine(fixture, "original");
        Directory.CreateDirectory(root);
        ProviderConfig config = new() { RootPath = root, Server = "https://" + Guid.NewGuid().ToString("N") + ".invalid" };
        string originalId = SyncRootRegistrar.BuildSyncRootId(config.Server);
        bool registered = false;
        string? replacement = null;
        try
        {
            await SyncRootRegistrar.EnsureRegisteredAsync(config, root, CancellationToken.None);
            registered = true;
            using NativePlaceholderBatch batch = new([
                new CloudNode { Path = "test.pdf", NodeType = "file", SizeBytes = 1024 },
                new CloudNode { Path = "folder", NodeType = "folder" },
            ]);
            PInvoke.CfCreatePlaceholders(root, batch.Infos, CF_CREATE_FLAGS.CF_CREATE_FLAG_NONE, out uint count).ThrowOnFailure();
            if (count != 2) throw new InvalidOperationException("Missing native test placeholders");
            string file = Path.Combine(root, "test.pdf");
            bool placeholder = CloudFilePinning.ReadPlaceholderState(file, out bool inSync);
            if (!placeholder || !inSync)
                throw new InvalidOperationException($"Cannot read native placeholder metadata: attributes={File.GetAttributes(file)}, placeholder={placeholder}, inSync={inSync}");
            await SyncRootRegistrar.EnsureRegisteredAsync(config, root, CancellationToken.None);
            if (!File.Exists(file) || !CloudFilePinning.ReadPlaceholderState(file, out inSync) || !inSync)
                throw new InvalidOperationException("Registration damaged native placeholders");
            CloudFilePinning.RepairDirectoryPopulation(Path.Combine(root, "folder"));
            if (Directory.GetFileSystemEntries(root).Length != 2) throw new InvalidOperationException("Native enumeration failed");
            string[] nestedFolders = ["Каталог", "Каталог/Вложенная папка", "Каталог/Вложенная папка/Документы"];
            foreach (string folderPath in nestedFolders)
            {
                using NativePlaceholderBatch nested = new([new CloudNode { Path = folderPath, NodeType = "folder" }]);
                string parentPath = CloudPath.Parent(folderPath);
                string parent = parentPath.Length == 0 ? root : CloudPath.LocalPath(root, parentPath);
                PInvoke.CfCreatePlaceholders(parent, nested.Infos, CF_CREATE_FLAGS.CF_CREATE_FLAG_NONE, out uint nestedCount).ThrowOnFailure();
                nested.Infos[0].Result.ThrowOnFailure();
                if (nestedCount != 1 || !CloudFilePinning.IsPlaceholder(CloudPath.LocalPath(root, folderPath)))
                    throw new InvalidOperationException($"Nested native folder metadata is invalid: {folderPath}, processed={nestedCount}, attributes={File.GetAttributes(CloudPath.LocalPath(root, folderPath))}");
            }
            CloudNode[] nestedFiles = Enumerable.Range(0, 300).Select(index => new CloudNode
            {
                Path = $"Каталог/Вложенная папка/Документы/Документ {index}.pdf", NodeType = "file", SizeBytes = 663418,
            }).ToArray();
            foreach (CloudNode[] chunk in nestedFiles.Chunk(256))
            {
                using NativePlaceholderBatch nested = new(chunk);
                PInvoke.CfCreatePlaceholders(CloudPath.LocalPath(root, "Каталог/Вложенная папка/Документы"),
                    nested.Infos, CF_CREATE_FLAGS.CF_CREATE_FLAG_NONE, out uint nestedCount).ThrowOnFailure();
                if (nestedCount != chunk.Length) throw new InvalidOperationException("Nested native batch incomplete");
                foreach (var info in nested.Infos) info.Result.ThrowOnFailure();
                foreach (CloudNode node in chunk)
                    if (!CloudFilePinning.ReadPlaceholderState(CloudPath.LocalPath(root, node.Path), out _))
                        throw new InvalidOperationException("Nested native file metadata is invalid");
            }
            string longRelative = string.Join('/', Enumerable.Repeat(new string('x', 72), 4));
            string longParent = CloudPath.LocalPath(root, longRelative);
            Directory.CreateDirectory(longParent);
            using (NativePlaceholderBatch longBatch = new([
                new CloudNode { Path = longRelative + "/long-file.txt", NodeType = "file", SizeBytes = 0 },
            ]))
            {
                PInvoke.CfCreatePlaceholders(CloudFilePinning.NativePath(longParent), longBatch.Infos,
                    CF_CREATE_FLAGS.CF_CREATE_FLAG_NONE, out uint longCount).ThrowOnFailure();
                longBatch.Infos[0].Result.ThrowOnFailure();
                string longFile = Path.Combine(longParent, "long-file.txt");
                if (longCount != 1 || longFile.Length <= 260 || !CloudFilePinning.ReadPlaceholderState(longFile, out _))
                    throw new InvalidOperationException("Long native path metadata failed");
                CloudFilePinning.MarkInSync(longFile);
                CloudFilePinning.SetPinState(longFile, pinned: false, recursive: false);
                if (!CloudFilePinning.IsInSync(longFile)) throw new InvalidOperationException("Long path lost in-sync state");
            }
            using NativePlaceholderBatch mixed = new([
                new CloudNode { Path = "test.pdf", NodeType = "file", SizeBytes = 1024 },
                new CloudNode { Path = "after-collision.pdf", NodeType = "file", SizeBytes = 1024 },
            ]);
            PInvoke.CfCreatePlaceholders(root, mixed.Infos, CF_CREATE_FLAGS.CF_CREATE_FLAG_NONE, out uint mixedCount);
            if (mixedCount != 2 || mixed.Infos[0].Result.Value >= 0 || mixed.Infos[1].Result.Value < 0
                || !CloudFilePinning.ReadPlaceholderState(Path.Combine(root, "after-collision.pdf"), out _))
                throw new InvalidOperationException("One colliding entry blocked the rest of the native batch");
            string preserved = PlaceholderRecovery.Preserve(root, "test.pdf");
            if (!File.Exists(preserved) || File.Exists(file)) throw new InvalidOperationException("Native preservation failed");
            File.Move(preserved, file);
            string localOnly = Path.Combine(root, "local-only.txt");
            File.WriteAllText(localOnly, "unsynchronized edit");
            ConfigStore store = new(Path.Combine(fixture, "config", "config.json"));
            NamespaceRecovery.Prepare(config, store, Guid.NewGuid().ToString("N"));
            replacement = config.RootPath;
            config.PreservedRoot = "";
            store.SaveConfig(config);
            config = store.LoadConfig();
            if (config.PreservedRoot != root) throw new InvalidOperationException("Lost recovery navigation history was not restored");
            await SyncRootRegistrar.EnsureRegisteredAsync(config, replacement, CancellationToken.None);
            string replacementId = SyncRootRegistrar.BuildSyncRootId(config.Server, config.RootKey);
            for (int restart = 0; restart < 3; restart++)
            {
                await SyncRootRegistrar.EnsureRegisteredAsync(config, replacement, CancellationToken.None);
                if (SyncRootRegistrar.IsNavigationPinned(originalId, root)
                    || !SyncRootRegistrar.IsNavigationPinned(replacementId, replacement)
                    || !CloudFilePinning.ReadPlaceholderState(file, out _)
                    || File.ReadAllText(localOnly) != "unsynchronized edit")
                    throw new InvalidOperationException("Restart duplicated Explorer navigation or damaged preserved placeholders");
            }
            using NativePlaceholderBatch replacementBatch = new([
                new CloudNode { Path = "fresh.pdf", NodeType = "file", SizeBytes = 1024 },
            ]);
            PInvoke.CfCreatePlaceholders(replacement, replacementBatch.Infos, CF_CREATE_FLAGS.CF_CREATE_FLAG_NONE, out uint freshCount).ThrowOnFailure();
            if (freshCount != 1 || !CloudFilePinning.ReadPlaceholderState(Path.Combine(replacement, "fresh.pdf"), out _)
                || !CloudFilePinning.ReadPlaceholderState(file, out _))
                throw new InvalidOperationException("Independent replacement registration damaged original root");
            {
                Random random = new(42);
                const string letters = "абвгдежзийклмнопрстуфхцчшщэюя";
                CloudNode[] nodes = snapshotFixture is not null
                    ? System.Text.Json.JsonSerializer.Deserialize<CloudNode[]>(await File.ReadAllTextAsync(snapshotFixture)) ?? []
                    : Enumerable.Range(0, 60).Select(index => new CloudNode
                    {
                        Path = "Каталог/" + $"{index:D3}-" + new string(Enumerable.Range(0, random.Next(3, 90))
                            .Select(_ => letters[random.Next(letters.Length)]).ToArray()) + ".pdf",
                        NodeType = "file", SizeBytes = 663418,
                    }).ToArray();
                nodes = [.. nodes,
                    new CloudNode { Path = "hydration-a.pdf", NodeType = "file", SizeBytes = 301561,
                        Checksum = SelfTest.HydrationTestHandler.Checksum(301561, false) },
                    new CloudNode { Path = "hydration-b.pdf", NodeType = "file", SizeBytes = 350809 },
                ];
                SelfTest.HydrationTestHandler hydrationHandler = new();
                using CloudDriveApi api = new(config.Server, "native-test-no-network", hydrationHandler);
                await using CloudFilesProvider provider = new(config, store, api);
                foreach (CloudNode node in nodes)
                {
                    if (!CloudPath.TryNormalize(node.Path, out string normalized) || normalized.Length == 0) continue;
                    node.Path = normalized;
                    provider._nodes[normalized] = node;
                }
                provider.ConnectSyncRoot();
                provider.ReconcileNamespace(CancellationToken.None);
                Console.WriteLine($"Native fixture: created={provider._createdPlaceholders}, deferred={provider._deferredPlaceholders}");
                int errors = 0;
                foreach (CloudNode node in provider._nodes.Values)
                {
                    try
                    {
                        string path = CloudPath.LocalPath(replacement, node.Path);
                        if (node.IsFolder) Directory.GetFileSystemEntries(path);
                        else if (!CloudFilePinning.ReadPlaceholderState(path, out _))
                            throw new InvalidOperationException("Not a placeholder");
                    }
                    catch (Exception error)
                    {
                        if (++errors <= 10) Console.WriteLine($"Native fixture error: {node.Path}; 0x{error.HResult:X8}; {error.Message}");
                    }
                }
                if (errors > 0 || provider._namespaceIncomplete)
                    throw new InvalidOperationException($"Native fixture failed: {errors} unreadable entries");
                CloudNode verified = provider._nodes["hydration-a.pdf"];
                string verifiedPath = CloudPath.LocalPath(replacement, verified.Path);
                int requestsBefore = hydrationHandler.Requests;
                if (await CheckResidentCopyAsync(verifiedPath, verified, CancellationToken.None) is not null
                    || hydrationHandler.Requests != requestsBefore)
                    throw new InvalidOperationException("Integrity audit recalled an offline fixture.");
                await SelfTest.TestNativeHydrationReadsAsync(replacement);
                if (await CheckResidentCopyAsync(verifiedPath, verified, CancellationToken.None) != true)
                    throw new InvalidOperationException("Could not verify a fully hydrated fixture from disk.");
                CloudNode wrong = new() { Path = verified.Path, SizeBytes = verified.SizeBytes, Checksum = new string('A', 64) };
                if (await CheckResidentCopyAsync(verifiedPath, wrong, CancellationToken.None) != false)
                    throw new InvalidOperationException("A disk checksum mismatch was not detected.");
                if (hydrationHandler.PeakActiveRequests is < 2 or > 4)
                    throw new InvalidOperationException("Hydration did not respect bounded concurrent downloads.");
                await provider.TestNativeOfficeSaveAsync(hydrationHandler);
                await provider.TestNativeRemoteRemovalAsync(hydrationHandler);
                provider.TestNativeIncrementalReconcile();
            }
        }
        finally
        {
            if (replacement is not null) SyncRootRegistrar.Unregister(replacement);
            if (registered) SyncRootRegistrar.Unregister(root);
            Directory.Delete(fixture, recursive: true);
        }
    }

    public Task RunAsync(CancellationToken cancellationToken) =>
        Task.WhenAll(PollAsync(cancellationToken), ScanWakeupsAsync(cancellationToken));

    private async Task ScanWakeupsAsync(CancellationToken cancellationToken)
    {
        long since = 0;
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                var wake = await _api.WaitForScanAsync(since, cancellationToken);
                if (wake.Refresh)
                {
                    Stopwatch timer = Stopwatch.StartNew();
                    _scanWaiting = true;
                    try { await _refreshLock.WaitAsync(cancellationToken); }
                    finally { _scanWaiting = false; }
                    long waitMs = timer.ElapsedMilliseconds;
                    try
                    {
                        await ApplyIncrementalChangesAsync(cancellationToken);
                        AppLog.Info($"Scan wake-up: wait_ms={waitMs}, apply_ms={timer.ElapsedMilliseconds - waitMs}.");
                    }
                    finally { _refreshLock.Release(); }
                }
                since = wake.Cursor;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { break; }
            catch (Exception)
            {
                // Unsupported servers, network loss or a busy share must not disable normal polling.
                await Task.Delay(TimeSpan.FromSeconds(30), cancellationToken);
            }
        }
    }

    private async Task PollAsync(CancellationToken cancellationToken)
    {
        using PeriodicTimer timer = new(TimeSpan.FromSeconds(Math.Clamp(_config.PollSeconds, 15, 3600)));
        while (await timer.WaitForNextTickAsync(cancellationToken))
        {
            try
            {
                await SyncNowAsync(cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception exception)
            {
                _status.SetState(ClientRunState.Offline, "Нет связи с облаком", exception.Message);
                AppLog.Error("Синхронизация namespace не выполнена.", exception);
                Console.Error.WriteLine($"Синхронизация namespace не выполнена: {exception.Message}");
            }
        }
    }

    public async Task SyncNowAsync(CancellationToken cancellationToken)
    {
        await _refreshLock.WaitAsync(cancellationToken);
        try
        {
            _status.SetState(ClientRunState.Syncing, "Проверка изменений…");
            if (DateTimeOffset.UtcNow - _lastFullSnapshot >= TimeSpan.FromMinutes(30)
                && DateTimeOffset.UtcNow - _lastScanYield >= TimeSpan.FromSeconds(45))
            {
                await RefreshFullSnapshotAsync(cancellationToken, periodic: true);
            }
            else
            {
                await ApplyIncrementalChangesAsync(cancellationToken);
                if (NeedsLocalRecovery
                    && DateTimeOffset.UtcNow - _lastLocalRecovery >= TimeSpan.FromMinutes(5))
                {
                    // Repair local metadata without downloading the whole catalog again.
                    if (_namespaceIncomplete) ReconcileNamespace(cancellationToken);
                    await RecoverLocalChangesAsync(cancellationToken);
                }
                ReportIncompleteNamespace();
            }
            _status.ReconcileMissingDownloads(IsRetiredDownload);
            _status.SetInventory(GetObjectCount(), DateTimeOffset.Now);
            await _api.HeartbeatAsync(_config.ClientId, cancellationToken);
        }
        finally
        {
            _refreshLock.Release();
        }

        if (_config.KeepAllOffline || _config.OfflinePaths.Count > 0)
        {
            await ApplyOfflinePolicyAsync(cancellationToken);
        }
        await TryApplyCachePolicyAsync(cancellationToken, force: false);
        ReportIncompleteNamespace();
    }

    private void ReportIncompleteNamespace()
    {
        _status.SetSyncIssues(NeedsLocalRecovery ? 1 : 0,
            "Не все файлы синхронизированы. Подробности в журнале клиента; повторим автоматически.");
    }

    private bool NeedsLocalRecovery => _namespaceIncomplete || _localScanIncomplete
        || Volatile.Read(ref _localChangeOverflowVersion) != _recoveredOverflowVersion;

    public IReadOnlyList<string> GetTopLevelFolders()
    {
        lock (_nodesSync)
        {
            return _nodes.Values
                .Where(node => node.IsFolder && CloudPath.Depth(node.Path) == 1)
                .Select(node => node.Path)
                .Distinct(StringComparer.OrdinalIgnoreCase)
                .OrderBy(path => path, StringComparer.CurrentCultureIgnoreCase)
                .ToList();
        }
    }

    public async Task ApplyOfflinePolicyAsync(CancellationToken cancellationToken)
    {
        await _refreshLock.WaitAsync(cancellationToken);
        try
        {
            _status.SetState(ClientRunState.Syncing, "Применение офлайн-настроек…");
            HashSet<string> desired = new(_config.OfflinePaths, StringComparer.OrdinalIgnoreCase);
            HashSet<string> previous = new(_state.AppliedOfflinePaths, StringComparer.OrdinalIgnoreCase);
            bool policyChanged = _state.AppliedAllOffline != _config.KeepAllOffline ||
                !previous.SetEquals(desired);
            await Task.Run(() =>
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (_state.AppliedAllOffline && !_config.KeepAllOffline)
                {
                    CloudFilePinning.SetPinState(_root, pinned: false, recursive: true);
                }

                foreach (string removed in previous.Except(desired, StringComparer.OrdinalIgnoreCase))
                {
                    string localPath = CloudPath.LocalPath(_root, removed);
                    if (Directory.Exists(localPath) || File.Exists(localPath))
                    {
                        CloudFilePinning.SetPinState(localPath, pinned: false, recursive: true);
                    }
                }

                if (policyChanged && _config.KeepAllOffline)
                {
                    CloudFilePinning.SetPinState(_root, pinned: true, recursive: true);
                }
                else if (policyChanged)
                {
                    foreach (string cloudPath in desired)
                    {
                        string localPath = CloudPath.LocalPath(_root, cloudPath);
                        if (Directory.Exists(localPath) || File.Exists(localPath))
                        {
                            CloudFilePinning.SetPinState(localPath, pinned: true, recursive: true);
                        }
                    }
                }
            }, cancellationToken);

            IReadOnlyList<CloudNode> offlineFiles = GetOfflineFiles(desired);
            IReadOnlyList<CloudNode> filesToHydrate = offlineFiles
                .Where(node => !_state.AppliedOfflineVersions
                    .GetValueOrDefault(node.Path, "")
                    .Equals(NodeSignature(node), StringComparison.Ordinal))
                .ToList();
            if (filesToHydrate.Count > 0)
            {
                _status.SetState(
                    ClientRunState.Syncing,
                    $"Загрузка для офлайн-доступа: {filesToHydrate.Count:N0} файлов");
                await Parallel.ForEachAsync(
                    filesToHydrate,
                    new ParallelOptions
                    {
                        CancellationToken = cancellationToken,
                        MaxDegreeOfParallelism = 2,
                    },
                    async (node, token) =>
                    {
                        string localPath = CloudPath.LocalPath(_root, node.Path);
                        if (node.SizeBytes <= 0 || !File.Exists(localPath))
                        {
                            return;
                        }

                        await Task.Run(() =>
                        {
                            CloudFilePinning.SetPinState(localPath, pinned: true, recursive: false);
                            CloudFilePinning.HydrateFile(localPath);
                        }, token);
                        QueueIntegrityCheck(node.Path);
                    });
            }

            _state.AppliedAllOffline = _config.KeepAllOffline;
            _state.AppliedOfflinePaths = desired;
            _state.AppliedOfflineVersions = offlineFiles.ToDictionary(
                node => node.Path,
                NodeSignature,
                StringComparer.OrdinalIgnoreCase);
            _store.SaveState(_state);
            _status.SetInventory(GetObjectCount(), DateTimeOffset.Now);
        }
        finally
        {
            _refreshLock.Release();
        }
    }

    private IReadOnlyList<CloudNode> GetOfflineFiles(IReadOnlySet<string> desired)
    {
        lock (_nodesSync)
        {
            return _nodes.Values
                .Where(node => !node.IsFolder && (
                    _config.KeepAllOffline ||
                    desired.Any(path => IsAtOrBelow(node.Path, path))))
                .OrderBy(node => node.Path, StringComparer.OrdinalIgnoreCase)
                .ToList();
        }
    }

    private static bool IsAtOrBelow(string candidate, string folder) =>
        string.Equals(candidate, folder, StringComparison.OrdinalIgnoreCase) ||
        candidate.StartsWith($"{folder}/", StringComparison.OrdinalIgnoreCase);

    public async Task ApplyCachePolicyAsync(
        CancellationToken cancellationToken,
        bool force = true)
    {
        DateTimeOffset now = DateTimeOffset.UtcNow;
        bool requested = Interlocked.Exchange(ref _cacheCheckRequested, 0) != 0;
        if (!force && !requested && now < _nextCacheCheck)
        {
            return;
        }
        _nextCacheCheck = now.AddMinutes(10);

        await _refreshLock.WaitAsync(cancellationToken);
        try
        {
            if (_config.KeepAllOffline)
            {
                PersistLastAccesses();
                return;
            }

            IReadOnlyList<CloudNode> files;
            lock (_nodesSync)
            {
                files = _nodes.Values
                    .Where(node => !node.IsFolder)
                    .ToList();
            }

            List<CacheEntry> entries = [];
            long allocatedBytes = 0;
            foreach (CloudNode node in files)
            {
                cancellationToken.ThrowIfCancellationRequested();
                string localPath = CloudPath.LocalPath(_root, node.Path);
                if (!File.Exists(localPath))
                {
                    continue;
                }

                long allocated = CloudFilePinning.GetAllocatedSize(localPath);
                allocatedBytes = checked(allocatedBytes + allocated);
                bool protectedPath = _config.OfflinePaths.Any(path => IsAtOrBelow(node.Path, path));
                bool inUse = _openFiles.GetValueOrDefault(node.Path, 0) > 0;
                if (protectedPath || inUse || allocated <= 0 || !CloudFilePinning.IsInSync(localPath))
                {
                    continue;
                }

                DateTimeOffset lastAccess = _lastAccessUtc.GetValueOrDefault(
                    node.Path,
                    new DateTimeOffset(File.GetLastAccessTimeUtc(localPath)));
                entries.Add(new CacheEntry(node.Path, allocated, lastAccess, protectedPath, inUse));
            }

            string root = Path.GetPathRoot(_root)
                ?? throw new IOException($"Не удалось определить физический диск для {_root}.");
            long availableFreeBytes = new DriveInfo(root).AvailableFreeSpace;
            long bytesToReclaim = CachePolicy.CalculateBytesToReclaim(
                allocatedBytes,
                availableFreeBytes,
                CachePolicy.BytesFromGb(CachePolicy.NormalizeMaxCacheSizeGb(_config.MaxCacheSizeGb)),
                CachePolicy.BytesFromGb(
                    CachePolicy.NormalizeMinimumFreeSpaceGb(_config.MinimumFreeSpaceGb)));
            if (bytesToReclaim <= 0)
            {
                PersistLastAccesses();
                _store.SaveState(_state);
                return;
            }

            _status.SetState(ClientRunState.Syncing, "Освобождение места в локальном кэше…");
            long plannedRemaining = bytesToReclaim;
            long releasedBytes = 0;
            int releasedFiles = 0;
            foreach (CacheEntry entry in CachePolicy.SelectEvictionCandidates(entries, now))
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (plannedRemaining <= 0)
                {
                    break;
                }
                if (_openFiles.GetValueOrDefault(entry.CloudPath, 0) > 0)
                {
                    continue;
                }

                string localPath = CloudPath.LocalPath(_root, entry.CloudPath);
                if (!CloudFilePinning.IsInSync(localPath)
                    || !CloudFilePinning.TryDehydrateFile(localPath, out long released))
                {
                    continue;
                }

                releasedFiles++;
                releasedBytes = checked(releasedBytes + released);
                plannedRemaining -= entry.AllocatedBytes;
            }

            PersistLastAccesses();
            _store.SaveState(_state);
            AppLog.Info(
                $"Cache cleanup released {releasedBytes / 1024d / 1024d / 1024d:F2} GB "
                + $"from {releasedFiles} files; requested {bytesToReclaim / 1024d / 1024d / 1024d:F2} GB.");
            _status.SetInventory(GetObjectCount(), DateTimeOffset.Now);
        }
        finally
        {
            _refreshLock.Release();
        }
    }

    private async Task TryApplyCachePolicyAsync(
        CancellationToken cancellationToken,
        bool force = true)
    {
        try
        {
            await ApplyCachePolicyAsync(cancellationToken, force);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            AppLog.Error("Автоматическая очистка локального кэша не выполнена.", exception);
            _status.SetInventory(GetObjectCount(), DateTimeOffset.Now);
        }
    }

    private void PersistLastAccesses()
    {
        HashSet<string> currentPaths;
        lock (_nodesSync)
        {
            currentPaths = _nodes.Keys.ToHashSet(StringComparer.OrdinalIgnoreCase);
        }

        _state.LastAccessedUtc = _lastAccessUtc
            .Where(pair => currentPaths.Contains(pair.Key))
            .ToDictionary(
                pair => pair.Key,
                pair => pair.Value.ToUniversalTime().ToString("O"),
                StringComparer.OrdinalIgnoreCase);
    }

    private void RecordFileOpen(string cloudPath)
    {
        _lastAccessUtc[cloudPath] = DateTimeOffset.UtcNow;
        _openFiles.AddOrUpdate(cloudPath, 1, (_, count) => count + 1);
    }

    private void RecordFileClose(string cloudPath)
    {
        while (_openFiles.TryGetValue(cloudPath, out int count))
        {
            if (count <= 1)
            {
                if (_openFiles.TryRemove(cloudPath, out _))
                {
                    QueueIntegrityCheck(cloudPath);
                    return;
                }
            }
            else if (_openFiles.TryUpdate(cloudPath, count - 1, count))
            {
                return;
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        _watcher?.Dispose();
        _watcher = null;
        _localSyncShutdown.Cancel();
        _integrityQueue.Writer.TryComplete();
        if (_integrityTask is not null)
        {
            try { await _integrityTask; }
            catch (OperationCanceledException) when (_localSyncShutdown.IsCancellationRequested) { }
        }
        if (_localSyncTask is not null)
        {
            try
            {
                await _localSyncTask;
            }
            catch (OperationCanceledException) when (_localSyncShutdown.IsCancellationRequested)
            {
                // Normal provider shutdown.
            }
        }

        await _refreshLock.WaitAsync();
        try
        {
            _hydrations.Dispose();
            if (_connected)
            {
                PInvoke.CfDisconnectSyncRoot(_connectionKey).ThrowOnFailure();
                _connected = false;
            }

            if (ReferenceEquals(_current, this))
            {
                _current = null;
            }
            PersistLastAccesses();
            _store.SaveState(_state);
        }
        finally
        {
            _refreshLock.Release();
            _localSyncShutdown.Dispose();
        }
    }

    private async Task RefreshFullSnapshotAsync(
        CancellationToken cancellationToken, bool periodic = false, bool deferToStartupWatcher = false)
    {
        Stopwatch timer = Stopwatch.StartNew();
        AppLog.Info("Refreshing visible cloud namespace and access permissions.");
        // Never interrupt initial sync or an ACL rebuild. Bound postponements under sustained load.
        bool canYield = periodic && _hasSnapshot && DateTimeOffset.UtcNow - _lastScanYield >= TimeSpan.FromMinutes(5);
        VisibleSnapshot? snapshot = await _api.TryGetVisibleSnapshotAsync(
            cancellationToken, canYield ? () => _scanWaiting : null);
        if (snapshot is null)
        {
            _lastScanYield = DateTimeOffset.UtcNow;
            AppLog.Info("Periodic snapshot postponed for scan wake-up; existing cursor retained.");
            return;
        }
        long fetchMs = timer.ElapsedMilliseconds;
        AppLog.Info($"Received {snapshot.Nodes.Count} visible objects in {fetchMs} ms; reconciling local placeholders.");
        lock (_nodesSync)
        {
            _nodes.Clear();
            foreach (CloudNode node in snapshot.Nodes)
            {
                _nodes[node.Path] = node;
            }
        }

        _cursor = snapshot.Cursor;
        UpdateAclRevision(snapshot.AclRevision);
        ReconcileNamespace(cancellationToken);
        _pendingRemoteChanges.Clear();
        long placeholdersMs = timer.ElapsedMilliseconds - fetchMs;
        if (canYield && _scanWaiting)
        {
            _lastScanYield = _lastFullSnapshot = DateTimeOffset.UtcNow;
            _localScanIncomplete = true;
            _lastLocalRecovery = DateTimeOffset.MinValue;
            _status.SetInventory(GetObjectCount(), _lastFullSnapshot);
            AppLog.Info("Snapshot applied; local recovery deferred to next poll for scan wake-up.");
            return;
        }
        AppLog.Info($"Placeholder pass: created={_createdPlaceholders}, preserved={_preservedPlaceholders}, deferred={_deferredPlaceholders}.");
        if (deferToStartupWatcher)
        {
            AppLog.Info($"Startup snapshot prepared: fetch_ms={fetchMs}, placeholders_ms={placeholdersMs}.");
            return;
        }
        await RecoverLocalChangesAsync(cancellationToken);
        _lastFullSnapshot = DateTimeOffset.UtcNow;
        AppLog.Info($"Namespace reconciled: {_state.ManagedPaths.Count} managed paths; fetch_ms={fetchMs}, placeholders_ms={placeholdersMs}, recovery_ms={timer.ElapsedMilliseconds - fetchMs - placeholdersMs}, total_ms={timer.ElapsedMilliseconds}.");
        _status.SetInventory(GetObjectCount(), DateTimeOffset.Now);
        Console.WriteLine($"Доступно объектов: {_nodes.Count:N0}; содержимое файлов остаётся в облаке до открытия.");
    }

    private void UpdateAclRevision(string revision)
    {
        if (!string.Equals(_aclRevision, revision, StringComparison.Ordinal))
        {
            _accessDeniedRetries.Clear();
            // Permission changes wake deferred watcher events, including explicit deletions.
            foreach (string path in _pendingLocalChanges.Keys)
                _pendingLocalChanges[path] = DateTimeOffset.UtcNow;
        }
        _aclRevision = revision;
    }

    private async Task ApplyIncrementalChangesAsync(CancellationToken cancellationToken)
    {
        HashSet<string> changed = _pendingRemoteChanges;
        for (int pageNumber = 0; pageNumber < 1000; pageNumber++)
        {
            ChangePage page = await _api.GetChangesAsync(_cursor, cancellationToken);
            if (!string.Equals(page.AclRevision, _aclRevision, StringComparison.Ordinal))
            {
                await RefreshFullSnapshotAsync(cancellationToken);
                return;
            }
            lock (_nodesSync)
            {
                foreach (CloudNode node in page.Changes)
                {
                    if (!CloudPath.TryNormalize(node.Path, out string path) || path.Length == 0)
                    {
                        Console.Error.WriteLine($"Пропущен несовместимый с Windows путь: {node.Path}");
                        continue;
                    }

                    node.Path = path;
                    if (node.DeletedAt.Length == 0)
                    {
                        if (!_nodes.TryGetValue(path, out CloudNode? previous)
                            || NodeSignature(previous) != NodeSignature(node)) changed.Add(path);
                        _nodes[path] = node;
                    }
                    else
                    {
                        if (_nodes.Remove(path)) changed.Add(path);
                    }
                }
            }

            string next = page.NextCursor ?? "";
            if (string.Equals(next, _cursor, StringComparison.Ordinal))
            {
                break;
            }

            _cursor = next;
        }

        if (changed.Count > 0)
        {
            Stopwatch timer = Stopwatch.StartNew();
            ReconcileNamespace(cancellationToken, changed);
            AppLog.Info($"Incremental namespace: changed={changed.Count}, elapsed_ms={timer.ElapsedMilliseconds}; no full local scan.");
            changed.Clear();
        }
    }

    private void ReconcileNamespace(CancellationToken cancellationToken, HashSet<string>? changedPaths = null)
    {
        if (changedPaths is null) _namespaceIncomplete = false;
        _deferredPlaceholders = 0;
        _preservedPlaceholders = 0;
        _createdPlaceholders = 0;
        Dictionary<string, CloudNode> desired;
        lock (_nodesSync)
        {
            desired = BuildDesiredNodes(_nodes.Values);
            _visiblePaths = desired.Keys.ToHashSet(StringComparer.OrdinalIgnoreCase);
            _hasSnapshot = true;
        }
        HashSet<string> nextManaged = changedPaths is null
            ? new(StringComparer.OrdinalIgnoreCase) : new(_state.ManagedPaths, StringComparer.OrdinalIgnoreCase);
        Dictionary<string, string> nextVersions = changedPaths is null
            ? new(StringComparer.OrdinalIgnoreCase) : new(_state.ManagedVersions, StringComparer.OrdinalIgnoreCase);
        IEnumerable<CloudNode> candidates = desired.Values;
        if (changedPaths is not null)
        {
            HashSet<string> affected = new(changedPaths, StringComparer.OrdinalIgnoreCase);
            foreach (string path in changedPaths)
                for (string parent = CloudPath.Parent(path); parent.Length > 0; parent = CloudPath.Parent(parent))
                    affected.Add(parent);
            candidates = affected.Where(desired.ContainsKey).Select(path => desired[path]).ToArray();
        }

        foreach (IGrouping<int, CloudNode> depthGroup in candidates
                     .Where(node => node.IsFolder)
                     .OrderBy(node => CloudPath.Depth(node.Path))
                     .GroupBy(node => CloudPath.Depth(node.Path)))
        {
            cancellationToken.ThrowIfCancellationRequested();
            CreateMissingPlaceholders(depthGroup, nextManaged, nextVersions);
        }

        foreach (IGrouping<string, CloudNode> parentGroup in candidates
                     .Where(node => !node.IsFolder)
                     .OrderBy(node => node.Path, StringComparer.OrdinalIgnoreCase)
                     .GroupBy(node => CloudPath.Parent(node.Path), StringComparer.OrdinalIgnoreCase))
        {
            cancellationToken.ThrowIfCancellationRequested();
            CreateMissingPlaceholders(parentGroup, nextManaged, nextVersions);
        }

        foreach (string stalePath in _state.ManagedPaths
                     .Where(path => !desired.ContainsKey(path))
                     .OrderBy(CloudPath.Depth).ToArray())
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!RetireMissingPath(stalePath))
            {
                nextManaged.Add(stalePath);
                nextVersions[stalePath] = _state.ManagedVersions.GetValueOrDefault(stalePath, "");
            }
            else
            {
                nextManaged.Remove(stalePath);
                nextVersions.Remove(stalePath);
            }
        }

        if (changedPaths is not null)
            foreach (CloudNode node in candidates.Where(node => !nextManaged.Contains(node.Path)))
            {
                string localPath = CloudPath.LocalPath(_root, node.Path);
                if (File.Exists(localPath) || Directory.Exists(localPath)) QueueLocalChange(localPath);
            }

        _state.ManagedPaths = nextManaged;
        _state.ManagedVersions = nextVersions;
        _state.LocalFingerprints = _state.LocalFingerprints
            .Where(pair => nextManaged.Contains(pair.Key))
            .ToDictionary(pair => pair.Key, pair => pair.Value, StringComparer.OrdinalIgnoreCase);
        _store.SaveState(_state);
        CloudFilePinning.RefreshShell(_root);
        if (changedPaths is not null)
        {
            foreach (string parent in ChangedParentFolders(changedPaths))
                CloudFilePinning.RefreshShell(CloudPath.LocalPath(_root, parent));
        }
    }

    private static IEnumerable<string> ChangedParentFolders(IEnumerable<string> paths) =>
        paths.Select(CloudPath.Parent).Where(parent => parent.Length > 0)
             .Distinct(StringComparer.OrdinalIgnoreCase).Take(64);

    private void StartLocalChangeTracking()
    {
        _watcher = new FileSystemWatcher(_root)
        {
            IncludeSubdirectories = true,
            NotifyFilter = NotifyFilters.FileName
                | NotifyFilters.DirectoryName
                | NotifyFilters.LastWrite
                | NotifyFilters.Size,
        };
        _watcher.Created += (_, eventArgs) => QueueLocalChange(eventArgs.FullPath);
        _watcher.Changed += (_, eventArgs) => QueueLocalChange(eventArgs.FullPath);
        _watcher.Deleted += (_, eventArgs) => QueueLocalChange(eventArgs.FullPath, deleted: true);
        _watcher.Renamed += (_, eventArgs) =>
        {
            QueueLocalChange(eventArgs.OldFullPath, deleted: true);
            QueueLocalChange(eventArgs.FullPath);
        };
        _watcher.Error += (_, eventArgs) =>
        {
            Interlocked.Increment(ref _localChangeOverflowVersion);
            Exception exception = eventArgs.GetException();
            _status.SetState(ClientRunState.Error, "Ошибка наблюдения за папкой", exception.Message);
            AppLog.Error("FileSystemWatcher пропустил локальные изменения.", exception);
        };
        _watcher.EnableRaisingEvents = true;
        _localSyncTask = Task.Run(() => LocalChangeLoopAsync(_localSyncShutdown.Token));
    }

    private void QueueLocalChange(string localPath, bool deleted = false)
    {
        if (!TryGetCloudPath(localPath, out string cloudPath))
        {
            return;
        }

        if (deleted)
        {
            if (IsInternalDelete(cloudPath))
            {
                return;
            }
            _explicitLocalDeletes[cloudPath] = 0;
        }
        else
        {
            bool providerPlaceholder = (File.Exists(localPath) || Directory.Exists(localPath))
                && CloudFilePinning.IsPlaceholder(localPath);
            if (!providerPlaceholder)
            {
                _explicitLocalDeletes.TryRemove(cloudPath, out _);
            }
        }
        _pendingLocalChanges[cloudPath] = DateTimeOffset.UtcNow;
        _status.SetState(ClientRunState.Syncing, "Ожидание локальных изменений…");
    }

    private async Task LocalChangeLoopAsync(CancellationToken cancellationToken)
    {
        using PeriodicTimer timer = new(TimeSpan.FromMilliseconds(500));
        while (await timer.WaitForNextTickAsync(cancellationToken))
        {
            DateTimeOffset readyBefore = DateTimeOffset.UtcNow.AddSeconds(-1);
            string[] due = _pendingLocalChanges
                .Where(pair => pair.Value <= readyBefore)
                .OrderBy(pair => CloudPath.Depth(pair.Key))
                .Select(pair => pair.Key)
                .ToArray();
            foreach (string cloudPath in due)
            {
                if (!_pendingLocalChanges.TryRemove(cloudPath, out _))
                {
                    continue;
                }
                bool explicitDelete = _explicitLocalDeletes.TryRemove(cloudPath, out _);

                try
                {
                    await _refreshLock.WaitAsync(cancellationToken);
                    try
                    {
                        await SyncLocalPathAsync(cloudPath, explicitDelete, cancellationToken);
                        lock (_busyLocalFiles) _busyLocalFiles.Remove(cloudPath);
                        _status.ClearFileError(cloudPath);
                        _status.SetInventory(GetObjectCount(), DateTimeOffset.Now);
                    }
                    finally
                    {
                        _refreshLock.Release();
                    }
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception exception)
                {
                    if (explicitDelete)
                    {
                        _explicitLocalDeletes[cloudPath] = 0;
                    }
                    if (!explicitDelete && DeferBusyFile(cloudPath, exception)) continue;
                    DeferLocalChange(cloudPath, exception);
                    _status.SetState(ClientRunState.Error, "Не удалось синхронизировать файл", exception.Message);
                    if (exception is not AccessDeniedSyncException { RequestAttempted: false })
                        AppLog.Error($"Не удалось синхронизировать локальный путь {cloudPath}.", exception);
                }
            }
        }
    }

    private bool DeferBusyFile(string path, Exception error)
    {
        if (!IsSharingViolation(error)) return false;
        _pendingLocalChanges[path] = DateTimeOffset.UtcNow.AddSeconds(30);
        const string message = "Файл занят. Изменения сохранены на ПК; клиент повторит проверку после освобождения файла.";
        lock (_busyLocalFiles)
            if (_busyLocalFiles.Add(path)) AppLog.Info($"Local file busy; sync deferred: {path}.");
        _status.RecordFileError(path, new IOException(message));
        return true;
    }

    internal static bool IsSharingViolation(Exception? error)
    {
        for (; error is not null; error = error.InnerException)
            if (error.HResult is unchecked((int)0x80070020) or unchecked((int)0x80070021)) return true;
        return false;
    }

    private void DeferLocalChange(string cloudPath, Exception exception)
    {
        if (exception is LocalVariantException)
            _pendingLocalChanges.TryAdd(cloudPath, DateTimeOffset.UtcNow.AddMinutes(15));
        else
            _pendingLocalChanges[cloudPath] = exception is AccessDeniedSyncException denied
                ? denied.RetryAt : DateTimeOffset.UtcNow.AddSeconds(5);
        _status.RecordFileError(cloudPath, exception);
    }

    private async Task RecoverLocalChangesAsync(CancellationToken cancellationToken)
    {
        int overflowVersion = Volatile.Read(ref _localChangeOverflowVersion);
        int folderErrors = 0;
        int repairs = 0;
        LocalTreeScan scan = LocalTreeScan.Read(_root, (path, error) =>
        {
            if (++folderErrors <= 5) AppLog.Error($"Local folder scan deferred: {path}", error);
        }, repair: path =>
            {
                if (!TryGetCloudPath(path, out string cloudPath) || GetRemoteNode(cloudPath)?.IsFolder != true)
                    return false;
                try
                {
                    CloudFilePinning.RepairDirectoryPopulation(path);
                    if (++repairs <= 5) AppLog.Info($"Repaired cloud folder population: {cloudPath}");
                    return true;
                }
                catch (Exception ex)
                {
                    if (folderErrors < 5) AppLog.Error($"Cloud folder repair deferred: {cloudPath}", ex);
                    return false;
                }
            }, cancellationToken: cancellationToken);
        if (folderErrors > 0) AppLog.Warn($"Deferred {folderErrors} unreadable folders; originals preserved.");
        _localScanIncomplete = scan.Unreadable.Count > 0;
        foreach (string localDirectory in scan.Directories
                     .OrderBy(path => CloudPath.Depth(Path.GetRelativePath(_root, path))))
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (TryGetCloudPath(localDirectory, out string cloudPath) && !HasRemoteNode(cloudPath))
            {
                try
                {
                    await SyncLocalDirectoryAsync(cloudPath, cancellationToken);
                    _status.ClearFileError(cloudPath);
                }
                catch (Exception exception)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    DeferLocalChange(cloudPath, exception);
                    _status.SetState(ClientRunState.Error, "Не удалось синхронизировать папку", exception.Message);
                    if (exception is not AccessDeniedSyncException { RequestAttempted: false })
                        AppLog.Error($"Не удалось восстановить локальную папку {cloudPath}.", exception);
                }
            }
        }

        int failedFiles = 0;
        foreach (string localFile in scan.Files)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (TryGetCloudPath(localFile, out string cloudPath))
            {
                try
                {
                    await SyncLocalFileAsync(cloudPath, cancellationToken);
                    lock (_busyLocalFiles) _busyLocalFiles.Remove(cloudPath);
                    _status.ClearFileError(cloudPath);
                }
                catch (Exception exception)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    failedFiles++;
                    if (DeferBusyFile(cloudPath, exception)) continue;
                    DeferLocalChange(cloudPath, exception);
                    _status.SetState(ClientRunState.Error, "Не удалось синхронизировать файл", exception.Message);
                    if (failedFiles <= 5 && exception is not AccessDeniedSyncException { RequestAttempted: false })
                        AppLog.Error($"Не удалось восстановить локальный файл {cloudPath} (0x{exception.HResult:X8}).", exception);
                }
            }
        }
        if (failedFiles > 0) AppLog.Warn($"Deferred {failedFiles} files with local errors; no cloud content overwritten.");
        _lastLocalRecovery = DateTimeOffset.UtcNow;
        _recoveredOverflowVersion = overflowVersion;
        ReportIncompleteNamespace();
        // Missing placeholders after an upgrade are not proof of user deletion.
        // Only explicit CfAPI/FilesystemWatcher notifications propagate deletes.
    }

    private async Task SyncLocalPathAsync(
        string cloudPath,
        bool explicitDelete,
        CancellationToken cancellationToken)
    {
        if (explicitDelete && HasRemoteNode(cloudPath))
        {
            await SyncLocalDeletionAsync(cloudPath, explicitDelete: true, cancellationToken);
            return;
        }

        string localPath = CloudPath.LocalPath(_root, cloudPath);
        if (Directory.Exists(localPath))
        {
            await SyncLocalDirectoryAsync(cloudPath, cancellationToken);
        }
        else if (File.Exists(localPath))
        {
            await SyncLocalFileAsync(cloudPath, cancellationToken);
        }
        else
        {
            await SyncLocalDeletionAsync(cloudPath, explicitDelete, cancellationToken);
        }
    }

    private Task SyncLocalDeletionAsync(string cloudPath, CancellationToken cancellationToken) =>
        SyncLocalDeletionAsync(cloudPath, explicitDelete: false, cancellationToken);

    private async Task SyncLocalDeletionAsync(
        string cloudPath,
        bool explicitDelete,
        CancellationToken cancellationToken)
    {
        if (!explicitDelete) return;
        string target = explicitDelete && HasRemoteNode(cloudPath)
            ? cloudPath
            : _state.ManagedPaths
                .Where(path => IsAtOrBelow(cloudPath, path))
                .Where(path =>
                {
                    string localPath = CloudPath.LocalPath(_root, path);
                    return !File.Exists(localPath) && !Directory.Exists(localPath);
                })
                .OrderBy(CloudPath.Depth)
                .FirstOrDefault() ?? cloudPath;
        if ((!explicitDelete && !_state.ManagedPaths.Contains(target)) || !HasRemoteNode(target))
        {
            return;
        }

        await DeleteRemoteNodeAsync(target, cancellationToken);
    }

    private async Task DeleteRemoteNodeAsync(string target, CancellationToken cancellationToken)
    {
        Exception? transferError = null;
        _status.BeginTransfer(target);
        try
        {
            await _accessDeniedRetries.ExecuteAsync(target, async () =>
            {
                await _api.DeleteNodeAsync(target, cancellationToken);
                return true;
            });
            lock (_nodesSync)
            {
                foreach (string path in _nodes.Keys
                             .Where(path => IsAtOrBelow(path, target))
                             .ToArray())
                {
                    _nodes.Remove(path);
                }
            }

            foreach (string path in _state.ManagedPaths
                         .Where(path => IsAtOrBelow(path, target))
                         .ToArray())
            {
                _state.ManagedPaths.Remove(path);
                _state.ManagedVersions.Remove(path);
                _state.LocalFingerprints.Remove(path);
            }
            _store.SaveState(_state);
        }
        catch (Exception exception)
        {
            transferError = exception;
            throw;
        }
        finally
        {
            _status.EndTransfer(target, transferError);
        }
    }

    private async Task HandleDeleteNotificationAsync(
        DeletionRequest request,
        CancellationToken cancellationToken)
    {
        try
        {
            await _refreshLock.WaitAsync(cancellationToken);
            try
            {
                if (HasRemoteNode(request.CloudPath))
                {
                    await DeleteRemoteNodeAsync(request.CloudPath, cancellationToken);
                }
            }
            finally
            {
                _refreshLock.Release();
            }

            CompleteDelete(request, success: true);
        }
        catch (Exception exception)
        {
            AppLog.Error($"Облачное удаление {request.CloudPath} отклонено.", exception);
            try
            {
                CompleteDelete(request, success: false);
            }
            catch (Exception completionException)
            {
                AppLog.Error(
                    $"Не удалось передать Windows отказ удаления {request.CloudPath}.",
                    completionException);
            }
        }
    }

    private void QueueDeleteNotification(DeletionRequest request)
    {
        _ = Task.Run(async () =>
        {
            using CancellationTokenSource timeout = CancellationTokenSource.CreateLinkedTokenSource(
                _localSyncShutdown.Token);
            timeout.CancelAfter(TimeSpan.FromSeconds(50));
            await HandleDeleteNotificationAsync(request, timeout.Token);
        });
    }

    private async Task SyncLocalDirectoryAsync(string cloudPath, CancellationToken cancellationToken)
    {
        string localPath = CloudPath.LocalPath(_root, cloudPath);
        if (!Directory.Exists(localPath)) return;
        if (TryRetireAbsentEntry(cloudPath, localPath)) return;
        bool placeholder = CloudFilePinning.ReadPlaceholderState(localPath, out _);
        if (_state.ManagedPaths.Contains(cloudPath)
            && !HasRemoteNode(cloudPath)
            && placeholder
            && CloudFilePinning.IsInSync(localPath))
        {
            return;
        }

        await EnsureRemoteFoldersAsync(cloudPath, cancellationToken);
        if (!placeholder)
        {
            CloudFilePinning.ConvertToPlaceholder(localPath, cloudPath);
        }
        else if (!CloudFilePinning.IsInSync(localPath))
        {
            CloudFilePinning.MarkInSync(localPath);
        }
    }

    private async Task EnsureRemoteFoldersAsync(string cloudPath, CancellationToken cancellationToken)
    {
        if (cloudPath.Length == 0)
        {
            return;
        }

        string current = "";
        foreach (string segment in CloudPath.Normalize(cloudPath).Split('/'))
        {
            string parent = current;
            current = current.Length == 0 ? segment : $"{current}/{segment}";
            CloudNode? existing = GetRemoteNode(current);
            if (existing is not null)
            {
                if (!existing.IsFolder)
                {
                    throw new IOException($"Облачный путь занят файлом: {current}");
                }

                _accessDeniedRetries.Forget(current);
                _status.ClearFileError(current);
                continue;
            }

            CloudNode created = await _accessDeniedRetries.ExecuteAsync(
                current, () => _api.CreateFolderAsync(parent, segment, cancellationToken));
            created.Path = CloudPath.Normalize(created.Path);
            lock (_nodesSync)
            {
                _nodes[created.Path] = created;
            }
            _state.ManagedPaths.Add(created.Path);
            _state.ManagedVersions[created.Path] = NodeSignature(created);
            _store.SaveState(_state);
            _status.ClearFileError(created.Path);
        }
    }

    private sealed class LocalVariantException(string message) : IOException("download_integrity: " + message);
    // This state survives a restart and prevents a subsequent edit from silently
    // resolving a conflict by replacing the server version.
    private const string VariantPending = "variant-pending:";

    private async Task SyncLocalFileAsync(string cloudPath, CancellationToken cancellationToken)
    {
        string localPath = CloudPath.LocalPath(_root, cloudPath);
        if (!File.Exists(localPath))
        {
            return;
        }

        if (TryRetireAbsentEntry(cloudPath, localPath)) return;

        bool managed = _state.ManagedPaths.Contains(cloudPath);
        bool placeholder;
        bool inSync;
        try { placeholder = CloudFilePinning.ReadPlaceholderState(localPath, out inSync); }
        catch (IOException ex) when (PlaceholderRecovery.IsCorruptMetadata(ex.HResult) && managed && HasRemoteNode(cloudPath))
        {
            QuarantineCorruptPlaceholder(cloudPath, localPath);
            return;
        }
        string fingerprint = LocalFingerprint(localPath);
        string known = _state.LocalFingerprints.GetValueOrDefault(cloudPath, "");
        bool pending = known.StartsWith(VariantPending, StringComparison.Ordinal);
        if (managed && placeholder && inSync && !pending)
        {
            return;
        }
        if (managed && (pending || known.Equals(fingerprint, StringComparison.Ordinal)))
        {
            var reference = GetRemoteNode(cloudPath);
            // A previous POST may already be committed even if Windows refused its in-sync mark.
            if (reference is not null && await TryAdoptMatchingRemoteFileAsync(
                    cloudPath, localPath, reference, placeholder, cancellationToken))
                return;
            if (!placeholder || pending)
            {
                if (!pending)
                {
                    _state.LocalFingerprints[cloudPath] = VariantPending + fingerprint;
                    _store.SaveState(_state);
                }
                if (placeholder || reference is null || reference.IsFolder || !ClientUpdater.IsValidSha256(reference.Checksum))
                    throw new LocalVariantException("Нет данных для сравнения версий. Исходный файл не изменён.");
                if (HasRemoteNode(PlaceholderRecovery.FolderName))
                    throw new LocalVariantException("Папка восстановления занята. Исходный файл не изменён.");
                (string Hash, DateTime Modified) copy;
                try
                {
                    copy = await PlaceholderRecovery.SnapshotVariantAsync(_root, cloudPath, fingerprint, cancellationToken);
                }
                catch (Exception ex) when ((ex is IOException or UnauthorizedAccessException) && !IsSharingViolation(ex))
                {
                    throw new LocalVariantException($"Копия не подтверждена (0x{ex.HResult:X8}). Исходный файл не изменён.");
                }
                AppLog.Info($"Local variant: local={copy.Hash[..12]} modified_utc={copy.Modified:O} " +
                    $"remote={reference.Checksum[..12]} path={cloudPath}");
                throw new LocalVariantException($"Файлы различаются. Копия сохранена в {PlaceholderRecovery.FolderName}. " +
                    "Чтобы отправить свой вариант отдельно, сохраните его под новым именем.");
            }
        }
        CloudNode? remote = managed ? null : GetRemoteNode(cloudPath);
        if (remote is not null)
        {
            if (await TryAdoptMatchingRemoteFileAsync(
                    cloudPath,
                    localPath,
                    remote,
                    placeholder,
                    cancellationToken))
            {
                return;
            }

            throw new IOException($"Локальный файл конфликтует с облачным объектом: {cloudPath}");
        }

        await EnsureRemoteFoldersAsync(CloudPath.Parent(cloudPath), cancellationToken);
        await WaitForStableFileAsync(localPath, cancellationToken);
        string uploadedFingerprint = LocalFingerprint(localPath);
        Exception? transferError = null;
        _status.BeginTransfer(cloudPath);
        try
        {
            CloudNode uploaded = await _accessDeniedRetries.ExecuteAsync(
                cloudPath, () => _api.UploadFileAsync(cloudPath, localPath, cancellationToken));
            uploaded.Path = CloudPath.Normalize(uploaded.Path);
            if (!uploaded.Path.Equals(cloudPath, StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidDataException(
                    $"Сервер сохранил файл по неожиданному пути: {uploaded.Path}");
            }

            lock (_nodesSync)
            {
                _nodes[cloudPath] = uploaded;
            }
            _state.ManagedPaths.Add(cloudPath);
            _state.ManagedVersions[cloudPath] = NodeSignature(uploaded);
            _state.LocalFingerprints[cloudPath] = uploadedFingerprint;
            _store.SaveState(_state);

            if (!LocalFingerprint(localPath).Equals(uploadedFingerprint, StringComparison.Ordinal))
            {
                throw new IOException($"Файл изменился во время загрузки и будет отправлен повторно: {cloudPath}");
            }

            if (!await VerifyLocalFileAsync(uploaded, localPath, placeholder, cancellationToken))
                throw new IOException("Во время отправки появился другой вариант файла. Локальные изменения ожидают отправки.");
        }
        catch (Exception exception)
        {
            transferError = exception;
            throw;
        }
        finally
        {
            _status.EndTransfer(cloudPath, transferError);
        }
    }

    private void QuarantineCorruptPlaceholder(string cloudPath, string localPath)
    {
        if (HasRemoteNode(PlaceholderRecovery.FolderName))
            throw new IOException("Recovery folder name conflicts with a cloud folder; originals preserved.");
        _internalDeletePaths[cloudPath] = DateTimeOffset.UtcNow.AddMinutes(5);
        string preserved = PlaceholderRecovery.Preserve(_root, cloudPath);
        _state.LocalFingerprints.Remove(cloudPath);
        _state.ManagedVersions.Remove(cloudPath);
        _namespaceIncomplete = true;
        if (++_preservedPlaceholders <= 5)
            AppLog.Warn($"Preserved corrupt placeholder {localPath} at {preserved}; cloud copy will be recreated.");
    }

    private async Task<bool> TryAdoptMatchingRemoteFileAsync(
        string cloudPath,
        string localPath,
        CloudNode remote,
        bool placeholder,
        CancellationToken cancellationToken)
    {
        await WaitForStableFileAsync(localPath, cancellationToken);
        if (!await VerifyLocalFileAsync(remote, localPath, placeholder, cancellationToken))
        {
            return false;
        }

        string fingerprint = LocalFingerprint(localPath);
        _state.ManagedPaths.Add(cloudPath);
        _state.ManagedVersions[cloudPath] = NodeSignature(remote);
        _state.LocalFingerprints[cloudPath] = fingerprint;
        _store.SaveState(_state);

        AppLog.Info($"Recovered matching local and cloud file state for {cloudPath}.");
        return true;
    }

    internal static Task<bool> RemoteContentMatchesAsync(
        CloudNode remote,
        string localPath,
        CancellationToken cancellationToken) => VerifyLocalFileAsync(remote, localPath, null, cancellationToken);

    private static async Task<bool> VerifyLocalFileAsync(
        CloudNode remote, string localPath, bool? markPlaceholder, CancellationToken cancellationToken)
    {
        if (remote.IsFolder || remote.Checksum.Length != 64)
        {
            return false;
        }

        string before = LocalFingerprint(localPath);
        FileInfo info = new(localPath);
        info.Refresh();
        if (info.Length != remote.SizeBytes)
        {
            return false;
        }

        await using FileStream source = new(
            localPath,
            FileMode.Open,
            FileAccess.Read,
            FileShare.Read,
            bufferSize: 1024 * 1024,
            useAsync: true);
        byte[] digest = await SHA256.HashDataAsync(source, cancellationToken);
        string after = LocalFingerprint(localPath);
        if (before != after || !Convert.ToHexString(digest).Equals(remote.Checksum, StringComparison.OrdinalIgnoreCase))
            return false;
        if (markPlaceholder.HasValue)
            CloudFilePinning.MarkVerifiedFile(localPath, remote.Path, markPlaceholder.Value);
        return true;
    }

    private static async Task WaitForStableFileAsync(string path, CancellationToken cancellationToken)
    {
        string previous = "";
        for (int attempt = 0; attempt < 8; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            string current;
            try
            {
                current = LocalFingerprint(path);
            }
            catch (IOException) when (attempt < 7)
            {
                await Task.Delay(350, cancellationToken);
                continue;
            }

            if (current == previous)
            {
                return;
            }

            previous = current;
            await Task.Delay(350, cancellationToken);
        }

        throw new IOException($"Файл продолжает изменяться: {path}");
    }

    private bool TryGetCloudPath(string localPath, out string cloudPath)
    {
        string fullPath = Path.GetFullPath(localPath);
        string fullRoot = _root.TrimEnd(Path.DirectorySeparatorChar) + Path.DirectorySeparatorChar;
        if (!fullPath.StartsWith(fullRoot, StringComparison.OrdinalIgnoreCase))
        {
            cloudPath = "";
            return false;
        }

        return CloudPath.TryNormalize(Path.GetRelativePath(_root, fullPath), out cloudPath)
            && cloudPath.Length > 0 && !PlaceholderRecovery.IsRecoveryPath(cloudPath)
            && !CloudPath.IsLocalMetadata(cloudPath);
    }

    private bool HasRemoteNode(string cloudPath) => GetRemoteNode(cloudPath) is not null;

    private CloudNode? GetRemoteNode(string cloudPath)
    {
        lock (_nodesSync)
        {
            return _nodes.GetValueOrDefault(cloudPath);
        }
    }

    private static string LocalFingerprint(string localPath)
    {
        FileInfo info = new(localPath);
        info.Refresh();
        return $"{info.Length}:{info.LastWriteTimeUtc.Ticks}";
    }

    /// <summary>
    /// Есть ли на диске правки, которые ещё не доехали до облака.
    /// </summary>
    private bool HasUnsyncedLocalChanges(string cloudPath, string localPath)
    {
        if (!File.Exists(localPath))
        {
            return false;
        }

        try
        {
            if (CloudFilePinning.IsPlaceholder(localPath) && CloudFilePinning.IsInSync(localPath))
            {
                return false;
            }

            string known = _state.LocalFingerprints.GetValueOrDefault(cloudPath, "");
            if (known.Length == 0)
            {
                // Отпечатка нет — успешной выгрузки этого содержимого не было.
                return true;
            }

            return !LocalFingerprint(localPath).Equals(known, StringComparison.Ordinal);
        }
        catch (IOException)
        {
            return true;
        }
        catch (UnauthorizedAccessException)
        {
            return true;
        }
    }

    /// <summary>
    /// Сохранить локальные правки рядом как *_CONFLICT_*, прежде чем заменять файл.
    /// Копия не входит в ManagedPaths, поэтому следующий проход выгрузит её в облако
    /// как отдельный файл, и пользователь ничего не теряет.
    /// </summary>
    private bool TryPreserveConflictCopy(string cloudPath, string localPath)
    {
        try
        {
            string directory = Path.GetDirectoryName(localPath) ?? _root;
            string stem = Path.GetFileNameWithoutExtension(localPath);
            string extension = Path.GetExtension(localPath);
            string stamp = DateTimeOffset.Now.ToString("yyyyMMdd_HHmmss");
            string candidate = Path.Combine(directory, $"{stem}_CONFLICT_{stamp}{extension}");
            for (int attempt = 1; File.Exists(candidate) && attempt < 1000; attempt++)
            {
                candidate = Path.Combine(directory, $"{stem}_CONFLICT_{stamp}_{attempt}{extension}");
            }

            if (File.Exists(candidate))
            {
                return false;
            }

            File.SetAttributes(localPath, File.GetAttributes(localPath) & ~FileAttributes.ReadOnly);
            File.Copy(localPath, candidate, overwrite: false);
            QueueLocalChange(candidate);
            AppLog.Warn(
                $"Обнаружены несинхронизированные локальные правки {cloudPath}: сохранены как {candidate}.");
            Console.Error.WriteLine($"Конфликт: локальная версия сохранена как {candidate}");
            _status.SetState(
                ClientRunState.Syncing,
                "Сохранена конфликтная копия",
                Path.GetFileName(candidate));
            return true;
        }
        catch (Exception exception)
        {
            AppLog.Error($"Не удалось сохранить конфликтную копию для {cloudPath}.", exception);
            return false;
        }
    }

    private void CreateMissingPlaceholders(
        IEnumerable<CloudNode> nodes,
        HashSet<string> nextManaged,
        Dictionary<string, string> nextVersions)
    {
        foreach (var group in nodes.GroupBy(node => CloudPath.Parent(node.Path), StringComparer.OrdinalIgnoreCase))
        {
            try { CreateMissingPlaceholderGroup(group, nextManaged, nextVersions); }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or COMException or ArgumentException)
            {
                _namespaceIncomplete = true;
                if (++_deferredPlaceholders <= 5) AppLog.Error($"Placeholder creation deferred for folder {group.Key}.", ex);
                foreach (CloudNode node in group.Where(node => _state.ManagedPaths.Contains(node.Path)))
                {
                    nextManaged.Add(node.Path);
                    nextVersions.TryAdd(node.Path, _state.ManagedVersions.GetValueOrDefault(node.Path, ""));
                }
            }
        }
    }

    private void CreateMissingPlaceholderGroup(
        IEnumerable<CloudNode> nodes,
        HashSet<string> nextManaged,
        Dictionary<string, string> nextVersions)
    {
        foreach (IGrouping<string, CloudNode> parentGroup in nodes.GroupBy(
                     node => CloudPath.Parent(node.Path),
                     StringComparer.OrdinalIgnoreCase))
        {
            string localParent = parentGroup.Key.Length == 0
                ? _root
                : CloudPath.LocalPath(_root, parentGroup.Key);
            // Mixed-identity native batches can return S_OK yet leave unreadable
            // metadata (0x8007016B). One entry per call passes real-catalog verification.
            foreach (CloudNode[] batch in parentGroup.Chunk(1))
            {
                List<CloudNode> create = [];
                foreach (CloudNode node in batch)
                {
                    string localPath = CloudPath.LocalPath(_root, node.Path);
                    string signature = NodeSignature(node);
                    bool exists = File.Exists(localPath) || Directory.Exists(localPath);
                    if (exists && !node.IsFolder && _state.ManagedPaths.Contains(node.Path))
                    {
                        try
                        {
                            try
                            {
                                bool isPlaceholder = CloudFilePinning.ReadPlaceholderState(localPath, out _);
                                string known = _state.LocalFingerprints.GetValueOrDefault(node.Path, "");
                                if (!_state.ManagedVersions.GetValueOrDefault(node.Path, "").Equals(signature, StringComparison.Ordinal)
                                    && (known.StartsWith(VariantPending, StringComparison.Ordinal)
                                        || (!isPlaceholder && known == LocalFingerprint(localPath))))
                                {
                                    // Size and mtime do not prove an ordinary file is disposable.
                                    nextManaged.Add(node.Path);
                                    nextVersions[node.Path] = _state.ManagedVersions.GetValueOrDefault(node.Path, "");
                                    _pendingLocalChanges.TryAdd(node.Path, DateTimeOffset.UtcNow);
                                    continue;
                                }
                            }
                            catch (IOException ex) when (PlaceholderRecovery.IsCorruptMetadata(ex.HResult))
                            {
                                QuarantineCorruptPlaceholder(node.Path, localPath);
                                exists = false;
                            }
                        }
                        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                        {
                            _namespaceIncomplete = true;
                            if (++_deferredPlaceholders <= 5)
                                AppLog.Error($"Cloud metadata recovery deferred: {node.Path} (0x{ex.HResult:X8})", ex);
                            nextManaged.Add(node.Path);
                            nextVersions[node.Path] = _state.ManagedVersions.GetValueOrDefault(node.Path, "");
                            continue;
                        }
                    }
                    if (exists
                        && _state.ManagedPaths.Contains(node.Path)
                        && !node.IsFolder
                        && !_state.ManagedVersions.GetValueOrDefault(node.Path, "").Equals(
                            signature,
                            StringComparison.Ordinal))
                    {
                        // Облачная версия изменилась. Локальный файл здесь удаляется и
                        // заменяется плейсхолдером новой версии, поэтому несохранённые
                        // локальные правки (например, когда upload упал — файл был занят
                        // Word или сервер ответил 403) исчезли бы без следа.
                        if (HasUnsyncedLocalChanges(node.Path, localPath)
                            && !TryPreserveConflictCopy(node.Path, localPath))
                        {
                            Console.Error.WriteLine(
                                $"Локальные правки сохранены как есть, замена отложена: {localPath}");
                            nextManaged.Add(node.Path);
                            nextVersions[node.Path] = _state.ManagedVersions.GetValueOrDefault(node.Path, "");
                            continue;
                        }

                        RemoveManagedPath(node.Path);
                        exists = File.Exists(localPath) || Directory.Exists(localPath);
                    }
                    if (!exists)
                    {
                        create.Add(node);
                    }
                    else if (_state.ManagedPaths.Contains(node.Path))
                    {
                        nextManaged.Add(node.Path);
                        nextVersions[node.Path] = exists && !node.IsFolder
                            ? _state.ManagedVersions.GetValueOrDefault(node.Path, "")
                            : signature;
                    }
                    else
                    {
                        Console.Error.WriteLine($"Пропущена локальная коллизия: {localPath}");
                    }
                }

                if (create.Count == 0)
                {
                    continue;
                }

                using NativePlaceholderBatch native = new(create);
                HRESULT result = PInvoke.CfCreatePlaceholders(
                    CloudFilePinning.NativePath(localParent),
                    native.Infos,
                    CF_CREATE_FLAGS.CF_CREATE_FLAG_NONE,
                    out uint processed);
                // Preserve successful entries even when another entry in the batch fails.
                int succeeded = 0;
                for (int index = 0; index < Math.Min(processed, (uint)create.Count); index++)
                {
                    if (native.Infos[index].Result.Value < 0) continue;
                    CloudNode node = create[index];
                    succeeded++;
                    _createdPlaceholders++;
                    nextManaged.Add(node.Path);
                    nextVersions[node.Path] = NodeSignature(node);
                    // Dispose persists these if shutdown interrupts a large namespace pass.
                    _state.ManagedPaths.Add(node.Path);
                    _state.ManagedVersions[node.Path] = NodeSignature(node);
                    CloudFilePinning.RefreshShell(CloudPath.LocalPath(_root, node.Path));
                }
                if (succeeded != create.Count)
                {
                    _namespaceIncomplete = true;
                    if (_deferredPlaceholders < 5)
                        AppLog.Warn($"CfAPI created {succeeded}/{create.Count} entries in {localParent}; HRESULT=0x{result.Value:X8}.");
                    _deferredPlaceholders += create.Count - succeeded;
                    foreach (CloudNode node in create.Where(node => !nextManaged.Contains(node.Path) && _state.ManagedPaths.Contains(node.Path)))
                    {
                        nextManaged.Add(node.Path);
                        nextVersions[node.Path] = _state.ManagedVersions.GetValueOrDefault(node.Path, "");
                    }
                }
            }
        }
    }

    private void RemoveManagedPath(string cloudPath)
    {
        string localPath = CloudPath.LocalPath(_root, cloudPath);
        bool deleted = false;
        _internalDeletePaths[cloudPath] = DateTimeOffset.UtcNow.AddSeconds(5);
        try
        {
            if (File.Exists(localPath))
            {
                File.SetAttributes(localPath, File.GetAttributes(localPath) & ~FileAttributes.ReadOnly);
                File.Delete(localPath);
                deleted = true;
            }
            else if (Directory.Exists(localPath))
            {
                Directory.Delete(localPath, recursive: false);
                deleted = true;
            }
        }
        catch (IOException)
        {
            // Preserve a non-empty directory or an in-use file; retry on the next full snapshot.
        }
        catch (UnauthorizedAccessException)
        {
            // Preserve local data rather than forcing a destructive cleanup.
        }
        finally
        {
            if (!deleted)
            {
                _internalDeletePaths.TryRemove(cloudPath, out _);
            }
        }
    }

    private bool IsRetiredDownload(string path)
    {
        if (!_hasSnapshot || _visiblePaths.Contains(path) || HasRemoteNode(path)
            || _state.ManagedPaths.Contains(path) || _pendingLocalChanges.ContainsKey(path)) return false;
        // File.Exists also returns false on access denied. Only accept proven absence.
        try { File.GetAttributes(CloudPath.LocalPath(_root, path)); }
        catch (FileNotFoundException) { return true; }
        catch (DirectoryNotFoundException) { return true; }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { }
        return false;
    }

    private bool TryRetireAbsentEntry(string cloudPath, string localPath)
    {
        lock (_nodesSync)
        {
            if (!_hasSnapshot || _visiblePaths.Contains(cloudPath) || _nodes.ContainsKey(cloudPath)) return false;
        }
        bool retiredAncestor = false;
        for (string parent = CloudPath.Parent(cloudPath); parent.Length > 0; parent = CloudPath.Parent(parent))
        {
            if (_state.ManagedPaths.Contains(parent) && !_visiblePaths.Contains(parent) && !HasRemoteNode(parent))
            {
                retiredAncestor = true;
                break;
            }
        }
        // Also recover orphan placeholders whose tracking was lost by older clients.
        if (!_state.ManagedPaths.Contains(cloudPath) && !retiredAncestor)
        {
            if (!CloudFilePinning.ReadPlaceholderState(localPath, out _)) return false;
            // A local rename/copy carries its original identity and is not a stale
            // placeholder for the destination. Leave it to the normal upload path.
            string origin = CloudFilePinning.ReadPlaceholderIdentity(localPath, out bool needsCloudData);
            if (!origin.Equals(cloudPath, StringComparison.OrdinalIgnoreCase)
                && (Directory.Exists(localPath) || !needsCloudData || HasRemoteNode(origin))) return false;
            // A renamed sparse copy cannot be uploaded if its backing identity disappeared.
            // Preserve its local ranges by rename, never by opening the file for copying.
        }
        if (!RetireMissingPath(cloudPath))
        {
            _store.SaveState(_state);
            throw new IOException($"Remote removal is deferred; local data preserved: {cloudPath}");
        }
        _store.SaveState(_state);
        return true;
    }

    private bool RetireMissingPath(string cloudPath)
    {
        string localPath = CloudPath.LocalPath(_root, cloudPath);
        // Never discard ownership on a sharing violation: otherwise recovery uploads
        // the orphan as a new file and hydrates a remote path that no longer exists.
        _state.ManagedPaths.Add(cloudPath);
        _internalDeletePaths[cloudPath] = DateTimeOffset.UtcNow.AddMinutes(5);
        try
        {
            bool exists;
            try { File.GetAttributes(localPath); exists = true; }
            catch (FileNotFoundException) { exists = false; }
            catch (DirectoryNotFoundException) { exists = false; }
            if (exists)
            {
                if (HasRemoteNode(PlaceholderRecovery.FolderName))
                    throw new IOException("Recovery folder name conflicts with a cloud folder; originals preserved.");
                // A rename preserves dirty and partially hydrated data without reading
                // missing ranges or racing an editor by copying then deleting its file.
                string preserved = PlaceholderRecovery.Preserve(_root, cloudPath);
                AppLog.Warn($"Remote entry removed or no longer visible: {cloudPath}; local entry preserved at {preserved}.");
            }
            _state.ManagedPaths.Remove(cloudPath);
            _state.ManagedVersions.Remove(cloudPath);
            _state.LocalFingerprints.Remove(cloudPath);
            _state.AppliedOfflineVersions.Remove(cloudPath);
            _pendingLocalChanges.TryRemove(cloudPath, out _);
            _explicitLocalDeletes.TryRemove(cloudPath, out _);
            _status.ClearFileError(cloudPath);
            return true;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _internalDeletePaths.TryRemove(cloudPath, out _);
            _namespaceIncomplete = true;
            _status.RecordFileError(cloudPath, ex);
            if (++_deferredPlaceholders <= 5)
                AppLog.Error($"Remote removal deferred; tracking and local data preserved: {cloudPath}", ex);
            return false;
        }
    }

    private bool IsInternalDelete(string cloudPath)
    {
        if (!_internalDeletePaths.TryGetValue(cloudPath, out DateTimeOffset expiresAt))
        {
            return false;
        }
        if (expiresAt >= DateTimeOffset.UtcNow)
        {
            return true;
        }

        _internalDeletePaths.TryRemove(cloudPath, out _);
        return false;
    }

    private unsafe void ConnectSyncRoot()
    {
        if (_current is not null)
        {
            throw new InvalidOperationException("В процессе уже подключён CfAPI provider.");
        }

        CF_CALLBACK_REGISTRATION[] callbacks =
        [
            new()
            {
                Type = CF_CALLBACK_TYPE.CF_CALLBACK_TYPE_FETCH_DATA,
                Callback = CallbackDelegates.FetchData,
            },
            new()
            {
                Type = CF_CALLBACK_TYPE.CF_CALLBACK_TYPE_CANCEL_FETCH_DATA,
                Callback = CallbackDelegates.CancelFetchData,
            },
            new()
            {
                Type = CF_CALLBACK_TYPE.CF_CALLBACK_TYPE_NOTIFY_FILE_OPEN_COMPLETION,
                Callback = CallbackDelegates.NotifyFileOpen,
            },
            new()
            {
                Type = CF_CALLBACK_TYPE.CF_CALLBACK_TYPE_NOTIFY_FILE_CLOSE_COMPLETION,
                Callback = CallbackDelegates.NotifyFileClose,
            },
            new()
            {
                Type = CF_CALLBACK_TYPE.CF_CALLBACK_TYPE_NOTIFY_DELETE,
                Callback = CallbackDelegates.NotifyDelete,
            },
            new()
            {
                Type = CF_CALLBACK_TYPE.CF_CALLBACK_TYPE_NONE,
                Callback = null!,
            },
        ];
        _current = this;
        HRESULT result = PInvoke.CfConnectSyncRoot(
            _root,
            callbacks,
            null,
            CF_CONNECT_FLAGS.CF_CONNECT_FLAG_REQUIRE_FULL_FILE_PATH
                | CF_CONNECT_FLAGS.CF_CONNECT_FLAG_REQUIRE_PROCESS_INFO,
            out _connectionKey);
        if (result.Failed)
        {
            _current = null;
            result.ThrowOnFailure();
        }

        _connected = true;
    }

    private void QueueHydration(HydrationRequest request)
    {
        (long start, long end) = HydrationRange(request.FileSize, request.Offset, request.Length);
        long requiredLength = request.Length == -1
            ? request.FileSize - request.Offset
            : Math.Min(request.Length, request.FileSize - request.Offset);
        HydrationRequests.Pending pending = _hydrations.Add(
            request.TransferKey, request.RequestKey, request.Offset, requiredLength);
        long queuedAt = Stopwatch.GetTimestamp();
        _ = Task.Run(async () =>
        {
            Exception? transferError = null;
            string outcome = "completed";
            try
            {
                _status.BeginTransfer(request.CloudPath);
                AppLog.Info($"Hydration started: {request.CloudPath}; transfer={request.TransferKey}; "
                    + $"request={request.RequestKey}; offset={start}; bytes={end - start}; "
                    + $"queue_ms={Stopwatch.GetElapsedTime(queuedAt).TotalMilliseconds:F0}.");
                await HydrateAsync(request, pending.Token);
            }
            catch (OperationCanceledException) when (pending.Token.IsCancellationRequested)
            {
                outcome = "cancelled";
            }
            catch (Exception exception)
            {
                outcome = "failed";
                transferError = exception;
                AppLog.Error($"Не удалось загрузить {request.CloudPath}.", exception);
                Console.Error.WriteLine($"Не удалось загрузить {request.CloudPath}: {exception.Message}");
                CompleteTransferFailure(request);
            }
            finally
            {
                _hydrations.Complete(pending);
                AppLog.Info($"Hydration {outcome}: {request.CloudPath}; transfer={request.TransferKey}; "
                    + $"request={request.RequestKey}; offset={start}; bytes={end - start}; "
                    + $"elapsed_ms={Stopwatch.GetElapsedTime(queuedAt).TotalMilliseconds:F0}.");
                Interlocked.Exchange(ref _cacheCheckRequested, 1);
                _status.EndTransfer(request.CloudPath, transferError);
            }
        });
    }

    private async Task HydrateAsync(HydrationRequest request, CancellationToken cancellationToken)
    {
        CloudNode? node;
        lock (_nodesSync)
        {
            node = _nodes.GetValueOrDefault(request.CloudPath);
            if (node is null && !_hasSnapshot)
                throw new IOException("Список файлов ещё не получен; повторите открытие.");
            if (node is null)
                throw new MissingCloudEntryException();
        }
        if (node.IsFolder || node.SizeBytes != request.FileSize)
            throw new InvalidDataException("download_integrity: размер файла изменился, требуется обновить список.");
        (long start, long end) = HydrationRange(request.FileSize, request.Offset, request.Length);
        bool verifyWhole = start < end && request.FileSize <= TransferChunkBytes && node.Checksum.Length > 0;
        long position = start;
        while (position < end)
        {
            int length = checked((int)Math.Min(TransferChunkBytes, end - position));
            // Bound 4 MB buffers without dropping callbacks or blocking other files for a whole download.
            await _hydrationSlots.WaitAsync(cancellationToken);
            try
            {
                byte[] bytes = verifyWhole
                    ? await _verifiedDownloads.GetAsync(request.CloudPath, node.Checksum, request.TransferKey,
                        token => _api.DownloadRangeAsync(request.CloudPath, 0, checked((int)request.FileSize), request.FileSize, token),
                        cancellationToken)
                    : await _api.DownloadRangeAsync(request.CloudPath, position, length, request.FileSize, cancellationToken);
                cancellationToken.ThrowIfCancellationRequested();
                if (GetRemoteNode(request.CloudPath) is not { } current || NodeSignature(current) != NodeSignature(node))
                    throw new IOException("Облачная версия изменилась во время загрузки.");
                TransferData(request, position, bytes, verifyWhole ? (int)position : 0, length);
                position += length;
            }
            finally
            {
                _hydrationSlots.Release();
            }
        }
    }

    internal static void VerifyDownloadedBytes(byte[] bytes, string checksum)
    {
        if (!Convert.ToHexString(SHA256.HashData(bytes)).Equals(checksum, StringComparison.OrdinalIgnoreCase))
            throw new InvalidDataException("download_integrity: SHA-256 загруженного файла не совпадает с облаком.");
    }

    internal static (long Start, long End) HydrationRange(long fileSize, long offset, long length)
    {
        if (fileSize < 0 || offset < 0 || offset > fileSize || length < -1)
        {
            throw new ArgumentOutOfRangeException(nameof(offset), "Invalid hydration range.");
        }
        if (length == 0 || offset == fileSize)
        {
            return (offset, offset);
        }
        long end = length == -1 || length >= fileSize - offset ? fileSize : offset + length;
        long padding = (Alignment - end % Alignment) % Alignment;
        end += Math.Min(padding, fileSize - end);
        return (offset / Alignment * Alignment, end);
    }

    private static unsafe void TransferData(HydrationRequest request, long offset, byte[] bytes, int bufferOffset, int length)
    {
        fixed (byte* buffer = bytes.AsSpan(bufferOffset, length))
        {
            CF_OPERATION_INFO operation = CreateOperationInfo(request);
            CF_OPERATION_PARAMETERS parameters = new()
            {
                ParamSize = TransferDataParameterSize(),
            };
            parameters.TransferData.Flags = CF_OPERATION_TRANSFER_DATA_FLAGS.CF_OPERATION_TRANSFER_DATA_FLAG_NONE;
            parameters.TransferData.CompletionStatus = (NTSTATUS)0;
            parameters.TransferData.Buffer = buffer;
            parameters.TransferData.Offset = offset;
            parameters.TransferData.Length = length;
            PInvoke.CfExecute(operation, ref parameters).ThrowOnFailure();
        }
    }

    private static unsafe void CompleteTransferFailure(HydrationRequest request)
    {
        (long start, long end) = HydrationRange(request.FileSize, request.Offset, request.Length);
        if (start == end) return;
        CF_OPERATION_INFO operation = CreateOperationInfo(request);
        CF_OPERATION_PARAMETERS parameters = new()
        {
            ParamSize = TransferDataParameterSize(),
        };
        parameters.TransferData.Flags = CF_OPERATION_TRANSFER_DATA_FLAGS.CF_OPERATION_TRANSFER_DATA_FLAG_NONE;
        parameters.TransferData.CompletionStatus = (NTSTATUS)UnsuccessfulNtStatus;
        parameters.TransferData.Buffer = null;
        parameters.TransferData.Offset = start;
        parameters.TransferData.Length = end - start;
        PInvoke.CfExecute(operation, ref parameters);
    }

    private static unsafe CF_OPERATION_INFO CreateOperationInfo(HydrationRequest request) => new()
    {
        StructSize = (uint)sizeof(CF_OPERATION_INFO),
        Type = CF_OPERATION_TYPE.CF_OPERATION_TYPE_TRANSFER_DATA,
        ConnectionKey = request.ConnectionKey,
        TransferKey = request.TransferKey,
        RequestKey = request.RequestKey,
    };

    private static unsafe uint TransferDataParameterSize() => checked((uint)(
        Marshal.OffsetOf<CF_OPERATION_PARAMETERS>(nameof(CF_OPERATION_PARAMETERS.Anonymous)).ToInt32()
        + sizeof(CF_OPERATION_PARAMETERS._Anonymous_e__Union._TransferData_e__Struct)));

    private int GetObjectCount()
    {
        lock (_nodesSync)
        {
            return _nodes.Count;
        }
    }

    private static unsafe void OnFetchData(CF_CALLBACK_INFO* info, CF_CALLBACK_PARAMETERS* parameters)
    {
        CloudFilesProvider? provider = _current;
        if (provider is null || info is null || parameters is null || info->FileIdentity is null)
        {
            return;
        }

        try
        {
            ReadOnlySpan<byte> identity = new(info->FileIdentity, checked((int)info->FileIdentityLength));
            string cloudPath = FileIdentityCodec.Decode(identity);
            provider.QueueHydration(new HydrationRequest(
                cloudPath,
                info->FileSize,
                parameters->FetchData.RequiredFileOffset,
                parameters->FetchData.RequiredLength,
                info->ConnectionKey,
                info->TransferKey,
                info->RequestKey));
        }
        catch (Exception exception)
        {
            Console.Error.WriteLine($"Некорректный запрос CfAPI: {exception.Message}");
        }
    }

    private static unsafe void OnCancelFetchData(CF_CALLBACK_INFO* info, CF_CALLBACK_PARAMETERS* parameters)
    {
        CloudFilesProvider? provider = _current;
        if (provider is not null && info is not null && parameters is not null)
        {
            int cancelled = provider._hydrations.Cancel(info->TransferKey, info->RequestKey,
                parameters->Cancel.FetchData.FileOffset, parameters->Cancel.FetchData.Length);
            AppLog.Info($"Hydration cancellation: transfer={info->TransferKey}; request={info->RequestKey}; "
                + $"offset={parameters->Cancel.FetchData.FileOffset}; bytes={parameters->Cancel.FetchData.Length}; "
                + $"flags={parameters->Cancel.Flags}; cancelled_callbacks={cancelled}.");
        }
    }

    private static unsafe void OnNotifyFileOpen(
        CF_CALLBACK_INFO* info,
        CF_CALLBACK_PARAMETERS* parameters)
    {
        CloudFilesProvider? provider = _current;
        if (provider is null || info is null || IsCurrentProcess(info))
        {
            return;
        }

        if (TryDecodeCallbackPath(info, out string cloudPath))
        {
            provider.RecordFileOpen(cloudPath);
        }
    }

    private static unsafe void OnNotifyFileClose(
        CF_CALLBACK_INFO* info,
        CF_CALLBACK_PARAMETERS* parameters)
    {
        CloudFilesProvider? provider = _current;
        if (provider is null || info is null || IsCurrentProcess(info))
        {
            return;
        }

        if (TryDecodeCallbackPath(info, out string cloudPath))
        {
            provider.RecordFileClose(cloudPath);
        }
    }

    private static unsafe bool TryDecodeCallbackPath(
        CF_CALLBACK_INFO* info,
        out string cloudPath)
    {
        cloudPath = "";
        if (info->FileIdentity is null || info->FileIdentityLength == 0)
        {
            return false;
        }

        try
        {
            ReadOnlySpan<byte> identity = new(
                info->FileIdentity,
                checked((int)info->FileIdentityLength));
            cloudPath = FileIdentityCodec.Decode(identity);
            return true;
        }
        catch (Exception exception)
        {
            AppLog.Error("Некорректный CfAPI file identity.", exception);
            return false;
        }
    }

    private static unsafe bool IsCurrentProcess(CF_CALLBACK_INFO* info) =>
        info->ProcessInfo is not null
        && info->ProcessInfo->ProcessId == (uint)Environment.ProcessId;

    private static unsafe void OnNotifyDelete(CF_CALLBACK_INFO* info, CF_CALLBACK_PARAMETERS* parameters)
    {
        CloudFilesProvider? provider = _current;
        if (provider is null || info is null || parameters is null)
        {
            return;
        }

        DeletionRequest request = new(
            CloudPath: "",
            info->ConnectionKey,
            info->TransferKey,
            info->RequestKey);
        try
        {
            if (info->FileIdentity is null)
            {
                CompleteDelete(request, success: false);
                return;
            }

            ReadOnlySpan<byte> identity = new(
                info->FileIdentity,
                checked((int)info->FileIdentityLength));
            string cloudPath = FileIdentityCodec.Decode(identity);
            request = request with { CloudPath = cloudPath };
            bool undelete = parameters->Delete.Flags.HasFlag(
                CF_CALLBACK_DELETE_FLAGS.CF_CALLBACK_DELETE_FLAG_IS_UNDELETE);
            bool internalDelete = provider.IsInternalDelete(cloudPath);
            if (!ShouldPropagateDelete(internalDelete, undelete, provider.HasRemoteNode(cloudPath)))
            {
                CompleteDelete(request, success: true);
                return;
            }

            provider.QueueDeleteNotification(request);
        }
        catch (Exception exception)
        {
            AppLog.Error("Некорректное CfAPI-уведомление об удалении.", exception);
            try
            {
                CompleteDelete(request, success: false);
            }
            catch (Exception completionException)
            {
                AppLog.Error("Не удалось отклонить CfAPI-удаление.", completionException);
            }
        }
    }

    internal static bool ShouldPropagateDelete(
        bool internalDelete,
        bool undelete,
        bool remoteExists) =>
        !internalDelete && !undelete && remoteExists;

    private static unsafe void CompleteDelete(DeletionRequest request, bool success)
    {
        CF_OPERATION_INFO operation = new()
        {
            StructSize = (uint)sizeof(CF_OPERATION_INFO),
            Type = CF_OPERATION_TYPE.CF_OPERATION_TYPE_ACK_DELETE,
            ConnectionKey = request.ConnectionKey,
            TransferKey = request.TransferKey,
            RequestKey = request.RequestKey,
        };
        CF_OPERATION_PARAMETERS parameters = new()
        {
            ParamSize = checked((uint)(
                Marshal.OffsetOf<CF_OPERATION_PARAMETERS>(
                    nameof(CF_OPERATION_PARAMETERS.Anonymous)).ToInt32()
                + sizeof(CF_OPERATION_PARAMETERS._Anonymous_e__Union._AckDelete_e__Struct))),
        };
        parameters.AckDelete.Flags =
            CF_OPERATION_ACK_DELETE_FLAGS.CF_OPERATION_ACK_DELETE_FLAG_NONE;
        parameters.AckDelete.CompletionStatus = success
            ? (NTSTATUS)0
            : (NTSTATUS)UnsuccessfulNtStatus;
        PInvoke.CfExecute(operation, ref parameters).ThrowOnFailure();
    }

    private static Dictionary<string, CloudNode> BuildDesiredNodes(IEnumerable<CloudNode> source)
    {
        Dictionary<string, CloudNode> desired = new(StringComparer.OrdinalIgnoreCase);
        foreach (CloudNode node in source)
        {
            string path = CloudPath.Normalize(node.Path);
            if (path.Length == 0 || node.DeletedAt.Length > 0)
            {
                continue;
            }

            node.Path = path;
            desired[path] = node;
            string parent = CloudPath.Parent(path);
            while (parent.Length > 0)
            {
                desired.TryAdd(parent, new CloudNode
                {
                    NodeType = "folder",
                    Path = parent,
                    Name = Path.GetFileName(parent.Replace('/', Path.DirectorySeparatorChar)),
                });
                parent = CloudPath.Parent(parent);
            }
        }

        return desired;
    }

    private static string NodeSignature(CloudNode node) => node.IsFolder
        ? "folder"
        : string.Join(':', node.CurrentVersionId, node.Checksum, node.SizeBytes);

    private sealed unsafe class NativePlaceholderBatch : IDisposable
    {
        private readonly List<nint> _allocations = [];

        public NativePlaceholderBatch(IReadOnlyList<CloudNode> nodes)
        {
            Infos = new CF_PLACEHOLDER_CREATE_INFO[nodes.Count];
            for (int index = 0; index < nodes.Count; index++)
            {
                CloudNode node = nodes[index];
                nint name = Marshal.StringToHGlobalUni(Path.GetFileName(node.Path.Replace('/', Path.DirectorySeparatorChar)));
                byte[] identity = FileIdentityCodec.Encode(node.Path);
                nint identityPointer = Marshal.AllocHGlobal(identity.Length);
                Marshal.Copy(identity, 0, identityPointer, identity.Length);
                _allocations.Add(name);
                _allocations.Add(identityPointer);

                long created = ParseFileTime(node.CreatedAt);
                long updated = ParseFileTime(node.UpdatedAt);
                Infos[index] = new CF_PLACEHOLDER_CREATE_INFO
                {
                    RelativeFileName = (char*)name,
                    FsMetadata = new CF_FS_METADATA
                    {
                        BasicInfo = new FILE_BASIC_INFO
                        {
                            CreationTime = created,
                            LastAccessTime = updated,
                            LastWriteTime = updated,
                            ChangeTime = updated,
                            FileAttributes = (uint)(node.IsFolder ? FileAttributes.Directory : FileAttributes.Archive),
                        },
                        FileSize = node.IsFolder ? 0 : Math.Max(0, node.SizeBytes),
                    },
                    FileIdentity = (void*)identityPointer,
                    FileIdentityLength = (uint)identity.Length,
                    Flags = CF_PLACEHOLDER_CREATE_FLAGS.CF_PLACEHOLDER_CREATE_FLAG_MARK_IN_SYNC
                        | (node.IsFolder
                            ? CF_PLACEHOLDER_CREATE_FLAGS.CF_PLACEHOLDER_CREATE_FLAG_DISABLE_ON_DEMAND_POPULATION
                            : CF_PLACEHOLDER_CREATE_FLAGS.CF_PLACEHOLDER_CREATE_FLAG_NONE),
                };
            }
        }

        public CF_PLACEHOLDER_CREATE_INFO[] Infos { get; }

        public void Dispose()
        {
            foreach (nint allocation in _allocations)
            {
                Marshal.FreeHGlobal(allocation);
            }
        }

        private static long ParseFileTime(string value)
        {
            return DateTimeOffset.TryParse(value, out DateTimeOffset timestamp)
                ? timestamp.UtcDateTime.ToFileTimeUtc()
                : DateTime.UtcNow.ToFileTimeUtc();
        }
    }

    private sealed record HydrationRequest(
        string CloudPath,
        long FileSize,
        long Offset,
        long Length,
        CF_CONNECTION_KEY ConnectionKey,
        long TransferKey,
        long RequestKey);

    private sealed record DeletionRequest(
        string CloudPath,
        CF_CONNECTION_KEY ConnectionKey,
        long TransferKey,
        long RequestKey);

    private static unsafe class CallbackDelegates
    {
        internal static readonly CF_CALLBACK FetchData = OnFetchData;
        internal static readonly CF_CALLBACK CancelFetchData = OnCancelFetchData;
        internal static readonly CF_CALLBACK NotifyFileOpen = OnNotifyFileOpen;
        internal static readonly CF_CALLBACK NotifyFileClose = OnNotifyFileClose;
        internal static readonly CF_CALLBACK NotifyDelete = OnNotifyDelete;
    }
}
