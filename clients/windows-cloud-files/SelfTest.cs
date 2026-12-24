using System.Text.Json;

namespace RagCloudFiles;

internal static class SelfTest
{
    private static async Task TestAccessDeniedRetriesAsync()
    {
        DateTimeOffset now = DateTimeOffset.UtcNow;
        AccessDeniedRetries policy = new(() => now);
        int calls = 0;
        Task<int> Denied()
        {
            calls++;
            throw new HttpRequestException("No editor access", null, System.Net.HttpStatusCode.Forbidden);
        }
        async Task CheckDenied(string path, bool attempted)
        {
            try
            {
                await policy.ExecuteAsync(path, Denied);
                throw new InvalidOperationException("Expected access denial");
            }
            catch (AccessDeniedSyncException ex)
            {
                Equal(attempted, ex.RequestAttempted);
                Equal(System.Net.HttpStatusCode.Forbidden, ex.StatusCode!.Value);
                Equal(true, ex.RetryAt > now);
            }
        }
        await CheckDenied("folder", true);
        await CheckDenied("FOLDER", false);
        Equal(1, calls);
        Equal(7, await policy.ExecuteAsync("unrelated", () => Task.FromResult(7)));
        now += AccessDeniedRetries.Delay;
        await CheckDenied("folder", true);
        Equal(2, calls);
        policy.Clear();
        Equal(3, await policy.ExecuteAsync("folder", () => Task.FromResult(3)));
        await CheckDenied("folder", true);
        policy.Forget("folder");
        Equal(4, await policy.ExecuteAsync("folder", () => Task.FromResult(4)));
        for (int i = 0; i < 2; i++)
        {
            try
            {
                await policy.ExecuteAsync<int>("temporary", () =>
                    throw new HttpRequestException("Busy", null, System.Net.HttpStatusCode.ServiceUnavailable));
            }
            catch (HttpRequestException ex) { Equal(false, ex is AccessDeniedSyncException); }
        }
    }

    internal sealed class HydrationTestHandler : HttpMessageHandler
    {
        private int _active;
        private int _peak;
        private int _requests;
        public int Requests => Volatile.Read(ref _requests);
        public int PeakActiveRequests => Volatile.Read(ref _peak);
        internal static byte ExpectedByte(long offset, bool second) => (byte)((offset * 31 + (second ? 73 : 19)) % 251);
        internal static string Checksum(int size, bool second) => Convert.ToHexString(
            System.Security.Cryptography.SHA256.HashData(Enumerable.Range(0, size).Select(i => ExpectedByte(i, second)).ToArray()));

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken token)
        {
            Interlocked.Increment(ref _requests);
            Equal(0, request.Headers.AcceptEncoding.Count); // Never gzip a file byte range.
            string query = request.RequestUri!.Query;
            bool second = query.Contains("hydration-b.pdf", StringComparison.Ordinal);
            if (!second && !query.Contains("hydration-a.pdf", StringComparison.Ordinal))
                return new HttpResponseMessage(System.Net.HttpStatusCode.NotFound);
            long size = second ? 350809 : 301561;
            var range = request.Headers.Range!.Ranges.Single();
            long start = range.From!.Value;
            long end = range.To!.Value;
            if (start < 0 || end >= size || end < start)
                return new HttpResponseMessage(System.Net.HttpStatusCode.RequestedRangeNotSatisfiable);
            int active = Interlocked.Increment(ref _active);
            int peak;
            do { peak = Volatile.Read(ref _peak); }
            while (active > peak && Interlocked.CompareExchange(ref _peak, active, peak) != peak);
            try
            {
                await Task.Delay(100, token); // Keep concurrent native FETCH_DATA callbacks overlapping.
                byte[] bytes = new byte[checked((int)(end - start + 1))];
                for (int i = 0; i < bytes.Length; i++) bytes[i] = ExpectedByte(start + i, second);
                ByteArrayContent content = new(bytes);
                content.Headers.ContentRange = new System.Net.Http.Headers.ContentRangeHeaderValue(start, end, size);
                return new HttpResponseMessage(System.Net.HttpStatusCode.PartialContent) { Content = content };
            }
            finally { Interlocked.Decrement(ref _active); }
        }
    }

    internal static async Task TestNativeHydrationReadsAsync(string root)
    {
        using CancellationTokenSource timeout = new(TimeSpan.FromSeconds(30));
        var timer = System.Diagnostics.Stopwatch.StartNew();
        Task[] reads = (from second in new[] { false, true }
                        from offset in new long[] { 0, 8192, 4096, 4096, 12288, 286720 }
                        select Task.Run(async () =>
                        {
                            string name = second ? "hydration-b.pdf" : "hydration-a.pdf";
                            using var handle = File.OpenHandle(Path.Combine(root, name), FileMode.Open,
                                FileAccess.Read, FileShare.ReadWrite, FileOptions.Asynchronous | FileOptions.RandomAccess);
                            byte[] bytes = new byte[4096];
                            int total = 0;
                            while (total < bytes.Length)
                            {
                                int count = await RandomAccess.ReadAsync(handle, bytes.AsMemory(total), offset + total, timeout.Token);
                                if (count == 0) throw new EndOfStreamException("Native hydration returned a short range.");
                                total += count;
                            }
                            for (int i = 0; i < bytes.Length; i++)
                                Equal(HydrationTestHandler.ExpectedByte(offset + i, second), bytes[i]);
                        })).ToArray();
        await Task.WhenAll(reads).WaitAsync(timeout.Token);
        foreach (bool second in new[] { false, true })
        {
            string name = second ? "hydration-b.pdf" : "hydration-a.pdf";
            byte[] bytes = await File.ReadAllBytesAsync(Path.Combine(root, name), timeout.Token);
            Equal(second ? 350809 : 301561, bytes.Length);
            for (int i = 0; i < bytes.Length; i++) Equal(HydrationTestHandler.ExpectedByte(i, second), bytes[i]);
        }
        Console.WriteLine($"Native hydration: 12 concurrent range reads and 2 complete files verified in {timer.ElapsedMilliseconds} ms.");
    }

    private static void TestHydrationRequests()
    {
        using HydrationRequests requests = new();
        HydrationRequests.Pending first = requests.Add(10, 7, 0, 4096);
        HydrationRequests.Pending middle = requests.Add(10, 7, 4096, 4096);
        HydrationRequests.Pending tail = requests.Add(10, 7, 8192, 293369);
        HydrationRequests.Pending otherFile = requests.Add(20, 7, 4096, 4096);
        HydrationRequests.Pending otherOperation = requests.Add(10, 8, 4096, 4096);
        HydrationRequests.Pending repeated = requests.Add(10, 7, 4096, 4096);
        Equal(false, ReferenceEquals(middle, repeated));
        requests.Complete(first);
        Equal(0, requests.Cancel(10, 7, 8192, 4096));
        Equal(false, tail.Token.IsCancellationRequested);
        Equal(2, requests.Cancel(10, 7, 4096, 4096));
        Equal(true, middle.Token.IsCancellationRequested);
        Equal(true, repeated.Token.IsCancellationRequested);
        Equal(false, tail.Token.IsCancellationRequested);
        Equal(false, otherFile.Token.IsCancellationRequested);
        Equal(false, otherOperation.Token.IsCancellationRequested);
        requests.Complete(middle);
        requests.Complete(repeated);
        Equal(1, requests.Cancel(10, 7, 8192, -1));
        Equal(true, tail.Token.IsCancellationRequested);
        requests.Complete(tail);
        requests.Dispose();
        Equal(true, otherFile.Token.IsCancellationRequested);
        Equal(true, otherOperation.Token.IsCancellationRequested);
        Throws<ObjectDisposedException>(() => requests.Add(30, 9, 0, 4096));
        requests.Complete(otherFile);
        requests.Complete(otherOperation);
        Equal(0, requests.Cancel(10, 7, 0, -1));

        using HydrationRequests concurrent = new();
        HydrationRequests.Pending[] callbacks = new HydrationRequests.Pending[100];
        Parallel.For(0, callbacks.Length, i => callbacks[i] = concurrent.Add(1, 1, i * 4096, 4096));
        Equal(100, concurrent.Cancel(1, 1, 0, -1));
        foreach (HydrationRequests.Pending callback in callbacks)
        {
            Equal(true, callback.Token.IsCancellationRequested);
        }
        Parallel.ForEach(callbacks, concurrent.Complete);
        Equal(0, concurrent.Cancel(1, 1, 0, -1));

        Equal((0L, 4096L), CloudFilesProvider.HydrationRange(301561, 0, 4096));
        Equal((4096L, 8192L), CloudFilesProvider.HydrationRange(301561, 4096, 4096));
        Equal((8192L, 301561L), CloudFilesProvider.HydrationRange(301561, 8192, -1));
        Equal((4096L, 12288L), CloudFilesProvider.HydrationRange(301561, 4097, 4096));
        Equal((0L, 123L), CloudFilesProvider.HydrationRange(123, 0, long.MaxValue));
        Equal((0L, 0L), CloudFilesProvider.HydrationRange(0, 0, -1));
        Equal((10L, 10L), CloudFilesProvider.HydrationRange(123, 10, 0));
        Equal((12288L, long.MaxValue), CloudFilesProvider.HydrationRange(long.MaxValue, 12345, -1));
        Throws<ArgumentOutOfRangeException>(() => CloudFilesProvider.HydrationRange(123, -1, 1));
        Throws<ArgumentOutOfRangeException>(() => CloudFilesProvider.HydrationRange(123, 0, -2));
        Throws<ArgumentOutOfRangeException>(() => CloudFilesProvider.HydrationRange(123, 124, 1));
    }

    public static void Run()
    {
        Equal("self-tests", Path.GetFileName(Path.GetDirectoryName(AppLog.FilePath)));
        TestDownloadIntegrity();
        TestSaveWhileUploadingAsync().GetAwaiter().GetResult();
        TestVerifiedCacheAsync().GetAwaiter().GetResult();
        Equal(typeof(SelfTest).Assembly.GetName().Version!.ToString(3), AppDefaults.Version);
        Equal(true, SyncRootRegistrar.CanReuseRegistration("Provider!A", "provider!a"));
        Equal(false, SyncRootRegistrar.CanReuseRegistration("other", "Provider!A"));
        TestNavigationVisibility();
        Equal(true, PlaceholderRecovery.IsCorruptMetadata(unchecked((int)0x8007016B)));
        Equal(false, PlaceholderRecovery.IsCorruptMetadata(unchecked((int)0x80070005)));
        LocalTreeScan scan = LocalTreeScan.Read("root", (_, _) => { },
            path => path switch
            {
                "root" => ["bad", "good"],
                "bad" => throw new IOException("Cloud provider unavailable"),
                "good" => ["good/file.pdf"],
                _ => [],
            }, path => path.EndsWith(".pdf") ? FileAttributes.Archive : FileAttributes.Directory);
        Equal(1, scan.Unreadable.Count);
        Equal("good/file.pdf", scan.Files.Single());
        int attempts = 0;
        int repairs = 0;
        LocalTreeScan recovered = LocalTreeScan.Read("root", (_, _) => { },
            path => attempts++ == 0 ? throw new IOException("Old placeholder") : ["file.pdf"],
            _ => FileAttributes.Archive, _ => { repairs++; return true; });
        Equal(0, recovered.Unreadable.Count);
        Equal(1, repairs);
        Equal(1, recovered.Files.Count);
        repairs = 0;
        LocalTreeScan persistent = LocalTreeScan.Read("root", (_, _) => { },
            _ => throw new IOException("Still unavailable"), _ => FileAttributes.Directory,
            _ => { repairs++; return true; });
        Equal(1, repairs);
        Equal(1, persistent.Unreadable.Count);
        TestSessionAuthorizationAsync().GetAwaiter().GetResult();
        TestNetworkRecoveryAsync().GetAwaiter().GetResult();
        TestSnapshotRetryAsync().GetAwaiter().GetResult();
        TestCompressedChangesAsync().GetAwaiter().GetResult();
        using (CloudDriveApi watch = new("https://test.invalid", "test", new WakeupHandler()))
        {
            var wake = watch.WaitForScanAsync(42, CancellationToken.None).GetAwaiter().GetResult();
            Equal(43L, wake.Cursor);
            Equal(true, wake.Refresh);
        }
        CloudFilesProvider.TestIncrementalSyncAsync().GetAwaiter().GetResult();
        TestNamespaceRecovery();
        CloudFilesProvider.TestRemoteRemovalAsync().GetAwaiter().GetResult();
        CloudFilesProvider.TestAccessDeniedSyncAsync().GetAwaiter().GetResult();
        TestAccessDeniedRetriesAsync().GetAwaiter().GetResult();
        TestHydrationRequests();
        Equal("https://cloud.tsk-nsk.ru", new ProviderConfig().Server);
        Equal(false, WindowsBootstrap.IsInteractiveInstall(["--self-test"]));
        Equal("Folder/file.txt", CloudPath.Normalize("/Folder\\file.txt/"));
        Equal("Folder", CloudPath.Parent("Folder/file.txt"));
        Equal(2, CloudPath.Depth("Folder/file.txt"));
        Equal(true, ClientUpdater.IsNewerVersion("0.3.0", "0.3.1"));
        Equal(false, ClientUpdater.IsNewerVersion("0.3.0", "0.3.0"));
        Equal(false, ClientUpdater.IsNewerVersion("0.3.0", "invalid"));
        Equal(true, ClientUpdater.IsValidSha256(new string('a', 64)));
        Equal(false, ClientUpdater.IsValidSha256("not-a-hash"));
        Equal("R", VirtualDriveManager.NormalizeDriveLetter("r:"));
        Equal("R", VirtualDriveManager.NormalizeDriveLetter("invalid"));
        Equal("S", VirtualDriveManager.CandidateLetters("S").First());
        Equal(20, CachePolicy.NormalizeMaxCacheSizeGb(0));
        Equal(10, CachePolicy.NormalizeMinimumFreeSpaceGb(0));
        Equal(
            15L,
            CachePolicy.CalculateBytesToReclaim(
                allocatedBytes: 35,
                availableFreeBytes: 100,
                maximumCacheBytes: 20,
                minimumFreeBytes: 10));
        Equal(
            7L,
            CachePolicy.CalculateBytesToReclaim(
                allocatedBytes: 10,
                availableFreeBytes: 3,
                maximumCacheBytes: 20,
                minimumFreeBytes: 10));
        DateTimeOffset cacheNow = DateTimeOffset.UtcNow;
        IReadOnlyList<CacheEntry> evictionCandidates = CachePolicy.SelectEvictionCandidates(
            [
                new("recent.txt", 100, cacheNow.AddMinutes(-2), false, false),
                new("pinned.txt", 100, cacheNow.AddDays(-3), true, false),
                new("open.txt", 100, cacheNow.AddDays(-4), false, true),
                new("older.txt", 100, cacheNow.AddDays(-2), false, false),
                new("oldest.txt", 100, cacheNow.AddDays(-3), false, false),
            ],
            cacheNow);
        Equal("oldest.txt", evictionCandidates[0].CloudPath);
        Equal("older.txt", evictionCandidates[1].CloudPath);
        Equal(2, evictionCandidates.Count);
        Equal(
            true,
            SyncRootRegistrar.BuildSyncRootId("https://catalog.example")
                .StartsWith("TSK.RagCloudFiles!S-", StringComparison.Ordinal));
        Equal(true, CloudFilesProvider.ShouldPropagateDelete(false, false, true));
        Equal(false, CloudFilesProvider.ShouldPropagateDelete(true, false, true));
        Equal(false, CloudFilesProvider.ShouldPropagateDelete(false, true, true));
        Equal(false, CloudFilesProvider.ShouldPropagateDelete(false, false, false));

        string unicodePath = "Документы/Смета 2026.xlsx";
        Equal(unicodePath, FileIdentityCodec.Decode(FileIdentityCodec.Encode(unicodePath)));
        Throws<InvalidDataException>(() => CloudPath.Normalize("Folder/../secret.txt"));
        Throws<InvalidDataException>(() => FileIdentityCodec.Decode("bad"u8));
        Equal(true, ShellCommandHandler.IsSupported("share"));
        Equal(false, ShellCommandHandler.IsSupported("delete"));
        Equal(
            "https://catalog.example/explorer?path=%D0%94%D0%BE%D0%BA%D1%83%D0%BC%D0%B5%D0%BD%D1%82%D1%8B%2F%D0%A1%D0%BC%D0%B5%D1%82%D0%B0%202026.xlsx&kind=file&share=1",
            ShellCommandHandler.BuildExplorerUri(
                "https://catalog.example/",
                unicodePath,
                isFolder: false,
                openShare: true).AbsoluteUri);

        ChangePage page = JsonSerializer.Deserialize<ChangePage>("""
            {
              "next_cursor": "cursor-1",
              "acl_revision": "acl-1",
              "changes": [
                {
                  "node_type": "file",
                  "path": "Folder/file.txt",
                  "size_bytes": 123,
                  "checksum": "abc"
                }
              ]
            }
            """) ?? throw new InvalidOperationException("JSON self-test failed.");
        Equal("cursor-1", page.NextCursor);
        Equal("acl-1", page.AclRevision);
        Equal(123L, page.Changes.Single().SizeBytes);

        string temporary = Path.Combine(Path.GetTempPath(), "rag-cloud-files-self-test-" + Guid.NewGuid().ToString("N"));
        try
        {
            ConfigStore store = new(Path.Combine(temporary, "config.json"));
            Directory.CreateDirectory(temporary);
            File.WriteAllText(store.ConfigPath, """{"start_with_windows":false}""");
            Equal(true, store.LoadConfig().LocalSwitcherEnabled);
            string switcher = LocalSwitcherHost.Extract(Path.Combine(temporary, "switcher"));
            byte[] expected = File.ReadAllBytes(switcher);
            Equal(true, expected.Length > 2 && expected[0] == 'M' && expected[1] == 'Z');
            File.WriteAllText(switcher, "old version");
            LocalSwitcherHost.Extract(Path.GetDirectoryName(switcher)!);
            Equal(true, File.ReadAllBytes(switcher).SequenceEqual(expected));
            using (FileStream held = File.OpenRead(switcher))
                Equal(switcher, LocalSwitcherHost.Extract(Path.GetDirectoryName(switcher)!));
            ProviderConfig config = new()
            {
                Server = "https://catalog.example",
                DeviceId = "device-1",
                Token = "secret-device-token",
                KeepAllOffline = true,
                OfflinePaths = new HashSet<string>(["Документы"], StringComparer.OrdinalIgnoreCase),
                MaxCacheSizeGb = 24,
                MinimumFreeSpaceGb = 8,
                StartWithWindows = false,
                LocalSwitcherEnabled = false,
                MountAsDrive = true,
                DriveLetter = "S",
            };
            store.SaveConfig(config);
            Equal("device-1", store.LoadConfig().DeviceId);
            Equal("secret-device-token", store.LoadConfig().Token);
            Equal(true, store.LoadConfig().KeepAllOffline);
            Equal(true, store.LoadConfig().OfflinePaths.Contains("документы"));
            Equal(24, store.LoadConfig().MaxCacheSizeGb);
            Equal(8, store.LoadConfig().MinimumFreeSpaceGb);
            Equal(false, store.LoadConfig().StartWithWindows);
            Equal(false, store.LoadConfig().LocalSwitcherEnabled);
            config.LocalSwitcherEnabled = true;
            store.SaveConfig(config);
            Equal(true, store.LoadConfig().LocalSwitcherEnabled);
            Equal(true, store.LoadConfig().MountAsDrive);
            Equal("S", store.LoadConfig().DriveLetter);
            string root = Path.Combine(temporary, "root");
            string localFile = Path.Combine(root, "Документы", "Смета 2026.xlsx");
            Directory.CreateDirectory(Path.GetDirectoryName(localFile)!);
            File.WriteAllText(localFile, "test");
            Equal(unicodePath, ShellCommandHandler.GetCloudPath(root, localFile));
            Equal("", ShellCommandHandler.GetCloudPath(root, root));
            Throws<InvalidDataException>(() =>
                ShellCommandHandler.GetCloudPath(root, Path.Combine(temporary, "outside.txt")));
            string aliasLetter = VirtualDriveManager.EnsureMounted(root, "Z");
            try
            {
                string aliasRoot = aliasLetter + ":\\";
                Equal(unicodePath, ShellCommandHandler.GetCloudPath(root,
                    Path.Combine(aliasRoot, "Документы", "Смета 2026.xlsx")));
                Equal("", ShellCommandHandler.GetCloudPath(root, aliasRoot));
                Equal(true, VirtualDriveManager.GetRootAliases(root).Contains(aliasRoot));
                string menuFilter = WindowsBootstrap.BuildContextMenuFilter(
                    VirtualDriveManager.GetRootAliases(root));
                Equal(true, menuFilter.Contains($"System.ItemPathDisplay:~<\"{aliasRoot}\""));
                Equal(true, menuFilter.Contains($"System.ItemPathDisplay:~<\"{root}\\\""));
                Throws<InvalidDataException>(() => ShellCommandHandler.GetCloudPath(
                    Path.Combine(temporary, "different-root"), Path.Combine(aliasRoot, "Документы")));
            }
            finally
            {
                VirtualDriveManager.RemoveForRoot(root);
            }
            Equal(@"\\server\share\file.txt", VirtualDriveManager.ResolveDosPath(@"\\server\share\file.txt"));
            CloudNode matchingRemote = new()
            {
                NodeType = "file",
                Path = unicodePath,
                SizeBytes = 4,
                Checksum = "9f86d081884c7d659a2feaa0c55ad015"
                    + "a3bf4f1b2b0b822cd15d6c15b0f00a08",
            };
            Equal(
                true,
                CloudFilesProvider.RemoteContentMatchesAsync(
                        matchingRemote,
                        localFile,
                        CancellationToken.None)
                    .GetAwaiter()
                    .GetResult());
            matchingRemote.Checksum = new string('0', 64);
            Equal(
                false,
                CloudFilesProvider.RemoteContentMatchesAsync(
                        matchingRemote,
                        localFile,
                        CancellationToken.None)
                    .GetAwaiter()
                    .GetResult());
            string preserved = PlaceholderRecovery.Preserve(root, unicodePath);
            Equal("test", File.ReadAllText(preserved));
            Equal(false, File.Exists(localFile));
            Throws<InvalidDataException>(() => PlaceholderRecovery.Preserve(root, "../outside.txt"));
            string testLog = Path.Combine(temporary, "logs", "RagCloudFiles.log");
            Directory.CreateDirectory(Path.GetDirectoryName(testLog)!);
            string privateLog = "Authorization: Bearer private-token\npassword=secret-value\n"
                + "https://cloud.example/auth/device?code=ABCD-1234; code ABCD-1234\n"
                + "https://store.example/?X-Amz-Signature=signing-secret\n";
            string cleaned = ClientDiagnostics.Redact(privateLog);
            foreach (string secret in new[] { "private-token", "secret-value", "ABCD-1234", "signing-secret" })
            {
                Equal(false, cleaned.Contains(secret, StringComparison.Ordinal));
            }
            File.WriteAllText(testLog, new string('x', 300000) + "\nlast entry\n");
            Equal("last entry\n", ClientDiagnostics.ReadTail(testLog));
            File.WriteAllText(testLog, privateLog);
            Equal(cleaned, ClientDiagnostics.ReadTail(testLog));
            TestDiagnosticsAsync(testLog).GetAwaiter().GetResult();
            File.WriteAllText(testLog, "current log");
            File.WriteAllText(
                Path.Combine(Path.GetDirectoryName(testLog)!, "RagCloudFiles.1.log"),
                "recent archive");
            string expiredArchive = Path.Combine(
                Path.GetDirectoryName(testLog)!,
                "RagCloudFiles.2.log");
            File.WriteAllText(expiredArchive, "expired archive");
            File.SetLastWriteTimeUtc(expiredArchive, DateTime.UtcNow.AddDays(-31));
            AppLog.MaintainFiles(
                testLog,
                maxFileBytes: 4,
                maxArchiveFiles: 2,
                archiveRetention: TimeSpan.FromDays(30),
                now: DateTimeOffset.UtcNow);
            Equal(false, File.Exists(testLog));
            Equal(
                "current log",
                File.ReadAllText(Path.Combine(
                    Path.GetDirectoryName(testLog)!,
                    "RagCloudFiles.1.log")));
            Equal(
                "recent archive",
                File.ReadAllText(Path.Combine(
                    Path.GetDirectoryName(testLog)!,
                    "RagCloudFiles.2.log")));
            Equal(
                false,
                File.Exists(Path.Combine(
                    Path.GetDirectoryName(testLog)!,
                    "RagCloudFiles.3.log")));
            if (File.ReadAllText(store.ConfigPath).Contains("secret-device-token", StringComparison.Ordinal))
            {
                throw new InvalidOperationException("Device token was stored in clear text.");
            }
            ProviderState state = new()
            {
                ManagedPaths = new HashSet<string>([unicodePath]),
                AppliedOfflinePaths = new HashSet<string>(["Документы"]),
                AppliedOfflineVersions = new Dictionary<string, string>
                {
                    [unicodePath] = "version-1",
                },
                LocalFingerprints = new Dictionary<string, string>
                {
                    [unicodePath] = "123:456",
                },
                LastAccessedUtc = new Dictionary<string, string>
                {
                    [unicodePath] = cacheNow.ToString("O"),
                },
            };
            store.SaveState(state);
            if (!store.LoadState().ManagedPaths.Contains(unicodePath.ToUpperInvariant()))
            {
                throw new InvalidOperationException("State path comparer is not case-insensitive.");
            }
            Equal(true, store.LoadState().AppliedOfflinePaths.Contains("документы"));
            Equal("version-1", store.LoadState().AppliedOfflineVersions[unicodePath.ToUpperInvariant()]);
            Equal("123:456", store.LoadState().LocalFingerprints[unicodePath.ToUpperInvariant()]);
            Equal(
                cacheNow.ToString("O"),
                store.LoadState().LastAccessedUtc[unicodePath.ToUpperInvariant()]);

            ClientStatusModel status = new();
            status.BeginTransfer(unicodePath);
            Equal(1, status.Current.ActiveTransfers);
            status.EndTransfer(unicodePath);
            Equal(ClientRunState.UpToDate, status.Current.State);
            status.BeginTransfer("failed.txt");
            status.EndTransfer("failed.txt", new IOException("locked"));
            status.BeginTransfer("other.txt");
            status.EndTransfer("other.txt");
            status.SetInventory(2, DateTimeOffset.Now);
            Equal(ClientRunState.Error, status.Current.State);
            Equal("locked", status.Current.LastError);
            Equal<DateTimeOffset?>(null, status.Current.LastSync);
            status.ClearFileError("failed.txt");
            status.SetInventory(2, DateTimeOffset.Now);
            Equal(ClientRunState.UpToDate, status.Current.State);
            status.SetSyncIssues(181, "deferred files");
            status.SetInventory(10, DateTimeOffset.Now);
            status.BeginTransfer("other.txt");
            status.EndTransfer("other.txt");
            Equal(ClientRunState.Error, status.Current.State);
            Equal("deferred files", status.Current.LastError);
            status.SetSyncIssues(0, "");
            status.SetInventory(10, DateTimeOffset.Now);
            Equal(ClientRunState.UpToDate, status.Current.State);
            status.RecordFileError("read-failed.txt", new IOException("metadata unreadable"));
            status.SetInventory(10, DateTimeOffset.Now);
            Equal(ClientRunState.Error, status.Current.State);
            status.ClearFileError("read-failed.txt");
            status.SetInventory(10, DateTimeOffset.Now);
            Equal(ClientRunState.UpToDate, status.Current.State);
            for (int attempt = 0; attempt < 15; attempt++)
            {
                status.BeginTransfer("scan.pdf");
                status.EndTransfer("scan.pdf", new MissingCloudEntryException());
            }
            status.ReconcileMissingDownloads(_ => false);
            status.SetInventory(10, DateTimeOffset.Now);
            Equal(ClientRunState.Error, status.Current.State);
            Equal(0, status.Current.ActiveTransfers);
            status.RecordFileError("scan.pdf", new IOException("local changes"));
            status.SetIntegrityError("scan.pdf", "mismatch");
            status.ReconcileMissingDownloads(path => path == "scan.pdf");
            status.SetInventory(10, DateTimeOffset.Now);
            Equal("mismatch", status.Current.LastError);
            status.SetIntegrityError("scan.pdf", null);
            Equal("local changes", status.Current.LastError);
            status.ClearFileError("scan.pdf");
            status.SetInventory(10, DateTimeOffset.Now);
            Equal(ClientRunState.UpToDate, status.Current.State);
            Equal(@"\\?\C:\Cloud\long.txt", CloudFilePinning.NativePath(@"C:\Cloud\long.txt"));
            Equal(@"\\?\UNC\server\share\long.txt", CloudFilePinning.NativePath(@"\\server\share\long.txt"));
            Equal(@"\\?\C:\Cloud\long.txt", CloudFilePinning.NativePath(@"\\?\C:\Cloud\long.txt"));
            Equal(true, CloudPath.IsLocalMetadata("Documents/~$report.docx"));
            Equal(true, CloudPath.IsLocalMetadata(@"Documents\~$report.XLSX"));
            Equal(true, CloudPath.IsLocalMetadata("Desktop.ini"));
            Equal(false, CloudPath.IsLocalMetadata("Documents/report.docx"));
            Equal(false, CloudPath.IsLocalMetadata("Documents/~$report.txt"));

            using Icon baseIcon = (Icon)SystemIcons.Application.Clone();
            foreach (ClientRunState runState in Enum.GetValues<ClientRunState>())
            {
                using Icon statusIcon = TrayIconFactory.Create(baseIcon, runState);
                Equal(new Size(32, 32), statusIcon.Size);
            }
        }
        finally
        {
            if (Directory.Exists(temporary))
            {
                Directory.Delete(temporary, true);
            }
        }
    }

    private sealed class OfficeUploadHandler(string local, byte[] original) : HttpMessageHandler
    {
        internal bool WrongReply { get; set; }
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken token)
        {
            string tmp = local + ".saved";
            await File.WriteAllBytesAsync(tmp, [9, 8, 7], token);
            File.Move(tmp, local, true); // Word's save-by-replacement while HTTP is still in flight.
            byte[] transmitted = await ((MultipartFormDataContent)request.Content!).Single().ReadAsByteArrayAsync(token);
            Equal(true, transmitted.SequenceEqual(original));
            var result = new CloudNode { Path = "saved.docx", SizeBytes = transmitted.Length,
                Checksum = WrongReply ? new string('0', 64) : Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(transmitted)) };
            return new(System.Net.HttpStatusCode.OK) { Content = System.Net.Http.Json.JsonContent.Create(result) };
        }
    }

    private static async Task TestSaveWhileUploadingAsync()
    {
        string path = Path.Combine(Path.GetTempPath(), $"rag-save-test-{Guid.NewGuid():N}.docx");
        try
        {
            foreach (int length in new[] { 20000, 4 * 1024 * 1024 + 1 })
            {
                byte[] original = new byte[length];
                new Random(7).NextBytes(original);
                var handler = new OfficeUploadHandler(path, original);
                using var api = new CloudDriveApi("https://test.invalid", "test", handler);
                await File.WriteAllBytesAsync(path, original);
                var uploaded = await api.UploadFileAsync("saved.docx", path, CancellationToken.None);
                Equal((long)length, uploaded.SizeBytes);
                Equal(true, (await File.ReadAllBytesAsync(path)).SequenceEqual(new byte[] { 9, 8, 7 }));
                handler.WrongReply = true;
                await File.WriteAllBytesAsync(path, original);
                bool refused = false;
                try { await api.UploadFileAsync("saved.docx", path, CancellationToken.None); }
                catch (InvalidDataException) { refused = true; }
                Equal(true, refused);
            }
        }
        finally { File.Delete(path); File.Delete(path + ".saved"); }
    }

    private static async Task TestVerifiedCacheAsync()
    {
        VerifiedDownloads cache = new();
        byte[] source = [1, 2, 3];
        string checksum = Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(source));
        int calls = 0;
        Task<byte[]> Fetch(CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            return Task.FromResult(++calls == 1 ? new byte[3] : source);
        }
        bool rejected = false;
        try { await cache.GetAsync("same.pdf", checksum, 7, Fetch, CancellationToken.None); }
        catch (InvalidDataException) { rejected = true; }
        Equal(true, rejected);
        await Task.WhenAll(Enumerable.Range(0, 10).Select(_ => cache.GetAsync("same.pdf", checksum, 7, Fetch, CancellationToken.None)));
        Equal(2, calls);
        await cache.GetAsync("same.pdf", checksum, 8, Fetch, CancellationToken.None);
        Equal(3, calls);
    }

    private static void TestDownloadIntegrity()
    {
        byte[] source = Enumerable.Repeat((byte)31, 170000).ToArray();
        string checksum = Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(source));
        CloudFilesProvider.VerifyDownloadedBytes(source, checksum.ToLowerInvariant());
        Array.Clear(source, 102400, 61440);
        Throws<InvalidDataException>(() => CloudFilesProvider.VerifyDownloadedBytes(source, checksum));
        using HttpResponseMessage response = new(System.Net.HttpStatusCode.PartialContent) { Content = new ByteArrayContent(new byte[4096]) };
        void Check() => CloudDriveApi.ValidateDownloadHeaders(response, 4096, 4096, 16384);
        Throws<InvalidDataException>(Check);
        response.Content.Headers.ContentRange = new(0, 4095, 16384);
        Throws<InvalidDataException>(Check);
        response.Content.Headers.ContentRange = new(4096, 8191, 20000);
        Throws<InvalidDataException>(Check);
        response.Content.Headers.ContentRange = new(4096, 8191, 16384);
        Check();
        response.Content.Headers.ContentLength = 4000;
        Throws<InvalidDataException>(Check);
        response.Content.Headers.ContentLength = 4096;
        response.Content.Headers.ContentRange = null;
        response.StatusCode = System.Net.HttpStatusCode.OK;
        Throws<InvalidDataException>(Check);
        CloudDriveApi.ValidateDownloadHeaders(response, 0, 4096, 4096);
        response.Content.Headers.ContentLength = 16384;
        Check();
        ClientStatusModel status = new();
        status.SetIntegrityError("test.pdf", "mismatch");
        status.BeginTransfer("test.pdf");
        status.EndTransfer("test.pdf");
        Equal(ClientRunState.Error, status.Current.State);
        status.SetIntegrityError("test.pdf", null);
        status.SetInventory(1, DateTimeOffset.UtcNow);
        Equal(ClientRunState.UpToDate, status.Current.State);
    }

    private static void TestNavigationVisibility()
    {
        string active = SyncRootRegistrar.BuildSyncRootId("https://catalog.example", Guid.NewGuid().ToString("N"));
        string old = SyncRootRegistrar.BuildSyncRootId("https://catalog.example");
        Equal<bool?>(true, SyncRootRegistrar.NavigationVisibility(active, @"C:\Cloud", active, @"c:\CLOUD\", @"C:\Old"));
        Equal<bool?>(false, SyncRootRegistrar.NavigationVisibility(old, @"C:\Old", active, @"C:\Cloud", @"c:\OLD\"));
        Equal<bool?>(null, SyncRootRegistrar.NavigationVisibility(old, @"C:\Other", active, @"C:\Cloud", @"C:\Old"));
        Equal<bool?>(null, SyncRootRegistrar.NavigationVisibility(old, @"C:\Old", active, @"C:\Cloud", ""));
        Equal<bool?>(false, SyncRootRegistrar.NavigationVisibility(old, @"C:\Cloud", active, @"C:\Cloud", @"C:\Cloud"));
        Equal<bool?>(false, SyncRootRegistrar.NavigationVisibility(old, @"C:\Cloud", active, @"C:\Cloud", ""));
        Equal<bool?>(null, SyncRootRegistrar.NavigationVisibility("Other.Provider!root", @"C:\Old", active, @"C:\Cloud", @"C:\Old"));
        Equal<bool?>(null, SyncRootRegistrar.NavigationVisibility("TSK.RagCloudFiles!S-1-0-0!OTHER", @"C:\Old", active, @"C:\Cloud", @"C:\Old"));
        Equal<bool?>(null, SyncRootRegistrar.NavigationVisibility(active, @"C:\Old", active, @"C:\Cloud", @"C:\Old"));
    }

    private static async Task TestSessionAuthorizationAsync()
    {
        SessionAuthorization.ValidateClientIdentity("", "first-client");
        SessionAuthorization.ValidateClientIdentity("same", "same");
        Throws<InvalidOperationException>(() => SessionAuthorization.ValidateClientIdentity("old", "other"));
        int prompts = 0;
        int attempts = 0;
        Task<string> Authorize()
        {
            prompts++;
            return Task.FromResult("new-token");
        }
        Equal("client", await SessionAuthorization.RegisterAsync("valid", _ => Task.FromResult("client"), Authorize));
        Equal(0, prompts);
        Equal("new-token", await SessionAuthorization.RegisterAsync("", token => Task.FromResult(token), Authorize));
        Equal(1, prompts);
        Equal("client", await SessionAuthorization.RegisterAsync("expired", token =>
        {
            attempts++;
            if (token == "expired")
                throw new HttpRequestException("expired", null, System.Net.HttpStatusCode.Unauthorized);
            Equal("new-token", token);
            return Task.FromResult("client");
        }, Authorize));
        Equal(2, attempts);
        Equal(2, prompts);

        foreach (System.Net.HttpStatusCode? code in new System.Net.HttpStatusCode?[]
                 { System.Net.HttpStatusCode.Forbidden, System.Net.HttpStatusCode.ServiceUnavailable, null })
        {
            Throws<HttpRequestException>(() => SessionAuthorization.RegisterAsync("saved",
                _ => throw new HttpRequestException("failure", null, code), Authorize).GetAwaiter().GetResult());
        }
        Equal(2, prompts);
        Throws<HttpRequestException>(() => SessionAuthorization.RegisterAsync("expired",
            _ => throw new HttpRequestException("invalid", null, System.Net.HttpStatusCode.Unauthorized),
            Authorize).GetAwaiter().GetResult());
        Equal(3, prompts);
        Throws<OperationCanceledException>(() => SessionAuthorization.RegisterAsync("saved",
            _ => throw new OperationCanceledException(), Authorize).GetAwaiter().GetResult());
        Equal(3, prompts);

        int notifications = 0;
        using SessionExpiryHandler handler = new(() => notifications++, new UnauthorizedTestHandler());
        using HttpClient client = new(handler);
        using (await client.GetAsync("https://test.invalid/one")) { }
        using (await client.GetAsync("https://test.invalid/two")) { }
        Equal(1, notifications);
        handler.Reset();
        using (await client.GetAsync("https://test.invalid/three")) { }
        Equal(2, notifications);
    }

    private static async Task TestSnapshotRetryAsync()
    {
        SnapshotRetryHandler handler = new();
        using CloudDriveApi api = new("https://test.invalid", "test-token", handler);
        int retries = 0;
        api.RetryingRead += (_, _) => retries++;
        VisibleSnapshot snapshot = await api.GetVisibleSnapshotAsync(CancellationToken.None);
        Equal(1, retries);
        Equal(2, snapshot.Nodes.Count);
        Equal(handler.Urls[1], handler.Urls[2]); // Retry the failed page, not the whole snapshot.
        Equal(4, handler.Urls.Count);
        using CloudDriveApi denied = new("https://test.invalid", "test-token", new UnauthorizedTestHandler());
        try
        {
            await denied.GetVisibleSnapshotAsync(CancellationToken.None);
            throw new InvalidOperationException("Unauthorized snapshot accepted");
        }
        catch (HttpRequestException error) { Equal(System.Net.HttpStatusCode.Unauthorized, error.StatusCode!.Value); }
    }

    private sealed class SnapshotRetryHandler : HttpMessageHandler
    {
        public List<string> Urls = [];
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken token)
        {
            Urls.Add(request.RequestUri!.ToString());
            if (Urls.Count == 2) return Task.FromResult(new HttpResponseMessage(System.Net.HttpStatusCode.BadGateway));
            string path = Urls.Count == 1 ? "a.pdf" : "b.pdf";
            string cursor = Urls.Count == 1 ? "page2" : "end";
            object[] nodes = Urls.Count == 4 ? [] : [new { path, node_type = "file" }];
            return Task.FromResult(new HttpResponseMessage(System.Net.HttpStatusCode.OK)
            {
                Content = new StringContent(JsonSerializer.Serialize(new { changes = nodes, next_cursor = cursor, acl_revision = "stable" })),
            });
        }
    }

    private static async Task TestCompressedChangesAsync()
    {
        foreach (bool gzip in new[] { true, false })
        {
            using CloudDriveApi api = new("https://test.invalid", "test", new CompressedChangesHandler(gzip));
            VisibleSnapshot snapshot = await api.GetVisibleSnapshotAsync(CancellationToken.None);
            Equal("Каталог/документ.pdf", snapshot.Nodes.Single().Path);
            Equal("cursor", snapshot.Cursor);
            ChangePage delta = await api.GetChangesAsync("cursor", CancellationToken.None);
            Equal(0, delta.Changes.Count);
        }
        using CloudDriveApi interrupted = new("https://test.invalid", "test", new InterruptedChangesHandler());
        try
        {
            await interrupted.GetChangesAsync("cursor", CancellationToken.None);
            throw new InvalidOperationException("Interrupted change feed accepted");
        }
        catch (HttpRequestException error)
        {
            Equal(true, NetworkRecovery.IsTransient(error, CancellationToken.None));
        }
    }

    private sealed class WakeupHandler : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken token)
        {
            Equal("/api/cloud-drive/sync/scan-wakeup?since=42", request.RequestUri!.PathAndQuery);
            Equal("Bearer", request.Headers.Authorization!.Scheme);
            return Task.FromResult(new HttpResponseMessage(System.Net.HttpStatusCode.OK)
            {
                Content = new StringContent("""{"cursor":43,"refresh":true}"""),
            });
        }
    }

    private sealed class InterruptedChangesHandler : HttpMessageHandler
    {
        private sealed class BrokenStream : MemoryStream
        {
            public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken token = default) =>
                ValueTask.FromException<int>(new IOException("Response ended early"));
        }
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken token) =>
            Task.FromResult(new HttpResponseMessage(System.Net.HttpStatusCode.OK)
                { Content = new StreamContent(new BrokenStream()) });
    }

    private sealed class CompressedChangesHandler(bool gzip) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken token)
        {
            Equal("gzip", request.Headers.AcceptEncoding.Single().Value);
            CloudNode[] nodes = request.RequestUri!.Query.EndsWith("since=")
                ? [new() { Path = "Каталог/документ.pdf", NodeType = "file" }] : [];
            byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(new ChangePage
                { Changes = nodes.ToList(), NextCursor = "cursor", AclRevision = "acl" });
            if (gzip)
            {
                using MemoryStream buffer = new();
                using (var compressor = new System.IO.Compression.GZipStream(
                    buffer, System.IO.Compression.CompressionLevel.Fastest, leaveOpen: true)) compressor.Write(bytes);
                bytes = buffer.ToArray();
            }
            ByteArrayContent content = new(bytes);
            if (gzip) content.Headers.ContentEncoding.Add("gzip");
            return Task.FromResult(new HttpResponseMessage(System.Net.HttpStatusCode.OK) { Content = content });
        }
    }

    private static void TestNamespaceRecovery()
    {
        string temporary = Path.Combine(Path.GetTempPath(), "rag-recovery-test-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(temporary);
        try
        {
            string original = Path.Combine(temporary, "original");
            Directory.CreateDirectory(original);
            File.WriteAllText(Path.Combine(original, "local.txt"), "unsynced content");
            ConfigStore store = new(Path.Combine(temporary, "config", "config.json"));
            store.SaveState(new ProviderState());
            string originalState = File.ReadAllText(store.StatePath);
            ProviderConfig config = new() { RootPath = original, Token = "test-token", KeepAllOffline = false };
            config.OfflinePaths.Add("pinned");
            string request = Guid.NewGuid().ToString("N");
            NamespaceRecovery.Prepare(config, store, request);
            Equal("unsynced content", File.ReadAllText(Path.Combine(original, "local.txt")));
            Equal(originalState, File.ReadAllText(store.StatePath));
            Equal(original, config.PreservedRoot);
            Equal(0, Directory.GetFileSystemEntries(config.RootPath).Length);
            ProviderConfig restored = new ConfigStore(store.ConfigPath).LoadConfig();
            Equal(request, restored.RootKey);
            Equal("test-token", restored.Token);
            Equal(true, restored.OfflinePaths.Contains("pinned"));
            ConfigStore newStore = new(store.ConfigPath);
            newStore.LoadConfig();
            Equal(false, File.Exists(newStore.StatePath));
            NamespaceRecovery.Prepare(restored, newStore, request);
            Throws<InvalidDataException>(() => NamespaceRecovery.Prepare(restored, newStore, "../invalid"));
            string collision = Guid.NewGuid().ToString("N");
            Directory.CreateDirectory(Path.Combine(temporary, "RAG Cloud Drive - " + collision[..8]));
            Throws<IOException>(() => NamespaceRecovery.Prepare(restored, newStore, collision));
            // A downgrade can erase the new config fields, but not the immutable recovery intent.
            restored.RootKey = "";
            restored.PreservedRoot = "";
            store.SaveConfig(restored);
            ConfigStore downgradedStore = new(store.ConfigPath);
            ProviderConfig downgraded = downgradedStore.LoadConfig();
            Equal(original, downgraded.PreservedRoot);
            Equal("", downgraded.RootKey);
            Equal(Path.Combine(temporary, "config", "state.json"), downgradedStore.StatePath);
            Equal("", NamespaceRecovery.FindPreservedRoot(store.ConfigPath, original));
            string intent = Path.Combine(temporary, "config", $"recovery-{request}.json");
            File.WriteAllText(intent, "{broken-json");
            Equal("", NamespaceRecovery.FindPreservedRoot(store.ConfigPath, restored.RootPath));
            File.WriteAllText(intent, JsonSerializer.Serialize(new
            {
                requestId = request,
                oldRoot = Path.Combine(temporary, "unrelated", "folder"),
                newRoot = restored.RootPath,
            }));
            Equal("", NamespaceRecovery.FindPreservedRoot(store.ConfigPath, restored.RootPath));
        }
        finally { Directory.Delete(temporary, recursive: true); }
    }

    private static async Task TestNetworkRecoveryAsync()
    {
        List<double> waits = [];
        int calls = 0;
        int result = await NetworkRecovery.ExecuteAsync(() =>
        {
            if (++calls < 8) throw new HttpRequestException("502", null, System.Net.HttpStatusCode.BadGateway);
            return Task.FromResult(42);
        }, CancellationToken.None, delay: (wait, _) => { waits.Add(wait.TotalSeconds); return Task.CompletedTask; });
        Equal(42, result);
        Equal("5,10,20,40,60,60,60", string.Join(",", waits));
        foreach (var code in new[] { System.Net.HttpStatusCode.Unauthorized, System.Net.HttpStatusCode.Forbidden,
                                     System.Net.HttpStatusCode.NotFound, System.Net.HttpStatusCode.BadRequest })
            Equal(false, NetworkRecovery.IsTransient(new HttpRequestException("fatal", null, code), CancellationToken.None));
        Equal(false, NetworkRecovery.IsTransient(new IOException("corrupt local metadata"), CancellationToken.None));
        Equal(true, NetworkRecovery.IsTransient(new TaskCanceledException("HTTP timeout"), CancellationToken.None));
        using CancellationTokenSource stop = new();
        calls = 0;
        try
        {
            await NetworkRecovery.ExecuteAsync<int>(() =>
            {
                calls++;
                throw new HttpRequestException("unavailable", null, System.Net.HttpStatusCode.ServiceUnavailable);
            }, stop.Token, delay: (_, token) => { stop.Cancel(); token.ThrowIfCancellationRequested(); return Task.CompletedTask; });
            throw new InvalidOperationException("Cancellation not observed");
        }
        catch (OperationCanceledException) { }
        Equal(1, calls);
        Equal(false, NetworkRecovery.IsTransient(new TaskCanceledException(), stop.Token));
        calls = 0;
        try
        {
            await NetworkRecovery.ExecuteAsync<int>(() => { calls++; throw new HttpRequestException("502", null, System.Net.HttpStatusCode.BadGateway); },
                CancellationToken.None, maxAttempts: 3, delay: (_, _) => Task.CompletedTask);
            throw new InvalidOperationException("Retry bound not enforced");
        }
        catch (HttpRequestException) { }
        Equal(3, calls);
    }

    private static async Task TestDiagnosticsAsync(string logPath)
    {
        DiagnosticsTestHandler handler = new();
        ClientStatusModel status = new();
        ProviderConfig config = new() { Server = "https://test.invalid", ClientId = "test-client", Token = "test-token" };
        await using ClientDiagnostics diagnostics = new(
            config, handler, logPath, status);
        config.Token = "changed-during-login";
        await diagnostics.SendOnceAsync(CancellationToken.None);
        Equal(1, handler.Uploads);
        Equal("registration", handler.Phase);
        await diagnostics.SendOnceAsync(CancellationToken.None);
        Equal(1, handler.Uploads);
        Equal(2, handler.Heartbeats);
        diagnostics.SetPhase("failed");
        status.SetState(ClientRunState.Error, "Registration failed", "Bearer private-token registration failed");
        handler.Pending = "admin-request";
        handler.Fail = true;
        Throws<HttpRequestException>(() => diagnostics.SendOnceAsync(CancellationToken.None).GetAwaiter().GetResult());
        handler.Fail = false;
        await diagnostics.SendOnceAsync(CancellationToken.None);
        Equal(2, handler.Uploads);
        Equal("admin-request", handler.LastRequestId);
        Equal("failed", handler.Phase);
        Equal("Error", handler.State);
        Equal(false, handler.Error.Contains("private-token"));
        Equal(true, handler.Error.Contains("registration failed"));
        DiagnosticsTestHandler unauthenticated = new();
        await using ClientDiagnostics missingIdentity = new(new ProviderConfig(), unauthenticated, logPath);
        await missingIdentity.SendOnceAsync(CancellationToken.None);
        Equal(0, unauthenticated.Heartbeats);
    }

    private sealed class DiagnosticsTestHandler : HttpMessageHandler
    {
        public int Uploads;
        public string Pending = "";
        public string LastRequestId = "";
        public bool Fail;
        public int Heartbeats;
        public string Phase = "";
        public string State = "";
        public string Error = "";

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Equal("test-token", request.Headers.Authorization?.Parameter);
            Equal(true, request.RequestUri!.Query.Contains("client_id=test-client"));
            string payload;
            if (request.RequestUri.AbsolutePath.EndsWith("/heartbeat"))
            {
                using JsonDocument json = JsonDocument.Parse(await request.Content!.ReadAsStringAsync(cancellationToken));
                Phase = json.RootElement.GetProperty("phase").GetString()!;
                State = json.RootElement.GetProperty("state").GetString()!;
                Error = json.RootElement.GetProperty("last_error").GetString()!;
                Heartbeats++;
                payload = JsonSerializer.Serialize(new { request_id = Pending });
            }
            else
            {
                if (Fail) return new HttpResponseMessage(System.Net.HttpStatusCode.ServiceUnavailable);
                using JsonDocument json = JsonDocument.Parse(await request.Content!.ReadAsStringAsync(cancellationToken));
                LastRequestId = json.RootElement.GetProperty("request_id").GetString()!;
                string log = json.RootElement.GetProperty("log_text").GetString()!;
                Equal(false, log.Contains("private-token"));
                Equal(false, log.Contains("ABCD-1234"));
                Uploads++;
                payload = "{\"ok\":true}";
            }
            return new HttpResponseMessage(System.Net.HttpStatusCode.OK) { Content = new StringContent(payload) };
        }
    }

    private sealed class UnauthorizedTestHandler : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            => Task.FromResult(new HttpResponseMessage(System.Net.HttpStatusCode.Unauthorized));
    }

    private static void Equal<T>(T expected, T actual)
    {
        if (!EqualityComparer<T>.Default.Equals(expected, actual))
        {
            throw new InvalidOperationException($"Expected {expected}, got {actual}.");
        }
    }

    private static void Throws<TException>(Action action)
        where TException : Exception
    {
        try
        {
            action();
        }
        catch (TException)
        {
            return;
        }

        throw new InvalidOperationException($"Expected {typeof(TException).Name}.");
    }
}
