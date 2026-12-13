using System.Diagnostics;
using System.IO.Compression;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json;

namespace RagCloudFiles;

internal sealed class CloudDriveApi : IDisposable
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNameCaseInsensitive = true,
    };

    private readonly HttpClient _http;
    private readonly SessionExpiryHandler _sessionHandler;
    public event Action? SessionExpired;
    public event Action<Exception, TimeSpan>? RetryingRead;

    public CloudDriveApi(string server, string token, HttpMessageHandler? handler = null)
    {
        _sessionHandler = new SessionExpiryHandler(
            () => SessionExpired?.Invoke(), handler ?? new HttpClientHandler { AllowAutoRedirect = true });
        _http = new HttpClient(_sessionHandler)
        {
            BaseAddress = new Uri(server.TrimEnd('/') + "/"),
            Timeout = TimeSpan.FromMinutes(10),
        };
        _http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
        _http.DefaultRequestHeaders.UserAgent.ParseAdd($"RAGCloudFiles/{AppDefaults.Version}");
    }

    public void SetCredentials(string server, string token)
    {
        // The server is established before the first request; rebinding later is unsafe.
        if (_http.BaseAddress != new Uri(server.TrimEnd('/') + "/"))
        {
            throw new InvalidOperationException("Сервер авторизации изменился. Проверьте адрес в настройках.");
        }
        _http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
        _sessionHandler.Reset();
    }

    public static async Task<DeviceTokenResponse> AuthorizeDeviceAsync(string server, CancellationToken cancellationToken)
    {
        using HttpClient client = new() { BaseAddress = new Uri(server.TrimEnd('/') + "/") };
        using HttpResponseMessage response = await client.PostAsync("api/auth/device/code", null, cancellationToken);
        response.EnsureSuccessStatusCode();
        DeviceCodeResponse code = await response.Content.ReadFromJsonAsync<DeviceCodeResponse>(JsonOptions, cancellationToken)
            ?? throw new InvalidOperationException("Сервер вернул пустой device code.");
        string verificationUrl = code.VerificationUriComplete.Length > 0
            ? code.VerificationUriComplete
            : code.VerificationUri;

        AppLog.Info($"Opening device authorization URL {verificationUrl}; code {code.UserCode}.");
        Console.WriteLine($"Откройте {verificationUrl}");
        Console.WriteLine($"Код подтверждения: {code.UserCode}");
        try
        {
            Process.Start(new ProcessStartInfo(verificationUrl) { UseShellExecute = true });
        }
        catch (Exception exception)
        {
            AppLog.Error("Не удалось открыть браузер для авторизации устройства.", exception);
            WindowsBootstrap.ShowError(
                $"Не удалось открыть браузер. Откройте ссылку вручную:\n{verificationUrl}",
                exception);
        }

        DateTimeOffset deadline = DateTimeOffset.UtcNow.AddSeconds(Math.Max(30, code.ExpiresIn));
        while (DateTimeOffset.UtcNow < deadline)
        {
            await Task.Delay(TimeSpan.FromSeconds(Math.Max(1, code.Interval)), cancellationToken);
            string path = $"api/auth/device/token?device_code={Uri.EscapeDataString(code.DeviceCode)}";
            using HttpResponseMessage poll = await client.GetAsync(path, cancellationToken);
            if ((int)poll.StatusCode == 428)
            {
                continue;
            }

            poll.EnsureSuccessStatusCode();
            return await poll.Content.ReadFromJsonAsync<DeviceTokenResponse>(JsonOptions, cancellationToken)
                ?? throw new InvalidOperationException("Сервер не вернул токен устройства.");
        }

        throw new TimeoutException("Истекло время подтверждения устройства.");
    }

    public async Task<string> RegisterAsync(string deviceId, string displayName, CancellationToken cancellationToken)
    {
        using CancellationTokenSource timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(30));
        string query = QueryString(new Dictionary<string, string>
        {
            ["device_id"] = deviceId,
            ["display_name"] = displayName,
            ["platform"] = "windows-cfapi",
            ["status"] = "online",
            ["metadata_json"] = JsonSerializer.Serialize(new
            {
                mode = "files-on-demand",
                version = AppDefaults.Version,
                update_channel = "stable",
            }),
        });
        using HttpResponseMessage response = await _http.PostAsync("api/cloud-drive/sync/clients?" + query, null, timeout.Token);
        response.EnsureSuccessStatusCode();
        SyncClientResponse client = await response.Content.ReadFromJsonAsync<SyncClientResponse>(JsonOptions, cancellationToken)
            ?? throw new InvalidOperationException("Сервер не вернул идентификатор sync client.");
        return client.Id;
    }

    public async Task HeartbeatAsync(string clientId, CancellationToken cancellationToken)
    {
        string query = QueryString(new Dictionary<string, string>
        {
            ["client_id"] = clientId,
            ["status"] = "online",
        });
        using HttpResponseMessage response = await _http.PostAsync("api/cloud-drive/sync/heartbeat?" + query, null, cancellationToken);
        response.EnsureSuccessStatusCode();
    }

    public async Task<UpdateManifest> GetUpdateManifestAsync(CancellationToken cancellationToken)
    {
        using HttpResponseMessage response = await _http.GetAsync("api/sync-client/version", cancellationToken);
        response.EnsureSuccessStatusCode();
        return await response.Content.ReadFromJsonAsync<UpdateManifest>(JsonOptions, cancellationToken)
            ?? throw new InvalidOperationException("Сервер вернул пустой манифест обновления.");
    }

    public async Task<bool> IsUpdateRequestedAsync(string clientId, CancellationToken cancellationToken)
    {
        using CancellationTokenSource timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(15));
        string query = QueryString(new Dictionary<string, string>
        {
            ["client_id"] = clientId, ["app_version"] = AppDefaults.Version,
        });
        using HttpResponseMessage response = await _http.GetAsync("api/cloud-drive/sync/update/pending?" + query, timeout.Token);
        response.EnsureSuccessStatusCode();
        using JsonDocument json = JsonDocument.Parse(await response.Content.ReadAsStringAsync(timeout.Token));
        return json.RootElement.GetProperty("requested").GetBoolean();
    }

    public async Task DownloadUpdateAsync(
        string downloadUrl,
        string destination,
        long expectedSize,
        CancellationToken cancellationToken)
    {
        Uri baseUri = _http.BaseAddress
            ?? throw new InvalidOperationException("Не задан адрес сервера обновлений.");
        Uri uri = new(baseUri, downloadUrl);
        if (!string.Equals(uri.Scheme, baseUri.Scheme, StringComparison.OrdinalIgnoreCase) ||
            !string.Equals(uri.Host, baseUri.Host, StringComparison.OrdinalIgnoreCase) ||
            uri.Port != baseUri.Port)
        {
            throw new InvalidDataException("Сервер обновлений вернул URL другого источника.");
        }

        using HttpResponseMessage response = await _http.GetAsync(
            uri,
            HttpCompletionOption.ResponseHeadersRead,
            cancellationToken);
        response.EnsureSuccessStatusCode();
        Directory.CreateDirectory(Path.GetDirectoryName(destination)!);
        await using (Stream source = await response.Content.ReadAsStreamAsync(cancellationToken))
        await using (FileStream target = new(
                         destination,
                         FileMode.Create,
                         FileAccess.Write,
                         FileShare.None,
                         bufferSize: 1024 * 1024,
                         useAsync: true))
        {
            await source.CopyToAsync(target, cancellationToken);
        }

        long actualSize = new FileInfo(destination).Length;
        if (expectedSize <= 0 || actualSize != expectedSize)
        {
            throw new InvalidDataException(
                $"Размер обновления не совпал: ожидалось {expectedSize}, получено {actualSize}.");
        }
    }

    internal sealed record ScanWakeup(long Cursor, bool Refresh);

    internal async Task<ScanWakeup> WaitForScanAsync(long since, CancellationToken cancellationToken)
    {
        using CancellationTokenSource timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(40));
        using var response = await _http.GetAsync($"api/cloud-drive/sync/scan-wakeup?since={since}", timeout.Token);
        response.EnsureSuccessStatusCode();
        var wake = await response.Content.ReadFromJsonAsync<ScanWakeup>(JsonOptions, timeout.Token);
        return wake is { Cursor: > 0 } ? wake : throw new InvalidDataException("Invalid scan wake-up.");
    }

    public async Task<VisibleSnapshot> GetVisibleSnapshotAsync(CancellationToken cancellationToken) =>
        (await TryGetVisibleSnapshotAsync(cancellationToken, null))!;

    internal async Task<VisibleSnapshot?> TryGetVisibleSnapshotAsync(
        CancellationToken cancellationToken, Func<bool>? yieldToScan)
    {
        Stopwatch timer = Stopwatch.StartNew();
        Dictionary<string, CloudNode> nodes = new(StringComparer.OrdinalIgnoreCase);
        string cursor = "";
        string aclRevision = "";
        for (int pageNumber = 0; pageNumber < 10_000; pageNumber++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (yieldToScan?.Invoke() == true) return null;
            string path = "api/cloud-drive/changes?limit=5000&since=" + Uri.EscapeDataString(cursor);
            ChangePage page = await NetworkRecovery.ExecuteAsync(async () =>
            {
                using CancellationTokenSource timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                timeout.CancelAfter(TimeSpan.FromSeconds(60));
                return await ReadChangePageAsync(path, timeout.Token);
            }, cancellationToken, (error, wait) => RetryingRead?.Invoke(error, wait), maxAttempts: 3);
            if (yieldToScan?.Invoke() == true) return null;
            if (aclRevision.Length == 0)
            {
                aclRevision = page.AclRevision;
            }
            else if (!string.Equals(aclRevision, page.AclRevision, StringComparison.Ordinal))
            {
                throw new InvalidOperationException("ACL изменился во время построения snapshot; операция будет повторена.");
            }
            foreach (CloudNode node in page.Changes)
            {
                if (!CloudPath.TryNormalize(node.Path, out string normalized) || normalized.Length == 0)
                {
                    Console.Error.WriteLine($"Пропущен несовместимый с Windows путь: {node.Path}");
                    continue;
                }

                node.Path = normalized;
                if (node.DeletedAt.Length == 0)
                {
                    nodes[normalized] = node;
                }
                else
                {
                    nodes.Remove(normalized);
                }
            }

            string next = page.NextCursor ?? "";
            if (string.Equals(next, cursor, StringComparison.Ordinal))
            {
                AppLog.Info($"Cloud snapshot downloaded: pages={pageNumber + 1}, objects={nodes.Count}, elapsed_ms={timer.ElapsedMilliseconds}.");
                return new VisibleSnapshot(nodes.Values.ToList(), cursor, aclRevision);
            }

            cursor = next;
        }

        throw new InvalidOperationException("Change feed не завершился после 10000 страниц.");
    }

    public async Task<ChangePage> GetChangesAsync(string cursor, CancellationToken cancellationToken)
    {
        string path = "api/cloud-drive/changes?limit=5000&since=" + Uri.EscapeDataString(cursor);
        using CancellationTokenSource timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(60));
        return await ReadChangePageAsync(path, timeout.Token);
    }

    private async Task<ChangePage> ReadChangePageAsync(string path, CancellationToken cancellationToken)
    {
        Stopwatch timer = Stopwatch.StartNew();
        using HttpRequestMessage request = new(HttpMethod.Get, path);
        // Only metadata is compressed. File range requests must retain their byte offsets.
        request.Headers.AcceptEncoding.ParseAdd("gzip");
        using HttpResponseMessage response = await _http.SendAsync(
            request, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        response.EnsureSuccessStatusCode();
        long headersMs = timer.ElapsedMilliseconds;
        string encoding = string.Join(",", response.Content.Headers.ContentEncoding).ToLowerInvariant();
        if (encoding is not ("" or "identity" or "gzip"))
            throw new InvalidDataException("Unsupported change feed content encoding: " + encoding);
        await using Stream source = await response.Content.ReadAsStreamAsync(cancellationToken);
        using GZipStream? compressed = encoding == "gzip" ? new(source, CompressionMode.Decompress, leaveOpen: true) : null;
        ChangePage page;
        try
        {
            page = await JsonSerializer.DeserializeAsync<ChangePage>(compressed ?? source, JsonOptions, cancellationToken)
                ?? throw new InvalidOperationException("Сервер вернул пустую страницу change feed.");
        }
        catch (IOException error)
        {
            // Streaming bodies must retain the transient-read retry behavior of buffered HTTP.
            throw new HttpRequestException("Change feed response interrupted.", error);
        }
        if (timer.ElapsedMilliseconds >= 2000)
            AppLog.Info($"Slow change page: objects={page.Changes.Count}, encoding={encoding}, headers_ms={headersMs}, body_ms={timer.ElapsedMilliseconds - headersMs}, total_ms={timer.ElapsedMilliseconds}.");
        return page;
    }

    public async Task<CloudNode> CreateFolderAsync(
        string parentPath,
        string name,
        CancellationToken cancellationToken)
    {
        string query = QueryString(new Dictionary<string, string>
        {
            ["parent_path"] = CloudPath.Normalize(parentPath),
            ["name"] = name,
        });
        using HttpResponseMessage response = await _http.PostAsync(
            "api/cloud-drive/folders?" + query,
            null,
            cancellationToken);
        if (response.StatusCode == HttpStatusCode.Forbidden)
        {
            string location = parentPath.Length == 0 ? "в корне облака" : "в родительской папке";
            throw new HttpRequestException(
                $"Нет прав на создание папки {location}. Локальные файлы сохранены. Обратитесь к администратору.",
                null, response.StatusCode);
        }
        response.EnsureSuccessStatusCode();
        return await response.Content.ReadFromJsonAsync<CloudNode>(JsonOptions, cancellationToken)
            ?? throw new InvalidOperationException("Сервер не вернул созданную папку.");
    }

    public async Task<CloudNode> UploadFileAsync(
        string cloudPath,
        string localPath,
        CancellationToken cancellationToken)
    {
        string normalized = CloudPath.Normalize(cloudPath);
        string fileName = Path.GetFileName(normalized.Replace('/', Path.DirectorySeparatorChar));
        string parentPath = CloudPath.Parent(normalized);
        await using UploadSnapshot snapshot = await UploadSnapshot.CaptureAsync(localPath, cancellationToken);
        using MultipartFormDataContent form = new();
        using StreamContent file = new(snapshot.Body);
        file.Headers.ContentType = new MediaTypeHeaderValue("application/octet-stream");
        form.Add(file, "file", fileName);
        string path = "api/cloud-drive/upload?parent_path=" + Uri.EscapeDataString(parentPath);
        using HttpResponseMessage response = await _http.PostAsync(path, form, cancellationToken);
        if (response.StatusCode == System.Net.HttpStatusCode.Forbidden)
        {
            string location = parentPath.Length == 0 ? "в корень облака" : "в эту папку";
            throw new HttpRequestException(
                $"Нет прав на загрузку {location}. Локальный файл сохранён. Перенесите его в папку с правом редактирования или обратитесь к администратору.",
                null, response.StatusCode);
        }
        response.EnsureSuccessStatusCode();
        var uploaded = await response.Content.ReadFromJsonAsync<CloudNode>(JsonOptions, cancellationToken)
            ?? throw new InvalidOperationException("Сервер не вернул загруженный файл.");
        if (uploaded.SizeBytes != snapshot.Length || !snapshot.Checksum.Equals(uploaded.Checksum, StringComparison.OrdinalIgnoreCase))
            throw new InvalidDataException("Сервер не подтвердил SHA-256 отправленной версии.");
        return uploaded;
    }

    public async Task DeleteNodeAsync(string cloudPath, CancellationToken cancellationToken)
    {
        string path = "api/cloud-drive/delete?path=" +
            Uri.EscapeDataString(CloudPath.Normalize(cloudPath));
        using HttpResponseMessage response = await _http.PostAsync(path, null, cancellationToken);
        response.EnsureSuccessStatusCode();
    }

    public async Task<byte[]> DownloadRangeAsync(
        string cloudPath,
        long offset,
        int length,
        long fileSize,
        CancellationToken cancellationToken)
    {
        if (offset < 0 || length <= 0 || offset > fileSize - length)
            throw new ArgumentOutOfRangeException(nameof(length));
        string path = "api/cloud-drive/download?path=" + Uri.EscapeDataString(cloudPath);
        using HttpRequestMessage request = new(HttpMethod.Get, path);
        request.Headers.Range = new RangeHeaderValue(offset, offset + length - 1);
        using HttpResponseMessage response = await _http.SendAsync(
            request,
            HttpCompletionOption.ResponseHeadersRead,
            cancellationToken);
        response.EnsureSuccessStatusCode();
        ValidateDownloadHeaders(response, offset, length, fileSize);
        await using Stream stream = await response.Content.ReadAsStreamAsync(cancellationToken);
        if (response.StatusCode == HttpStatusCode.OK && offset > 0)
        {
            // Some backends ignore Range and send the complete, identity-encoded object.
            byte[] discard = new byte[64 * 1024];
            for (long skip = offset; skip > 0;)
            {
                int count = (int)Math.Min(skip, discard.Length);
                await stream.ReadExactlyAsync(discard.AsMemory(0, count), cancellationToken);
                skip -= count;
            }
        }
        byte[] result = new byte[length];
        await stream.ReadExactlyAsync(result, cancellationToken);
        return result;
    }

    public void Dispose() => _http.Dispose();

    internal static void ValidateDownloadHeaders(HttpResponseMessage response, long offset, int length, long fileSize)
    {
        var headers = response.Content.Headers;
        var range = headers.ContentRange;
        bool valid = response.StatusCode switch
        {
            HttpStatusCode.PartialContent => range?.Unit.Equals("bytes", StringComparison.OrdinalIgnoreCase) == true
                && range.From == offset && range.To == offset + length - 1 && range.Length == fileSize,
            HttpStatusCode.OK => range is null,
            _ => false,
        };
        long expectedLength = response.StatusCode == HttpStatusCode.OK ? fileSize : length;
        if (!valid || headers.ContentLength != expectedLength || headers.ContentEncoding.Any(e =>
                !e.Equals("identity", StringComparison.OrdinalIgnoreCase)))
            throw new InvalidDataException("download_integrity: неверный диапазон или длина ответа сервера.");
    }

    private static string QueryString(IReadOnlyDictionary<string, string> values) => string.Join(
        "&",
        values.Select(pair => $"{Uri.EscapeDataString(pair.Key)}={Uri.EscapeDataString(pair.Value)}"));
}

internal static class CloudPath
{
    public static bool TryNormalize(string path, out string normalized)
    {
        try
        {
            normalized = Normalize(path);
            return true;
        }
        catch (InvalidDataException)
        {
            normalized = "";
            return false;
        }
    }

    public static string Normalize(string path)
    {
        string normalized = (path ?? "").Replace('\\', '/').Trim('/');
        if (normalized.Length == 0)
        {
            return "";
        }

        string[] segments = normalized.Split('/', StringSplitOptions.RemoveEmptyEntries);
        if (segments.Any(segment => segment is "." or ".." || segment.IndexOfAny(Path.GetInvalidFileNameChars()) >= 0))
        {
            throw new InvalidDataException($"Недопустимый облачный путь: {path}");
        }

        return string.Join('/', segments);
    }

    public static string Parent(string path)
    {
        int separator = path.LastIndexOf('/');
        return separator < 0 ? "" : path[..separator];
    }

    public static int Depth(string path) => path.Count(character => character == '/') + 1;

    public static bool IsLocalMetadata(string path)
    {
        string name = Path.GetFileName(path.Replace('/', Path.DirectorySeparatorChar));
        if (name.Equals("desktop.ini", StringComparison.OrdinalIgnoreCase)
            || name.Equals("Thumbs.db", StringComparison.OrdinalIgnoreCase)) return true;
        return name.StartsWith("~$", StringComparison.Ordinal)
            && Path.GetExtension(name).ToLowerInvariant() is
                ".doc" or ".docx" or ".docm" or ".dot" or ".dotx" or ".dotm"
                or ".xls" or ".xlsx" or ".xlsm" or ".xlsb" or ".ppt" or ".pptx" or ".pptm";
    }

    public static string LocalPath(string root, string cloudPath)
    {
        string normalized = Normalize(cloudPath);
        string candidate = Path.GetFullPath(Path.Combine(root, normalized.Replace('/', Path.DirectorySeparatorChar)));
        string fullRoot = Path.GetFullPath(root).TrimEnd(Path.DirectorySeparatorChar) + Path.DirectorySeparatorChar;
        if (!candidate.StartsWith(fullRoot, StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidDataException($"Путь выходит за пределы sync root: {cloudPath}");
        }

        return candidate;
    }
}
