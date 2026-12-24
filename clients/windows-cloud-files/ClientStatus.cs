namespace RagCloudFiles;

internal enum ClientRunState
{
    Starting,
    Authorizing,
    Syncing,
    UpToDate,
    Offline,
    Error,
    Stopped,
}

internal sealed record ClientStatusSnapshot(
    ClientRunState State,
    string Message,
    string CurrentPath,
    int ActiveTransfers,
    int ObjectCount,
    DateTimeOffset? LastSync,
    string LastError);

internal sealed class MissingCloudEntryException : FileNotFoundException
{
    public const string Description = "Объект удалён или больше не виден. Локальные данные сохранены.";
    public MissingCloudEntryException() : base(Description) { }
}

internal sealed class ClientStatusModel
{
    private readonly object _sync = new();
    private readonly Dictionary<string, string> _fileErrors = new(StringComparer.OrdinalIgnoreCase);
    private readonly HashSet<string> _missingDownloads = new(StringComparer.OrdinalIgnoreCase);
    private readonly Dictionary<string, string> _integrityErrors = new(StringComparer.OrdinalIgnoreCase);
    private int _syncIssues;
    private string _syncIssueMessage = "";
    private ClientStatusSnapshot _current = new(
        ClientRunState.Starting,
        "Запуск клиента…",
        "",
        0,
        0,
        null,
        "");

    public event Action<ClientStatusSnapshot>? Changed;

    public ClientStatusSnapshot Current
    {
        get
        {
            lock (_sync)
            {
                return _current;
            }
        }
    }

    public void SetState(ClientRunState state, string message, string error = "")
    {
        Update(current => current with
        {
            State = state,
            Message = message,
            LastError = error,
            CurrentPath = state is ClientRunState.UpToDate
                or ClientRunState.Offline
                or ClientRunState.Error
                or ClientRunState.Stopped
                ? ""
                : current.CurrentPath,
        });
    }

    public void SetInventory(int objectCount, DateTimeOffset lastSync)
    {
        Update(current => current with
        {
            State = current.ActiveTransfers > 0 ? ClientRunState.Syncing : ClientRunState.UpToDate,
            Message = current.ActiveTransfers > 0
                ? $"Загружается файлов: {current.ActiveTransfers}"
                : "Синхронизировано",
            ObjectCount = objectCount,
            LastSync = _syncIssues == 0 && _fileErrors.Count == 0 && _integrityErrors.Count == 0
                && _missingDownloads.Count == 0 ? lastSync : current.LastSync,
            LastError = "",
        });
    }

    public void SetSyncIssues(int count, string message)
    {
        Update(current =>
        {
            _syncIssues = Math.Max(0, count);
            _syncIssueMessage = message;
            return current;
        });
    }

    public void ClearFileError(string cloudPath)
    {
        Update(current =>
        {
            _fileErrors.Remove(cloudPath);
            return current;
        });
    }

    // A delayed Windows fetch can arrive after the entry has already been retired.
    // Never clear a write conflict or an integrity error for the same path here.
    public void ReconcileMissingDownloads(Func<string, bool> retired)
    {
        string[] paths;
        lock (_sync)
        {
            if (_missingDownloads.Count == 0) return;
            paths = _missingDownloads.ToArray();
        }
        foreach (string path in paths)
        {
            if (!retired(path)) continue;
            lock (_sync) _missingDownloads.Remove(path);
        }
    }

    public void SetIntegrityError(string path, string? error)
    {
        lock (_sync)
            if (_integrityErrors.GetValueOrDefault(path) == error) return;
        Update(current =>
        {
            if (error is null) _integrityErrors.Remove(path);
            else _integrityErrors[path] = error;
            return current;
        });
    }

    public void RecordFileError(string cloudPath, Exception error)
    {
        Update(current =>
        {
            _fileErrors[cloudPath] = error.Message;
            return current;
        });
    }

    public void BeginTransfer(string cloudPath)
    {
        Update(current =>
        {
            int active = current.ActiveTransfers + 1;
            return current with
            {
                State = ClientRunState.Syncing,
                Message = $"Загружается файлов: {active}",
                CurrentPath = cloudPath,
                ActiveTransfers = active,
                LastError = "",
            };
        });
    }

    public void EndTransfer(string cloudPath, Exception? error = null)
    {
        Update(current =>
        {
            int active = Math.Max(0, current.ActiveTransfers - 1);
            if (error is not null)
            {
                if (error is MissingCloudEntryException) _missingDownloads.Add(cloudPath);
                else _fileErrors[cloudPath] = error.Message;
                return current with
                {
                    State = ClientRunState.Error,
                    Message = "Ошибка загрузки файла",
                    CurrentPath = cloudPath,
                    ActiveTransfers = active,
                    LastError = error.Message,
                };
            }

            _fileErrors.Remove(cloudPath);
            _missingDownloads.Remove(cloudPath);

            return current with
            {
                State = active > 0 ? ClientRunState.Syncing : ClientRunState.UpToDate,
                Message = active > 0 ? $"Загружается файлов: {active}" : "Синхронизировано",
                CurrentPath = active > 0 ? current.CurrentPath : "",
                ActiveTransfers = active,
                LastError = "",
            };
        });
    }

    private void Update(Func<ClientStatusSnapshot, ClientStatusSnapshot> updater)
    {
        ClientStatusSnapshot snapshot;
        lock (_sync)
        {
            _current = updater(_current);
            if ((_syncIssues > 0 || _fileErrors.Count > 0 || _integrityErrors.Count > 0 || _missingDownloads.Count > 0)
                && _current.State is ClientRunState.UpToDate or ClientRunState.Syncing or ClientRunState.Error)
            {
                _current = _current with
                {
                    State = ClientRunState.Error,
                    Message = "Есть несинхронизированные файлы",
                    LastError = _integrityErrors.Values.FirstOrDefault() ?? _fileErrors.Values.FirstOrDefault()
                        ?? (_syncIssues > 0 ? _syncIssueMessage : MissingCloudEntryException.Description),
                };
            }
            snapshot = _current;
        }

        Changed?.Invoke(snapshot);
    }
}
