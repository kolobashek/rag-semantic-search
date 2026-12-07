using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Threading.Channels;

namespace RagCloudFiles;

internal sealed partial class CloudFilesProvider
{
    private readonly Channel<string> _integrityQueue = Channel.CreateBounded<string>(
        new BoundedChannelOptions(256) { SingleReader = true, AllowSynchronousContinuations = false });
    private readonly ConcurrentDictionary<string, byte> _queuedChecks = new(StringComparer.OrdinalIgnoreCase);
    private int _auditOverflow;

    private void QueueIntegrityCheck(string path)
    {
        if (_integrityTask is null || !_queuedChecks.TryAdd(path, 0)) return;
        if (_integrityQueue.Writer.TryWrite(path)) return;
        _queuedChecks.TryRemove(path, out _);
        if (Interlocked.Exchange(ref _auditOverflow, 1) == 0)
            AppLog.Warn("download_integrity: audit queue full; further files will be checked on next close.");
    }

    private async Task IntegrityLoopAsync(CancellationToken token)
    {
        await foreach (string path in _integrityQueue.Reader.ReadAllAsync(token))
        {
            try
            {
                var node = GetRemoteNode(path);
                if (node is null || node.IsFolder || !ClientUpdater.IsValidSha256(node.Checksum)) continue;
                string local = CloudPath.LocalPath(_root, path);
                bool? matches = await CheckResidentCopyAsync(local, node, token);
                if (!matches.HasValue || GetRemoteNode(path) is not { } current || NodeSignature(current) != NodeSignature(node)) continue;
                if (!matches.Value)
                {
                    var error = new InvalidDataException("download_integrity: локальная копия не совпадает с SHA-256 облака; откройте оригинал из веб-интерфейса.");
                    AppLog.Error($"download_integrity mismatch: {path}", error);
                    _status.SetIntegrityError(path, $"{path}: {error.Message}");
                }
                else _status.SetIntegrityError(path, null);
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested) { throw; }
            catch (Exception ex)
            {
                AppLog.Warn($"download_integrity: audit deferred for {path}: 0x{ex.HResult:X8}");
            }
            finally
            {
                _queuedChecks.TryRemove(path, out _);
                if (_integrityQueue.Reader.Count < 128) Interlocked.Exchange(ref _auditOverflow, 0);
            }
        }
    }

    internal static async Task<bool?> CheckResidentCopyAsync(string local, CloudNode node, CancellationToken token)
    {
        if (!CloudFilePinning.IsResidentCleanCopy(local, node.Path)) return null;
        // Don't block writers during a large-file audit or report their unsent edits.
        string before = LocalFingerprint(local);
        await using FileStream file = new(local, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete,
            64 * 1024, FileOptions.Asynchronous | FileOptions.SequentialScan);
        if (!CloudFilePinning.IsResidentCleanCopy(local, node.Path)) return null;
        byte[] digest = await SHA256.HashDataAsync(file, token);
        if (!CloudFilePinning.IsResidentCleanCopy(local, node.Path) || before != LocalFingerprint(local)) return null;
        return file.Length == node.SizeBytes && Convert.ToHexString(digest).Equals(node.Checksum,
            StringComparison.OrdinalIgnoreCase);
    }
}
