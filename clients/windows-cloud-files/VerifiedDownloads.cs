namespace RagCloudFiles;

// Several reads from one PDF viewer often arrive before the first FETCH_DATA completes.
// Four slots retain at most 16 MiB. A cancelled download never populates its slot.
internal sealed class VerifiedDownloads
{
    private sealed class Slot
    {
        internal readonly SemaphoreSlim Gate = new(1, 1);
        internal (string, string, long) Key;
        internal byte[]? Bytes;
        internal long Until;
    }

    private readonly Slot[] _slots = [new(), new(), new(), new()];

    internal async Task<byte[]> GetAsync(string path, string checksum, long transferKey,
        Func<CancellationToken, Task<byte[]>> download, CancellationToken token)
    {
        var key = (path, checksum, transferKey);
        var slot = _slots[(uint)StringComparer.Ordinal.GetHashCode(path) % (uint)_slots.Length];
        await slot.Gate.WaitAsync(token);
        try
        {
            if (slot.Bytes is not null && slot.Key == key && Environment.TickCount64 < slot.Until)
                return slot.Bytes;
            var bytes = await download(token);
            CloudFilesProvider.VerifyDownloadedBytes(bytes, checksum);
            token.ThrowIfCancellationRequested();
            slot.Key = key;
            slot.Bytes = bytes;
            slot.Until = Environment.TickCount64 + 5000;
            return bytes;
        }
        finally { slot.Gate.Release(); }
    }
}
