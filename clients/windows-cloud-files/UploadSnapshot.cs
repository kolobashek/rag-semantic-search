using System.Security.Cryptography;

namespace RagCloudFiles;

internal sealed class UploadSnapshot(Stream body, string checksum, long length) : IAsyncDisposable
{
    public Stream Body { get; } = body;
    public string Checksum { get; } = checksum;
    public long Length { get; } = length;

    public static async Task<UploadSnapshot> CaptureAsync(string path, CancellationToken token)
    {
        const int bufferSize = 128 * 1024;
        // A short local read lease prevents a mixed-version snapshot. Never keep it during HTTP.
        await using FileStream source = new(path, FileMode.Open, FileAccess.Read, FileShare.Read,
            bufferSize, FileOptions.Asynchronous | FileOptions.SequentialScan);
        long length = source.Length;
        Stream copy = length <= 4 * 1024 * 1024 ? new MemoryStream((int)length)
            : new FileStream(Path.Combine(Path.GetTempPath(), $"rag-upload-{Guid.NewGuid():N}.tmp"),
                FileMode.CreateNew, FileAccess.ReadWrite, FileShare.None, bufferSize,
                FileOptions.Asynchronous | FileOptions.DeleteOnClose | FileOptions.SequentialScan);
        try
        {
            using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
            byte[] buffer = new byte[bufferSize];
            int count;
            while ((count = await source.ReadAsync(buffer, token)) != 0)
            {
                hash.AppendData(buffer, 0, count);
                await copy.WriteAsync(buffer.AsMemory(0, count), token);
            }
            if (copy.Length != length) throw new IOException("Файл изменился при подготовке к отправке.");
            copy.Position = 0;
            return new(copy, Convert.ToHexString(hash.GetHashAndReset()), length);
        }
        catch { await copy.DisposeAsync(); throw; }
    }

    public ValueTask DisposeAsync() => Body.DisposeAsync();
}
