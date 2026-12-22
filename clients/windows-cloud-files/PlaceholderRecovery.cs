using System.Security.Cryptography;

namespace RagCloudFiles;

internal static class PlaceholderRecovery
{
    internal const string FolderName = ".rag-cloud-recovery";
    internal static bool IsRecoveryPath(string path) => path.Equals(FolderName, StringComparison.OrdinalIgnoreCase)
        || path.StartsWith(FolderName + "/", StringComparison.OrdinalIgnoreCase);
    internal static bool IsCorruptMetadata(int hresult) => hresult == unchecked((int)0x8007016B);

    internal static string Preserve(string root, string cloudPath)
    {
        string recovery = RecoveryFolder(root, cloudPath);
        string source = CloudPath.LocalPath(root, cloudPath);
        string destination = CloudPath.LocalPath(Path.Combine(recovery, Guid.NewGuid().ToString("N")), cloudPath);
        Directory.CreateDirectory(Path.GetDirectoryName(destination)!);
        if (Directory.Exists(source)) Directory.Move(source, destination);
        else File.Move(source, destination, overwrite: false);
        return destination;
    }

    private static string RecoveryFolder(string root, string cloudPath)
    {
        string fullRoot = Path.GetFullPath(root).TrimEnd(Path.DirectorySeparatorChar);
        string source = CloudPath.LocalPath(fullRoot, cloudPath);
        for (DirectoryInfo? parent = new FileInfo(source).Directory; parent is not null; parent = parent.Parent)
        {
            if (parent.LinkTarget is not null) throw new IOException("Recovery cannot traverse a directory link.");
            if (parent.FullName.Equals(fullRoot, StringComparison.OrdinalIgnoreCase)) break;
        }
        string recovery = Path.Combine(fullRoot, FolderName);
        if (Directory.Exists(recovery) && new DirectoryInfo(recovery).LinkTarget is not null)
            throw new IOException("Recovery directory must not be a link.");
        string marker = Path.Combine(recovery, ".rag-recovery-marker");
        if (Directory.Exists(recovery) && !File.Exists(marker))
            throw new IOException("Recovery directory already exists and is not owned by the client.");
        Directory.CreateDirectory(recovery);
        if (!File.Exists(marker)) File.WriteAllText(marker, "RAG Cloud Files: preserved local entries, never uploaded or automatically deleted.");
        return recovery;
    }

    // Keep an ordinary file at its original path until the user compares versions.
    // A repeat check (including after restart) must not create another copy.
    internal static async Task<(string Hash, DateTime Modified)> SnapshotVariantAsync(
        string root, string cloudPath, string fingerprint, CancellationToken token)
    {
        string source = CloudPath.LocalPath(root, cloudPath);
        string recovery = RecoveryFolder(root, cloudPath);
        if ((File.GetAttributes(source) & (FileAttributes.ReparsePoint | FileAttributes.Offline)) != 0)
            throw new IOException("Нельзя копировать ссылку или частично загруженный файл.");
        await using FileStream input = new(source, FileMode.Open, FileAccess.Read, FileShare.Read, 65536, true);
        var modified = File.GetLastWriteTimeUtc(source);
        if ($"{input.Length}:{modified.Ticks}" != fingerprint)
            throw new IOException("Локальная версия изменилась во время сверки.");
        byte[] digest = await SHA256.HashDataAsync(input, token);
        string hash = Convert.ToHexString(digest);
        string folder = Path.Combine(recovery, "variant-" + hash);
        Directory.CreateDirectory(folder);
        if (new DirectoryInfo(folder).LinkTarget is not null)
            throw new IOException("Recovery directory must not be a link.");
        string destination = Path.Combine(folder, Path.GetFileName(source));
        if (!File.Exists(destination))
        {
            string temp = Path.Combine(folder, Guid.NewGuid().ToString("N") + ".part");
            bool created = false;
            try
            {
                await using (FileStream output = new(temp, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.None, 65536, true))
                {
                    created = true;
                    input.Position = 0;
                    await input.CopyToAsync(output, token);
                    output.Position = 0;
                    if (!(await SHA256.HashDataAsync(output, token)).SequenceEqual(digest))
                        throw new IOException("Не удалось проверить сохранённую локальную версию.");
                }
                File.SetLastWriteTimeUtc(temp, modified);
                File.Move(temp, destination, overwrite: false);
                created = false;
            }
            finally { if (created) File.Delete(temp); }
        }
        else
        {
            if (new FileInfo(destination).LinkTarget is not null)
                throw new IOException("Recovery file must not be a link.");
            await using var saved = File.OpenRead(destination);
            if (!(await SHA256.HashDataAsync(saved, token)).SequenceEqual(digest))
                throw new IOException("Сохранённая копия изменилась, необходима ручная проверка.");
        }
        return (hash, modified);
    }
}
