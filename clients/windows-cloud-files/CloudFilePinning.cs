using Microsoft.Win32.SafeHandles;
using System.Buffers.Binary;
using System.Runtime.InteropServices;
using Windows.Win32;
using Windows.Win32.Foundation;
using Windows.Win32.Storage.CloudFilters;

namespace RagCloudFiles;

internal static partial class CloudFilePinning
{
    private const uint FileReadData = 0x0001;
    private const uint FileWriteData = 0x0002;
    private const uint FileReadAttributes = 0x0080;
    private const uint FileWriteAttributes = 0x0100;
    private const uint FileShareRead = 0x00000001;
    private const uint FileShareWrite = 0x00000002;
    private const uint FileShareDelete = 0x00000004;
    private const uint OpenExisting = 3;
    private const uint FileFlagBackupSemantics = 0x02000000;
    private const uint ShcneUpdateItem = 0x00002000;
    private const uint ShcneUpdateDir = 0x00001000;
    private const uint ShcneAttributes = 0x00000800;
    private const uint ShcnfPathW = 0x0005;
    private const uint ShcnfFlushNoWait = 0x2000;

    internal static string NativePath(string path)
    {
        string fullPath = Path.GetFullPath(path);
        if (fullPath.StartsWith(@"\\?\", StringComparison.Ordinal)) return fullPath;
        return fullPath.StartsWith(@"\\", StringComparison.Ordinal)
            ? @"\\?\UNC\" + fullPath[2..]
            : @"\\?\" + fullPath;
    }

    public static bool IsPlaceholder(string path) => TryGetPlaceholderInfo(path, out _);

    public static bool IsInSync(string path) =>
        TryGetPlaceholderInfo(path, out CF_IN_SYNC_STATE state)
        && state == CF_IN_SYNC_STATE.CF_IN_SYNC_STATE_IN_SYNC;

    internal static bool ReadPlaceholderState(string path, out bool inSync)
    {
        inSync = false;
        const FileAttributes cloudFlags = FileAttributes.ReparsePoint | FileAttributes.Offline
            | (FileAttributes)0x00400000 | (FileAttributes)0x00040000;
        if ((File.GetAttributes(path) & cloudFlags) == 0) return false;
        // A failed metadata read is not evidence of an ordinary local file.
        bool placeholder = TryGetPlaceholderInfo(path, out CF_IN_SYNC_STATE state, strict: true);
        inSync = state == CF_IN_SYNC_STATE.CF_IN_SYNC_STATE_IN_SYNC;
        return placeholder;
    }

    public static void ConvertToPlaceholder(string path, string cloudPath)
    {
        using SafeFileHandle handle = OpenForPlaceholderManagement(path);
        PInvoke.CfConvertToPlaceholder(
            handle,
            FileIdentityCodec.Encode(cloudPath),
            CF_CONVERT_FLAGS.CF_CONVERT_FLAG_MARK_IN_SYNC).ThrowOnFailure();
        if (Directory.Exists(path)) RepairDirectoryPopulation(path);
        RefreshShell(path);
    }

    [LibraryImport("kernel32.dll", SetLastError = true)]
    private static partial int GetFileInformationByHandleEx(SafeFileHandle file, int infoClass,
        out AttributeTagInfo info, uint size);

    [StructLayout(LayoutKind.Sequential)]
    private struct AttributeTagInfo { public uint Attributes; public uint Tag; }

    [LibraryImport("cldapi.dll")]
    private static partial uint CfGetPlaceholderStateFromAttributeTag(uint attributes, uint tag);

    internal static string ReadPlaceholderIdentity(string path) => ReadPlaceholderIdentity(path, out _);

    internal static bool IsResidentCleanCopy(string path, string expectedIdentity)
    {
        using SafeFileHandle handle = CreateFile(NativePath(path), FileReadAttributes,
            FileShareRead | FileShareWrite | FileShareDelete, 0, OpenExisting,
            FileFlagBackupSemantics | 0x00200000, 0);
        if (handle.IsInvalid || GetFileInformationByHandleEx(handle, 9, out var tag, 8) == 0) return false;
        uint state = CfGetPlaceholderStateFromAttributeTag(tag.Attributes, tag.Tag);
        // Only a fully resident, in-sync placeholder. Never recall content to audit it.
        if ((state & 0x39) != 0x09 || (tag.Attributes & (uint)FileAttributes.Directory) != 0) return false;
        return DecodePlaceholderIdentity(handle).Equals(expectedIdentity, StringComparison.OrdinalIgnoreCase);
    }

    internal static string ReadPlaceholderIdentity(string path, out bool needsCloudData)
    {
        using SafeFileHandle handle = CreateFile(NativePath(path), FileReadAttributes,
            FileShareRead | FileShareWrite | FileShareDelete, 0, OpenExisting,
            FileFlagBackupSemantics | 0x00200000, 0);
        if (handle.IsInvalid)
            throw new IOException("Cannot inspect cloud identity: " + path, Marshal.GetHRForLastWin32Error());
        // FileAttributeTagInfo on the reparse point does not hydrate missing ranges.
        if (GetFileInformationByHandleEx(handle, 9, out var tag, 8) == 0)
            throw new IOException("Cannot inspect cloud residency.", Marshal.GetHRForLastWin32Error());
        uint state = CfGetPlaceholderStateFromAttributeTag(tag.Attributes, tag.Tag);
        if (state == uint.MaxValue || (state & 1) == 0) throw new IOException("Unknown placeholder residency.");
        needsCloudData = (state & 0x10) != 0; // CF_PLACEHOLDER_STATE_PARTIAL
        return DecodePlaceholderIdentity(handle);
    }

    private static string DecodePlaceholderIdentity(SafeFileHandle handle)
    {
        Span<byte> buffer = stackalloc byte[8192];
        PInvoke.CfGetPlaceholderInfo(handle, CF_PLACEHOLDER_INFO_CLASS.CF_PLACEHOLDER_INFO_BASIC, buffer).ThrowOnFailure();
        CF_PLACEHOLDER_BASIC_INFO info = MemoryMarshal.Read<CF_PLACEHOLDER_BASIC_INFO>(buffer);
        int offset = (int)Marshal.OffsetOf<CF_PLACEHOLDER_BASIC_INFO>(nameof(CF_PLACEHOLDER_BASIC_INFO.FileIdentity));
        if (info.FileIdentityLength > buffer.Length - offset)
            throw new InvalidDataException("Cloud identity exceeds the metadata buffer.");
        return FileIdentityCodec.Decode(buffer.Slice(offset, (int)info.FileIdentityLength));
    }

    public static unsafe void RepairDirectoryPopulation(string path)
    {
        // Opening the reparse point avoids requesting enumeration/hydration from
        // an old placeholder. Change population policy only, never file data.
        using SafeFileHandle handle = CreateFile(NativePath(path), FileWriteData | FileReadAttributes,
            FileShareRead | FileShareWrite | FileShareDelete, 0, OpenExisting,
            FileFlagBackupSemantics | 0x00200000, 0); // FILE_FLAG_OPEN_REPARSE_POINT
        if (handle.IsInvalid) throw new IOException("Cannot repair cloud folder: " + path, Marshal.GetHRForLastWin32Error());
        PInvoke.CfUpdatePlaceholder(new HANDLE(handle.DangerousGetHandle()), null, null, 0, null, 0,
            CF_UPDATE_FLAGS.CF_UPDATE_FLAG_DISABLE_ON_DEMAND_POPULATION, null, null).ThrowOnFailure();
        GC.KeepAlive(handle);
    }

    public static void MarkInSync(string path)
    {
        using SafeFileHandle handle = OpenForPlaceholderManagement(path, FileReadAttributes);
        PInvoke.CfSetInSyncState(
            handle,
            CF_IN_SYNC_STATE.CF_IN_SYNC_STATE_IN_SYNC,
            CF_SET_IN_SYNC_FLAGS.CF_SET_IN_SYNC_FLAG_NONE).ThrowOnFailure();
        RefreshShell(path);
    }

    internal static void MarkVerifiedFile(string path, string cloudPath, bool placeholder)
    {
        // CfAPI must not post its native completions to an asynchronous .NET FileStream handle.
        // The caller's read lease still prevents replacement or a write between hash and mark.
        using SafeFileHandle metadata = OpenForPlaceholderManagement(path, FileReadAttributes);
        if (placeholder)
            PInvoke.CfSetInSyncState(metadata, CF_IN_SYNC_STATE.CF_IN_SYNC_STATE_IN_SYNC,
                CF_SET_IN_SYNC_FLAGS.CF_SET_IN_SYNC_FLAG_NONE).ThrowOnFailure();
        else
            PInvoke.CfConvertToPlaceholder(metadata, FileIdentityCodec.Encode(cloudPath),
                CF_CONVERT_FLAGS.CF_CONVERT_FLAG_MARK_IN_SYNC).ThrowOnFailure();
        RefreshShell(path);
    }

    public static void SetPinState(string path, bool pinned, bool recursive)
    {
        using SafeFileHandle handle = CreateFile(
            NativePath(path),
            FileReadData | FileReadAttributes,
            FileShareRead | FileShareWrite | FileShareDelete,
            0,
            OpenExisting,
            FileFlagBackupSemantics,
            0);
        if (handle.IsInvalid)
        {
            throw new IOException(
                $"Не удалось открыть placeholder: {path}",
                Marshal.GetExceptionForHR(Marshal.GetHRForLastWin32Error()));
        }

        CF_SET_PIN_FLAGS flags = recursive
            ? CF_SET_PIN_FLAGS.CF_SET_PIN_FLAG_RECURSE
            : CF_SET_PIN_FLAGS.CF_SET_PIN_FLAG_NONE;
        PInvoke.CfSetPinState(
            handle,
            pinned ? CF_PIN_STATE.CF_PIN_STATE_PINNED : CF_PIN_STATE.CF_PIN_STATE_UNPINNED,
            flags).ThrowOnFailure();
        RefreshShell(path);
    }

    public static void HydrateFile(string path)
    {
        using SafeFileHandle handle = CreateFile(
            NativePath(path),
            FileReadData | FileReadAttributes,
            FileShareRead | FileShareWrite | FileShareDelete,
            0,
            OpenExisting,
            0,
            0);
        if (handle.IsInvalid)
        {
            throw new IOException(
                $"Не удалось открыть файл для офлайн-загрузки: {path}",
                Marshal.GetExceptionForHR(Marshal.GetHRForLastWin32Error()));
        }

        PInvoke.CfHydratePlaceholder(
            handle,
            StartingOffset: 0,
            Length: -1,
            CF_HYDRATE_FLAGS.CF_HYDRATE_FLAG_NONE).ThrowOnFailure();
        RefreshShell(path);
    }

    public static long GetAllocatedSize(string path)
    {
        uint high;
        Marshal.SetLastPInvokeError(0);
        uint low = GetCompressedFileSize(NativePath(path), out high);
        int error = Marshal.GetLastPInvokeError();
        if (low == uint.MaxValue && error != 0)
        {
            return 0;
        }

        return checked((long)(((ulong)high << 32) | low));
    }

    public static bool TryDehydrateFile(string path, out long releasedBytes)
    {
        releasedBytes = 0;
        long before = GetAllocatedSize(path);
        if (before <= 0)
        {
            return true;
        }

        try
        {
            using SafeFileHandle handle = OpenForPlaceholderManagement(path);
            HRESULT result = PInvoke.CfDehydratePlaceholder(
                handle,
                StartingOffset: 0,
                Length: -1,
                CF_DEHYDRATE_FLAGS.CF_DEHYDRATE_FLAG_BACKGROUND);
            if (result.Failed)
            {
                return false;
            }

            releasedBytes = Math.Max(0, before - GetAllocatedSize(path));
            RefreshShell(path);
            return true;
        }
        catch (IOException)
        {
            return false;
        }
    }

    private static bool TryGetPlaceholderInfo(string path, out CF_IN_SYNC_STATE inSyncState, bool strict = false)
    {
        inSyncState = CF_IN_SYNC_STATE.CF_IN_SYNC_STATE_NOT_IN_SYNC;
        using SafeFileHandle handle = CreateFile(
            NativePath(path),
            FileReadAttributes,
            FileShareRead | FileShareWrite | FileShareDelete,
            0,
            OpenExisting,
            FileFlagBackupSemantics | 0x00200000,
            0);
        if (handle.IsInvalid)
        {
            if (strict) throw new IOException("Cannot inspect cloud metadata: " + path, Marshal.GetHRForLastWin32Error());
            return false;
        }

        Span<byte> buffer = stackalloc byte[8192];
        HRESULT result = PInvoke.CfGetPlaceholderInfo(
                handle,
                CF_PLACEHOLDER_INFO_CLASS.CF_PLACEHOLDER_INFO_BASIC,
                buffer);
        if (result.Failed)
        {
            if (strict) throw new IOException("Cannot inspect cloud metadata: " + path, result.Value);
            return false;
        }

        inSyncState = (CF_IN_SYNC_STATE)BinaryPrimitives.ReadInt32LittleEndian(buffer[4..8]);
        return true;
    }

    private static SafeFileHandle OpenForPlaceholderManagement(string path,
        uint access = FileReadData | FileWriteData | FileReadAttributes | FileWriteAttributes)
    {
        SafeFileHandle handle = CreateFile(
            NativePath(path),
            access,
            FileShareRead | FileShareWrite | FileShareDelete,
            0,
            OpenExisting,
            FileFlagBackupSemantics,
            0);
        if (handle.IsInvalid)
        {
            throw new IOException(
                $"Не удалось открыть файл для обновления облачного статуса: {path}",
                Marshal.GetExceptionForHR(Marshal.GetHRForLastWin32Error()));
        }

        return handle;
    }

    public static void RefreshShell(string path)
    {
        string fullPath = Path.GetFullPath(path);
        uint eventId = Directory.Exists(fullPath) ? ShcneUpdateDir : ShcneUpdateItem;
        SHChangeNotify(
            eventId | ShcneAttributes,
            ShcnfPathW | ShcnfFlushNoWait,
            fullPath,
            0);
    }

    [LibraryImport("kernel32.dll", EntryPoint = "CreateFileW", SetLastError = true, StringMarshalling = StringMarshalling.Utf16)]
    private static partial SafeFileHandle CreateFile(
        string fileName,
        uint desiredAccess,
        uint shareMode,
        nint securityAttributes,
        uint creationDisposition,
        uint flagsAndAttributes,
        nint templateFile);

    [LibraryImport(
        "kernel32.dll",
        EntryPoint = "GetCompressedFileSizeW",
        SetLastError = true,
        StringMarshalling = StringMarshalling.Utf16)]
    private static partial uint GetCompressedFileSize(string fileName, out uint fileSizeHigh);

    [LibraryImport("shell32.dll", EntryPoint = "SHChangeNotify", StringMarshalling = StringMarshalling.Utf16)]
    private static partial void SHChangeNotify(uint eventId, uint flags, string item1, nint item2);
}
