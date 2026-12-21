using System.Diagnostics;
using System.Security.Cryptography;

namespace RagCloudFiles;

internal static class LocalSwitcherHost
{
    private static readonly string DirectoryPath = Path.Combine(WindowsBootstrap.InstallDirectory, "LocalSwitcher");
    private static readonly string Executable = Path.Combine(DirectoryPath, "LocalSwitcher.exe");

    internal static string Extract(string directory)
    {
        using Stream payload = typeof(LocalSwitcherHost).Assembly.GetManifestResourceStream("RagCloudFiles.LocalSwitcher.exe")
            ?? throw new InvalidDataException("LocalSwitcher отсутствует в сборке клиента.");
        string target = Path.Combine(directory, "LocalSwitcher.exe");
        if (File.Exists(target))
        {
            using FileStream installed = File.OpenRead(target);
            if (installed.Length == payload.Length && SHA256.HashData(installed).SequenceEqual(SHA256.HashData(payload)))
                return target;
            payload.Position = 0;
        }

        Directory.CreateDirectory(directory);
        string temporary = target + "." + Guid.NewGuid().ToString("N") + ".tmp";
        try
        {
            using (FileStream output = new(temporary, FileMode.CreateNew, FileAccess.Write, FileShare.None))
                payload.CopyTo(output);
            File.Move(temporary, target, overwrite: true);
        }
        finally { File.Delete(temporary); }
        return target;
    }

    private static Process Launch(string arguments)
    {
        // A previous instance may have declined exit to protect unsaved changes.
        // Use it until the user finishes editing and Windows releases its executable.
        using Process? hosted = FindHostedInstance();
        return Process.Start(new ProcessStartInfo(hosted is null ? Extract(DirectoryPath) : Executable, arguments)
        {
            UseShellExecute = false,
            WorkingDirectory = DirectoryPath,
        }) ?? throw new InvalidOperationException("Не удалось запустить LocalSwitcher.");
    }

    public static void OpenSettings()
    {
        using Process command = Launch("");
    }

    public static async Task StartAsync()
    {
        using Process process = Launch("--tray");
        // A second launch returns zero after detecting the current instance.
        await Task.Run(() =>
        {
            try
            {
                if (!process.WaitForInputIdle(8000))
                    throw new TimeoutException("LocalSwitcher не отвечает при запуске.");
            }
            catch (InvalidOperationException) when (process.HasExited) { }
            if (process.HasExited && process.ExitCode != 0)
                throw new InvalidOperationException("LocalSwitcher завершился с ошибкой при запуске.");
        });
    }

    public static async Task StopAsync()
    {
        // Never terminate arbitrary processes or close an independent installation.
        using Process? running = FindHostedInstance();
        if (running is null) return;
        using Process command = Launch("--exit");
        using CancellationTokenSource timeout = new(TimeSpan.FromSeconds(9));
        await command.WaitForExitAsync(timeout.Token);
        if (command.ExitCode == 3)
            throw new InvalidOperationException("Сохраните изменения и закройте окно настроек LocalSwitcher, затем повторите отключение.");
        if (command.ExitCode != 0)
            throw new InvalidOperationException("LocalSwitcher не подтвердил выход. Попробуйте закрыть его через меню в трее.");
        await running.WaitForExitAsync(timeout.Token);
    }

    private static Process? FindHostedInstance()
    {
        using Process current = Process.GetCurrentProcess();
        int session = current.SessionId;
        Process? match = null;
        foreach (Process process in Process.GetProcessesByName("LocalSwitcher"))
        {
            try
            {
                if (match is null && process.SessionId == session &&
                    string.Equals(process.MainModule?.FileName, Executable, StringComparison.OrdinalIgnoreCase))
                    match = process;
            }
            catch (Exception ex) when (ex is InvalidOperationException or System.ComponentModel.Win32Exception) { }
            finally { if (match != process) process.Dispose(); }
        }
        return match;
    }
}
