using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Runtime.InteropServices;
using System.Security;
using System.Text;
using System.Text.RegularExpressions;
using System.Xml.Linq;
using Microsoft.Win32;

namespace LocalSwitcher
{
    internal sealed class CatalogApp
    {
        internal string Key;
        internal string Name;
        internal string Detail;
        internal bool Running;
        internal bool Installed;
    }

    internal static class ApplicationCatalog
    {
        private static readonly StringComparer IgnoreCase = StringComparer.OrdinalIgnoreCase;
        private static readonly HashSet<string> Hosts = new HashSet<string>((
            "applicationframehost.exe backgroundtaskhost.exe conhost.exe openconsole.exe csrss.exe dllhost.exe " +
            "dwm.exe explorerframe.exe lockapp.exe msedgewebview2.exe mshta.exe msiexec.exe prevhost.exe " +
            "rundll32.exe runtimebroker.exe searchapp.exe searchhost.exe searchui.exe services.exe " +
            "shellexperiencehost.exe shellhost.exe sihost.exe smartscreen.exe startmenuexperiencehost.exe " +
            "svchost.exe systemsettingsadminflows.exe taskhostw.exe textinputhost.exe useroobebroker.exe " +
            "widgets.exe widgetservice.exe wininit.exe winlogon.exe wscript.exe cscript.exe werfault.exe " +
            "sppsvc.exe consent.exe control.exe mmc.exe regsvr32.exe desktopoverlayhost.exe sdxhelper.exe " +
            "ms-teamsupdate.exe acrobatinfo.exe").Split(' '), IgnoreCase);
        private static readonly HashSet<string> ShellClasses = new HashSet<string>(
            new[] { "Progman", "WorkerW", "Shell_TrayWnd", "Shell_SecondaryTrayWnd", "#32769" }, IgnoreCase);
        private static readonly HashSet<string> CommandHosts = new HashSet<string>(
            new[] { "cmd.exe", "powershell.exe", "pwsh.exe", "python.exe", "pythonw.exe" }, IgnoreCase);

        private sealed class WindowApp
        {
            internal string Key, Path;
            internal WindowApp(string key, string path) { Key = key; Path = path; }
        }

        private sealed class Shortcut
        {
            internal string Name, Path, Arguments;
        }

        // Published only after a complete menu scan. Readers never mutate this map.
        private static volatile Dictionary<string, string> installedImageKeys = new Dictionary<string, string>(IgnoreCase);
        private sealed class CacheEntry
        {
            internal IntPtr Window;
            internal uint Pid, Time;
            internal string Key;
            internal string ExecutableKey;
            internal string PathKey;
        }
        private static volatile CacheEntry lastWindow;

        internal static string KeyForWindow(IntPtr topWindow)
        {
            CacheEntry value = IdentityForWindow(topWindow);
            return value == null ? null : value.Key;
        }

        internal static string ExecutableKeyForWindow(IntPtr topWindow)
        {
            CacheEntry value = IdentityForWindow(topWindow);
            return value == null ? null : value.ExecutableKey;
        }

        internal static string PathKeyForWindow(IntPtr topWindow)
        {
            CacheEntry value = IdentityForWindow(topWindow);
            return value == null ? null : value.PathKey;
        }

        private static CacheEntry IdentityForWindow(IntPtr topWindow)
        {
            if (topWindow == IntPtr.Zero) return null;
            uint pid;
            GetWindowThreadProcessId(topWindow, out pid);
            if (pid == 0) return null;
            uint now = unchecked((uint)Environment.TickCount);
            CacheEntry hit = lastWindow;
            if (hit != null && hit.Window == topWindow && hit.Pid == pid && unchecked(now - hit.Time) < 1200)
                return hit;
            WindowApp app = ResolveWindow(topWindow, pid);
            string executable = app == null || string.IsNullOrEmpty(app.Path) ? null : Path.GetFileName(app.Path);
            hit = new CacheEntry { Window = topWindow, Pid = pid, Time = now,
                Key = app == null ? null : app.Key, ExecutableKey = executable == null ? null : "exe:" + executable.ToLowerInvariant(),
                PathKey = executable != null && executable.EndsWith(".exe", StringComparison.OrdinalIgnoreCase)
                    && !app.Key.StartsWith("app:", StringComparison.Ordinal) ? PathKey(app.Path) : null };
            lastWindow = hit;
            return hit;
        }

        internal static List<CatalogApp> Load()
        {
            var apps = new Dictionary<string, CatalogApp>(IgnoreCase);
            var images = new Dictionary<string, string>(IgnoreCase);
            var classicFiles = new Dictionary<string, HashSet<string>>(IgnoreCase);
            var shortcuts = new List<Shortcut>();
            ReadStartMenu(apps, images, shortcuts);
            foreach (Shortcut shortcut in shortcuts.OrderBy(s => string.IsNullOrEmpty(s.Arguments) ? 0 : 1)
                       .ThenBy(s => s.Name, StringComparer.CurrentCultureIgnoreCase))
                AddInstalled(apps, images, classicFiles, shortcut.Name, shortcut.Path, shortcut.Arguments);
            ReadAppPaths(apps, images, classicFiles);
            SeparateProducts(apps, images, classicFiles);
            installedImageKeys = images;
            lastWindow = null;
            return AddOpenWindows(apps);
        }

        internal static List<CatalogApp> RefreshRunning(IEnumerable<CatalogApp> existing)
        {
            var apps = new Dictionary<string, CatalogApp>(IgnoreCase);
            if (existing != null)
                foreach (var app in existing.Where(a => a.Installed))
                    apps[app.Key] = new CatalogApp { Key = app.Key, Name = app.Name, Detail = app.Detail, Installed = true };
            return AddOpenWindows(apps);
        }

        private static List<CatalogApp> AddOpenWindows(Dictionary<string, CatalogApp> apps)
        {
            EnumWindows(delegate(IntPtr window, IntPtr param) {
                if (!IsApplicationWindow(window)) return true;
                uint pid;
                GetWindowThreadProcessId(window, out pid);
                WindowApp app = ResolveWindow(window, pid);
                if (app == null) return true;
                CatalogApp known;
                if (!apps.TryGetValue(app.Key, out known))
                {
                    if (app.Path == null) return true;
                    known = new CatalogApp { Key = app.Key, Name = app.Key == EnterpriseKey ? EnterpriseName : FileNameForDisplay(app.Path), Detail = app.Path };
                    apps.Add(app.Key, known);
                }
                known.Running = true;
                return true;
            }, IntPtr.Zero);
            // The product's own test field and search box have separate behaviour.
            // KeyForWindow still identifies a foreground instance.
            apps.Remove("exe:localswitcher.exe");
            return apps.Values.OrderByDescending(a => a.Running)
                .ThenBy(a => a.Name, StringComparer.CurrentCultureIgnoreCase).ThenBy(a => a.Key, IgnoreCase).ToList();
        }

        private static void ReadStartMenu(Dictionary<string, CatalogApp> apps,
            Dictionary<string, string> images, List<Shortcut> shortcuts)
        {
            // AppsFolder is the shell's view of launchable entries from both Start menus and registered packages.
            const string appId = "System.AppUserModel.ID", prefix = "System.AppUserModel.";
            dynamic shell = null, folder = null, items = null;
            try
            {
                var type = Type.GetTypeFromProgID("Shell.Application");
                if (type == null) return;
                shell = Activator.CreateInstance(type);
                folder = shell.NameSpace("shell:AppsFolder");
                if (folder == null) return;
                items = folder.Items();
                int count = items.Count;
                for (int i = 0; i < count; i++)
                {
                    dynamic item = null;
                    try
                    {
                        item = items.Item(i);
                        string name = (string)item.Name;
                        if (string.IsNullOrWhiteSpace(name) || IsRemovalName(name)) continue;
                        string id = Attribute((object)item, appId);
                        string family = Attribute((object)item, prefix + "PackageFamilyName");
                        if (IsPackageId(id) && !string.IsNullOrEmpty(family) && id.StartsWith(family + "!", StringComparison.OrdinalIgnoreCase))
                        {
                            string key = "app:" + id;
                            apps[key] = new CatalogApp { Key = key, Name = name, Installed = true, Detail = id };
                            MapPackageImage(images, Attribute((object)item, prefix + "PackageInstallPath"), id);
                            continue;
                        }
                        string target = Attribute((object)item, "System.Link.TargetParsingPath");
                        if (string.Equals(id, "Microsoft.Windows.Explorer", StringComparison.OrdinalIgnoreCase))
                            target = Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.Windows), "explorer.exe");
                        shortcuts.Add(new Shortcut { Name = name, Path = target, Arguments = Attribute((object)item, "System.Link.Arguments") });
                    }
                    catch (COMException) { }
                    finally { Release((object)item); }
                }
            }
            catch (COMException) { }
            finally { Release((object)items); Release((object)folder); Release((object)shell); }
        }

        private static string Attribute(dynamic item, string property)
        {
            try { return item.ExtendedProperty(property) as string; }
            catch (COMException) { return null; }
        }

        private static void Release(object value)
        {
            if (value != null && Marshal.IsComObject(value)) Marshal.ReleaseComObject(value);
        }

        private static void MapPackageImage(Dictionary<string, string> images, string directory, string id)
        {
            if (string.IsNullOrEmpty(directory)) return;
            try
            {
                string path = Path.Combine(directory, "AppxManifest.xml");
                if (!File.Exists(path)) return;
                var root = XElement.Load(path);
                XNamespace ns = root.Name.Namespace;
                var entries = root.Element(ns + "Applications");
                if (entries == null) return;
                string localId = id.Substring(id.IndexOf('!') + 1);
                string family = id.Substring(0, id.IndexOf('!'));
                foreach (var entry in entries.Elements(ns + "Application"))
                {
                    string childId = (string)entry.Attribute("Id");
                    if (string.IsNullOrEmpty(childId)) continue;
                    if (!IgnoreCase.Equals(childId, localId) && !entry.Descendants().Any(e => e.Name.LocalName == "ExecutionAlias")) continue;
                    string exe = (string)entry.Attribute("Executable");
                    if (string.IsNullOrEmpty(exe) || !exe.EndsWith(".exe", StringComparison.OrdinalIgnoreCase)) continue;
                    string file = Path.GetFullPath(Path.Combine(directory, exe.Replace('/', '\\')));
                    string key = "app:" + family + "!" + childId, previous;
                    images[file] = images.TryGetValue(file, out previous) && !IgnoreCase.Equals(previous, key) ? null : key;
                }
            }
            catch (IOException) { }
            catch (UnauthorizedAccessException) { }
            catch (System.Xml.XmlException) { }
            catch (ArgumentException) { }
            catch (NotSupportedException) { }
        }

        private static void ReadAppPaths(Dictionary<string, CatalogApp> apps, Dictionary<string, string> images,
            Dictionary<string, HashSet<string>> classicFiles)
        {
            RegistryView[] views = Environment.Is64BitOperatingSystem
                ? new[] { RegistryView.Registry64, RegistryView.Registry32 } : new[] { RegistryView.Registry32 };
            foreach (RegistryHive hive in new[] { RegistryHive.CurrentUser, RegistryHive.LocalMachine })
            foreach (RegistryView view in views)
            {
                try
                {
                    using (var root = RegistryKey.OpenBaseKey(hive, view))
                    using (var paths = root.OpenSubKey(@"SOFTWARE\Microsoft\Windows\CurrentVersion\App Paths"))
                    {
                        if (paths == null) continue;
                        foreach (string entry in paths.GetSubKeyNames())
                        {
                            if (!entry.EndsWith(".exe", StringComparison.OrdinalIgnoreCase)) continue;
                            using (var key = paths.OpenSubKey(entry))
                            {
                                string path = key == null ? null : key.GetValue(null) as string;
                                AddInstalled(apps, images, classicFiles, null, path, null);
                            }
                        }
                    }
                }
                catch (SecurityException) { }
                catch (UnauthorizedAccessException) { }
                catch (IOException) { }
            }
        }

        private static void AddInstalled(Dictionary<string, CatalogApp> apps, Dictionary<string, string> images,
            Dictionary<string, HashSet<string>> classicFiles, string name, string target, string arguments)
        {
            if (string.IsNullOrWhiteSpace(target)) return;
            string path = Environment.ExpandEnvironmentVariables(target.Trim().Trim('"'));
            if (!path.EndsWith(".exe", StringComparison.OrdinalIgnoreCase) || !Path.IsPathRooted(path) || !File.Exists(path)) return;
            path = Path.GetFullPath(path);
            string file = Path.GetFileName(path);
            if (IsServiceOrInstaller(file)) return;
            if (!string.IsNullOrEmpty(arguments))
            {
                if (CommandHosts.Contains(file) || arguments.IndexOf("--app", StringComparison.OrdinalIgnoreCase) >= 0
                    || arguments.IndexOf("uninstall", StringComparison.OrdinalIgnoreCase) >= 0
                    || arguments.IndexOf("-remove", StringComparison.OrdinalIgnoreCase) >= 0) return;
            }
            string key;
            if (!images.TryGetValue(path, out key) || key == null) key = ExeKey(file);
            // A package can register console aliases in App Paths without exposing
            // another selectable application in the Start menu (e.g. Python's launcher).
            if (name == null && key.StartsWith("app:", StringComparison.Ordinal) && !apps.ContainsKey(key)) return;
            if (key.StartsWith("exe:", StringComparison.Ordinal))
            {
                HashSet<string> paths;
                if (!classicFiles.TryGetValue(key, out paths)) classicFiles[key] = paths = new HashSet<string>(IgnoreCase);
                paths.Add(path);
            }
            CatalogApp found;
            if (!apps.TryGetValue(key, out found))
                apps.Add(key, new CatalogApp { Key = key, Name = key == EnterpriseKey ? EnterpriseName : (name ?? FileNameForDisplay(path)), Detail = path, Installed = true });
            else if (key.StartsWith("exe:", StringComparison.Ordinal) && !IgnoreCase.Equals(found.Detail, path))
                found.Detail = key == EnterpriseKey ? "Пускатель, тонкий и толстый клиенты 1С" : file + " · несколько расположений";
        }

        private static void SeparateProducts(Dictionary<string, CatalogApp> apps, Dictionary<string, string> images,
            Dictionary<string, HashSet<string>> classicFiles)
        {
            foreach (var group in classicFiles.Where(g => g.Value.Count > 1 && g.Key != EnterpriseKey && g.Key != "exe:localswitcher.exe"))
            {
                var candidates = group.Value.OrderBy(p => p, IgnoreCase)
                    .Select(p => new { Path = p, Product = ProductName(p) }).ToList();
                if (candidates.Any(c => string.IsNullOrEmpty(c.Product))) continue;
                var editions = candidates.GroupBy(c => ProductFamily(c.Product), IgnoreCase).ToList();
                if (editions.Count < 2) continue;
                apps.Remove(group.Key);
                foreach (var edition in editions)
                {
                    var first = edition.First();
                    string key = PathKey(first.Path);
                    apps[key] = new CatalogApp { Key = key, Name = first.Product, Detail = first.Path, Installed = true };
                    foreach (var copy in edition) images[copy.Path] = key;
                }
            }
        }

        private static string PathKey(string fullPath) { return "path:" + fullPath.Replace('/', '\\').ToLowerInvariant(); }

        private static string ProductName(string path)
        {
            try { return (FileVersionInfo.GetVersionInfo(path).ProductName ?? "").Trim(); }
            catch (IOException) { return null; }
            catch (UnauthorizedAccessException) { return null; }
            catch (System.ComponentModel.Win32Exception) { return null; }
        }

        private static string ProductFamily(string product)
        {
            string value = product.ToLowerInvariant().Replace("®", "").Replace("™", "");
            if (value.Contains("windows") && (value.Contains("operating system") || value.Contains("операционная система")))
                return "microsoft windows";
            // Version and architecture suffixes do not identify different products.
            value = Regex.Replace(value, @"\b(?:v?\d+(?:\.\d+)*|x64|x86(?:-64)?|amd64|arm64|\d+[- ]bit)\b", "");
            return Regex.Replace(value, @"[\s()\-_.]+", " ").Trim();
        }

        private static bool IsRemovalName(string name)
        {
            return new[] { "uninstall", "unins000", "remove ", "удалить ", "удаление ", "деинстал", "деинсталлятор" }
                .Any(prefix => name.StartsWith(prefix, StringComparison.OrdinalIgnoreCase));
        }

        private static bool IsServiceOrInstaller(string file)
        {
            if (string.IsNullOrEmpty(file) || Hosts.Contains(file)) return true;
            string lower = file.ToLowerInvariant();
            return lower.StartsWith("unins", StringComparison.Ordinal) || lower.Contains("uninstall")
                || lower == "setup.exe" || lower == "install.exe" || lower == "installer.exe"
                || lower == "update.exe" || lower == "updater.exe" || lower.EndsWith("crashhandler.exe", StringComparison.Ordinal);
        }

        private static string FileNameForDisplay(string path)
        {
            try
            {
                var info = FileVersionInfo.GetVersionInfo(path);
                if (!string.IsNullOrWhiteSpace(info.FileDescription)) return info.FileDescription.Trim();
                if (!string.IsNullOrWhiteSpace(info.ProductName)) return info.ProductName.Trim();
            }
            catch (IOException) { }
            catch (UnauthorizedAccessException) { }
            catch (System.ComponentModel.Win32Exception) { }
            return Path.GetFileNameWithoutExtension(path);
        }

        private const string EnterpriseKey = "exe:1cv8.exe";
        private const string EnterpriseName = "1С:Предприятие";
        private static string ExeKey(string name)
        {
            switch (name.ToLowerInvariant())
            {
                case "1cestart.exe": case "1cv8s.exe": case "1cv8c.exe": case "1cv8.exe":
                    return EnterpriseKey;
                default: return "exe:" + name.ToLowerInvariant();
            }
        }

        private static bool IsPackageId(string id)
        {
            if (string.IsNullOrEmpty(id)) return false;
            int split = id.IndexOf('!');
            return split > 0 && split < id.Length - 1 && id.LastIndexOf('_', split) > 0;
        }

        private static bool IsApplicationWindow(IntPtr window)
        {
            if (!IsWindowVisible(window) || ShellClasses.Contains(WindowClass(window))) return false;
            const int GwlExstyle = -20, ToolWindow = 0x80, AppWindow = 0x40000, NoActivate = 0x8000000;
            int ex = GetWindowLong(window, GwlExstyle);
            if ((ex & (ToolWindow | NoActivate)) != 0) return false;
            if ((ex & AppWindow) == 0 && GetWindow(window, 4) != IntPtr.Zero) return false;
            int cloaked;
            return DwmGetWindowAttribute(window, 14, out cloaked, 4) != 0 || cloaked == 0;
        }

        private static string WindowClass(IntPtr window)
        {
            var name = new StringBuilder(160);
            GetClassName(window, name, name.Capacity);
            return name.ToString();
        }

        private static WindowApp ResolveWindow(IntPtr window, uint pid)
        {
            if (pid == 0 || ShellClasses.Contains(WindowClass(window))) return null;
            bool frame;
            WindowApp app = ResolveProcess(pid, out frame);
            if (!frame)
            {
                if (app != null && IgnoreCase.Equals(Path.GetFileName(app.Path), "soffice.bin"))
                {
                    // The suite runs several applications inside one binary. Its window
                    // app IDs distinguish the GUI launchers listed in the Start menu.
                    string officeId = (WindowAppId(window) ?? "").ToLowerInvariant();
                    const string prefix = "thedocumentfoundation.libreoffice.";
                    string component = officeId.StartsWith(prefix, StringComparison.Ordinal) ? officeId.Substring(prefix.Length) : "";
                    switch (component)
                    {
                        case "writer": case "calc": case "draw": case "impress": case "math": case "base":
                            return new WindowApp(ExeKey("s" + component + ".exe"), app.Path);
                        default: return new WindowApp(ExeKey("soffice.exe"), app.Path);
                    }
                }
                return app;
            }

            // The frame process owns windows for multiple apps. Only a child with
            // its own package identity or the frame's declared app ID identifies this window.
            var seen = new HashSet<uint> { pid };
            EnumChildWindows(window, delegate(IntPtr child, IntPtr unused) {
                uint childPid;
                GetWindowThreadProcessId(child, out childPid);
                if (childPid == 0 || !seen.Add(childPid)) return true;
                bool ignored;
                var candidate = ResolveProcess(childPid, out ignored);
                if (candidate == null || !candidate.Key.StartsWith("app:", StringComparison.Ordinal)) return true;
                app = candidate;
                return false;
            }, IntPtr.Zero);
            if (app != null) return app;
            string id = WindowAppId(window);
            return IsPackageId(id) ? new WindowApp("app:" + id, null) : null;
        }

        private static WindowApp ResolveProcess(uint pid, out bool frame)
        {
            frame = false;
            IntPtr process = OpenProcess(0x1000, false, pid);
            if (process == IntPtr.Zero) return null;
            try
            {
                var pathBuffer = new StringBuilder(1024);
                int length = pathBuffer.Capacity;
                if (!QueryFullProcessImageName(process, 0, pathBuffer, ref length)) return null;
                string path = pathBuffer.ToString(), file = Path.GetFileName(path);
                frame = IgnoreCase.Equals(file, "ApplicationFrameHost.exe");
                if (IsServiceOrInstaller(file)) return null;
                var identity = new StringBuilder(256);
                uint size = (uint)identity.Capacity;
                if (GetApplicationUserModelId(process, ref size, identity) == 0 && IsPackageId(identity.ToString()))
                    return new WindowApp("app:" + identity, path);
                string key;
                if (installedImageKeys.TryGetValue(path, out key) && key != null) return new WindowApp(key, path);
                if (IgnoreCase.Equals(file, "soffice.bin")) return new WindowApp(ExeKey("soffice.exe"), path);
                if (!file.EndsWith(".exe", StringComparison.OrdinalIgnoreCase)) return null;
                return new WindowApp(ExeKey(file), path);
            }
            finally { CloseHandle(process); }
        }

        private static string WindowAppId(IntPtr window)
        {
            Guid iid = typeof(IPropertyStore).GUID;
            IPropertyStore store;
            if (SHGetPropertyStoreForWindow(window, ref iid, out store) < 0 || store == null) return null;
            try
            {
                var key = new PropertyKey { Format = new Guid("9F4C2855-9F79-4B39-A8D0-E1D42DE1D5F3"), Id = 5 };
                PropVariant value;
                if (store.GetValue(ref key, out value) < 0) return null;
                try
                {
                    return value.Type == 31 ? Marshal.PtrToStringUni(value.Value) : null;
                }
                finally { PropVariantClear(ref value); }
            }
            finally { Release(store); }
        }

        [StructLayout(LayoutKind.Sequential)]
        private struct PropertyKey { internal Guid Format; internal uint Id; }
        [StructLayout(LayoutKind.Explicit, Size = 24)]
        private struct PropVariant
        {
            [FieldOffset(0)] internal ushort Type;
            [FieldOffset(8)] internal IntPtr Value;
        }
        [ComImport, Guid("886D8EEB-8CF2-4446-8D02-CDBA1DBDCF99"), InterfaceType(ComInterfaceType.InterfaceIsIUnknown)]
        private interface IPropertyStore
        {
            [PreserveSig] int GetCount(out uint count);
            [PreserveSig] int GetAt(uint index, out PropertyKey key);
            [PreserveSig] int GetValue(ref PropertyKey key, out PropVariant value);
        }
        private delegate bool EnumCallback(IntPtr window, IntPtr parameter);
        [DllImport("user32.dll")] private static extern bool EnumWindows(EnumCallback callback, IntPtr parameter);
        [DllImport("user32.dll")] private static extern bool EnumChildWindows(IntPtr window, EnumCallback callback, IntPtr parameter);
        [DllImport("user32.dll")] private static extern uint GetWindowThreadProcessId(IntPtr window, out uint pid);
        [DllImport("user32.dll")] private static extern bool IsWindowVisible(IntPtr window);
        [DllImport("user32.dll")] private static extern IntPtr GetWindow(IntPtr window, uint command);
        [DllImport("user32.dll", EntryPoint = "GetWindowLongW")] private static extern int GetWindowLong(IntPtr window, int index);
        [DllImport("user32.dll", CharSet = CharSet.Unicode)] private static extern int GetClassName(IntPtr window, StringBuilder name, int length);
        [DllImport("dwmapi.dll")] private static extern int DwmGetWindowAttribute(IntPtr window, int attribute, out int value, int bytes);
        [DllImport("kernel32.dll")] private static extern IntPtr OpenProcess(uint rights, bool inherit, uint pid);
        [DllImport("kernel32.dll")] private static extern bool CloseHandle(IntPtr handle);
        [DllImport("kernel32.dll", CharSet = CharSet.Unicode)] private static extern bool QueryFullProcessImageName(IntPtr process, uint flags, StringBuilder path, ref int length);
        [DllImport("kernel32.dll", ExactSpelling = true, CharSet = CharSet.Unicode)] private static extern int GetApplicationUserModelId(IntPtr process, ref uint length, StringBuilder id);
        [DllImport("shell32.dll")] private static extern int SHGetPropertyStoreForWindow(IntPtr window, ref Guid iid, [MarshalAs(UnmanagedType.Interface)] out IPropertyStore store);
        [DllImport("ole32.dll")] private static extern int PropVariantClear(ref PropVariant value);
    }
}
