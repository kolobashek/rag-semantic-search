using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading;
using System.Windows.Forms;
using System.Xml.Linq;

namespace LocalSwitcher
{
    internal static partial class IntegrationTest
    {
        internal static void TestPolicyXml()
        {
            var fresh = CorrectionOptions.Read(null);
            if (fresh.OnlySelected || fresh.AppRules.Length != 0 || !fresh.Automatic || !fresh.SingleShift || !fresh.DoubleShift)
                throw new InvalidOperationException("Fresh profiles must enable all applications without an allowlist.");
            fresh.AppRules = new[] { new AppRule("exe:editor.exe", "Editor", false) };
            var excluded = CorrectionOptions.Read(CorrectionOptions.Write(fresh));
            if (excluded.OnlySelected || excluded.AppRules.Length != 1 || excluded.AppRules[0].Enabled ||
                excluded.AppRules[0].Key != "exe:editor.exe")
                throw new InvalidOperationException("A single exclusion must not opt other applications out.");

            XElement legacy = new XElement("settings", new XAttribute("automatic", false),
                new XElement("word", "SQL"), new XElement("rule", "ehllo=hello"),
                new XElement("program", @"C:\Program Files\Editor\Editor.EXE"), new XElement("program", "chat"));
            Preferences p = CorrectionOptions.Read(legacy);
            if (p.OnlySelected || p.Automatic || !p.Grammar || !p.CapitalizeSentences || !p.DoubleSpacePeriod || p.AppRules.Length != 2 ||
                !p.AppRules.Any(a => a.Key == "exe:editor.exe" && !a.Enabled) ||
                !p.AppRules.Any(a => a.Key == "exe:chat.exe" && !a.Enabled))
                throw new InvalidOperationException("Legacy application exclusions did not migrate.");
            p.OnlySelected = true;
            p.Grammar = p.CapitalizeSentences = p.DoubleSpacePeriod = false;
            p.AppRules = new[] { p.AppRules.Single(a => a.Key == "exe:chat.exe"),
                new AppRule("app:TestPackage!Editor", "Редактор & поиск", true) };
            XElement saved = XElement.Parse(CorrectionOptions.Write(p).ToString());
            Preferences restored = CorrectionOptions.Read(saved);
            if (saved.Elements("program").Any() || !restored.OnlySelected || restored.Automatic ||
                restored.Grammar || restored.CapitalizeSentences || restored.DoubleSpacePeriod ||
                restored.AppRules.Length != 2 || !restored.AppRules.Any(a => a.Key == "exe:chat.exe" && !a.Enabled) ||
                !restored.AppRules.Any(a => a.Key == "app:TestPackage!Editor" && a.Name == "Редактор & поиск" && a.Enabled) ||
                !restored.Words.SequenceEqual(p.Words) || !restored.Rules.SequenceEqual(p.Rules))
                throw new InvalidOperationException("Application settings did not survive an XML round trip.");
        }

        static void SetTestRules(InputController controller, bool onlySelected, params AppRule[] rules)
        {
            CorrectionOptions.Apply(new Preferences { OnlySelected = onlySelected, AppRules = rules });
            controller.RefreshApplicationRules();
        }

        static int ReportPolicy(StreamWriter report, bool passed, string name)
        {
            report.WriteLine((passed ? "PASS " : "FAIL ") + name);
            return passed ? 0 : 1;
        }

        static List<CatalogApp> ReadCatalog()
        {
            List<CatalogApp> rows = null;
            Exception error = null;
            var worker = new Thread(delegate()
            {
                try { rows = ApplicationCatalog.Load(); }
                catch (Exception ex) { error = ex; }
            }) { IsBackground = true };
            worker.SetApartmentState(ApartmentState.STA);
            worker.Start();
            var elapsed = Stopwatch.StartNew();
            while (!worker.Join(0) && elapsed.ElapsedMilliseconds < 45000) Pump(20);
            if (worker.IsAlive) throw new TimeoutException("Timed out reading the application catalog.");
            if (error != null) throw new InvalidOperationException("Could not read the application catalog.", error);
            return rows;
        }

        static int CheckPolicyKeys(StreamWriter report, IntPtr window, int process, bool allowed, string label)
        {
            // Mask 3 means the focused child received F12 down and up, 12 means Pause down and up.
            int failed = CheckChild(report, window, process, allowed ? ChangedSpace : UnchangedSpace,
                Keys.Space, 0, label + " Space");
            failed += CheckChild(report, window, process, allowed ? ChangedWord : UnchangedWord,
                Keys.F12, allowed ? 0 : 3, label + " Ctrl+F12");
            return failed + CheckChild(report, window, process, allowed ? ChangedWord : UnchangedWord,
                Keys.Pause, allowed ? 0 : 12, label + " Pause");
        }

        static int CheckAppRules(StreamWriter report, Form form, TextBox preview, InputController controller)
        {
            Preferences initial = CorrectionOptions.Current;
            IntPtr initialWindow = CorrectionOptions.MainWindow, initialPreview = CorrectionOptions.PreviewEditor;
            string executable = Path.Combine(Path.GetTempPath(), "SwitcherCatalogEditor-" + Guid.NewGuid().ToString("N") + ".exe");
            // The product intentionally hides its own executable name from the picker.
            File.Copy(Application.ExecutablePath, executable, false);
            try
            {
                TestPolicyXml();
                report.WriteLine("PASS legacy settings migration and XML round trip");
                controller.ScopeWindow = form.Handle;
                CorrectionOptions.MainWindow = form.Handle;
                CorrectionOptions.PreviewEditor = preview.Handle;
                SetTestRules(controller, false);
                int failed = 0;
                using (var search = new TextBox { Dock = DockStyle.Top, AccessibleName = "Test catalog search" })
                {
                    form.Controls.Add(search);
                    search.BringToFront();
                    Prepare(form, search, "ghbdtn", 6, 0, 0x409);
                    Space(form, search);
                    if (!Verify(report, "main window search-role EDIT stays untouched", form, search, "ghbdtn ", 0x409)) failed++;
                    SetTestRules(controller, true);
                    Prepare(form, preview, "ghbdtn", 6, 0, 0x409);
                    Space(form, preview);
                    if (!Verify(report, "main window preview EDIT with empty allowlist", form, preview, "привет ", 0x419)) failed++;
                }

                int originalProcess = 0;
                string originalKey = null;
                XElement serialized = null;
                controller.SetPauseHotKey(true);
                failed += WithTarget(delegate(IntPtr window, int process)
                {
                    int errors = 0;
                    originalProcess = process;
                    List<CatalogApp> catalog = ReadCatalog();
                    originalKey = ApplicationCatalog.KeyForWindow(window);
                    string expected = "exe:" + Path.GetFileName(executable).ToLowerInvariant();
                    if (!String.Equals(expected, originalKey, StringComparison.OrdinalIgnoreCase))
                        throw new InvalidOperationException("The child HWND did not resolve to the test executable.");
                    errors += ReportPolicy(report, catalog.Any(a => a.Running && String.Equals(a.Key, originalKey,
                        StringComparison.OrdinalIgnoreCase)), "running catalog entry matches child HWND");
                    var elapsed = Stopwatch.StartNew();
                    bool stable = true;
                    for (int i = 0; i < 500; i++)
                        stable &= String.Equals(ApplicationCatalog.KeyForWindow(window), originalKey, StringComparison.OrdinalIgnoreCase);
                    elapsed.Stop();
                    errors += ReportPolicy(report, stable, "500 repeated HWND identity lookups in " + elapsed.ElapsedMilliseconds + " ms");

                    // This fixture begins with an empty allowlist, so switching to global scope cannot activate other apps.
                    controller.ScopeWindow = IntPtr.Zero;
                    errors += CheckPolicyKeys(report, window, process, false, "allowlist unknown");
                    var allow = new AppRule(originalKey, "Тестовый редактор", true);
                    SetTestRules(controller, true, allow);
                    errors += CheckPolicyKeys(report, window, process, true, "allowlist included");
                    serialized = XElement.Parse(CorrectionOptions.Write(CorrectionOptions.Current).ToString());

                    controller.ScopeWindow = window;
                    SetTestRules(controller, false, new AppRule(originalKey, "Тестовый редактор", false));
                    errors += CheckPolicyKeys(report, window, process, false, "denylist excluded");
                    return errors;
                }, executable);
                CorrectionOptions.Apply(CorrectionOptions.Read(serialized));
                controller.RefreshApplicationRules();
                controller.ScopeWindow = IntPtr.Zero;
                failed += WithTarget(delegate(IntPtr window, int process)
                {
                    bool identity = process != originalProcess &&
                        String.Equals(ApplicationCatalog.KeyForWindow(window), originalKey, StringComparison.OrdinalIgnoreCase);
                    int errors = ReportPolicy(report, identity, "new process resolves to the same saved application key");
                    return errors + CheckChild(report, window, process, ChangedSpace, Keys.Space, 0,
                        "restored allowlist corrects a freshly launched editor");
                }, executable);
                return failed;
            }
            finally
            {
                controller.ScopeWindow = form.Handle;
                controller.SetPauseHotKey(false);
                CorrectionOptions.MainWindow = initialWindow;
                CorrectionOptions.PreviewEditor = initialPreview;
                CorrectionOptions.Apply(initial);
                controller.RefreshApplicationRules();
                File.Delete(executable);
            }
        }
    }
}
