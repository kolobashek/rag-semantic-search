using System;
using System.IO;
using System.Reflection;
using System.Threading;
using System.Windows.Forms;

[assembly: AssemblyTitle("LocalSwitcher")]
[assembly: AssemblyProduct("LocalSwitcher")]
[assembly: AssemblyDescription("Переключатель русской и английской раскладки")]

namespace LocalSwitcher
{
    internal static class Program
    {
        const string InstanceName = @"Local\LocalSwitcher.Main.1";
        const string ExitName = @"Local\LocalSwitcher.Exit.1";
        const string ExitRefusedName = @"Local\LocalSwitcher.ExitRefused.1";

        static int RequestExit()
        {
            Mutex instance;
            if (!Mutex.TryOpenExisting(InstanceName, out instance)) return 0;
            using (instance)
            {
                try
                {
                    if (!instance.WaitOne(0))
                    {
                        using (var refused = new EventWaitHandle(false, EventResetMode.ManualReset, ExitRefusedName))
                        using (var exit = new EventWaitHandle(false, EventResetMode.AutoReset, ExitName))
                        {
                            exit.Set();
                            int result = WaitHandle.WaitAny(new WaitHandle[] { instance, refused }, 5000);
                            if (result == WaitHandle.WaitTimeout) return 4;
                            if (result == 1) return 3;
                        }
                    }
                }
                catch (AbandonedMutexException) { /* The old instance already exited. */ }
                instance.ReleaseMutex();
                return 0;
            }
        }

        [STAThread]
        static int Main(string[] args)
        {
            bool startInTray = args.Length == 1 && args[0] == "--tray";
            bool test = args.Length > 0 && !startInTray;
            try
            {
                if (args.Length == 1 && args[0] == "--exit") return RequestExit();
                Application.EnableVisualStyles();
                Application.SetCompatibleTextRenderingDefault(false);
                LayoutEngine.WarmUp();
                SpellingDictionary.WarmUp();
                if (args.Length == 1 && args[0] == "--self-test")
                {
                    EngineTests.Run();
                    QuickWord.SelfTest();
                    TypingRulesTests.Run();
                    InputController.TestManualWordPlan();
                    IntegrationTest.TestPolicyXml();
                    bool switchLanguage;
                    if (CorrectionOptions.AutomaticReplacement("сегодян", false, 0, out switchLanguage) != "сегодня" || switchLanguage
                        || CorrectionOptions.AutomaticReplacement("Съемка", false, 0, out switchLanguage) != "Съёмка" || switchLanguage
                        || CorrectionOptions.AutomaticReplacement("hello", true, 0, out switchLanguage) != null)
                        throw new Exception("Самопроверка исправления опечаток и буквы ё.");
                    return 0;
                }
                if (args.Length == 2 && args[0] == "--integration-test")
                    return IntegrationTest.Run(args[1]);
                if (args.Length == 2 && args[0] == "--settings-input-test")
                    return IntegrationTest.RunSettingsInput(args[1]);
                if (args.Length == 2 && args[0] == "--test-target")
                    return IntegrationTest.RunTarget(args[1]);
                if (test) return 2;
                using (var single = new Mutex(false, InstanceName))
                using (var show = new EventWaitHandle(false, EventResetMode.AutoReset, @"Local\LocalSwitcher.Show.1"))
                using (var exit = new EventWaitHandle(false, EventResetMode.AutoReset, ExitName))
                {
                    bool acquired;
                    try { acquired = single.WaitOne(0); } catch (AbandonedMutexException) { acquired = true; }
                    if (!acquired)
                    {
                        if (!startInTray) show.Set();
                        return 0;
                    }
                    try
                    {
                        string settingsError = null;
                        try { CorrectionOptions.Load(); }
                        catch (Exception ex) { settingsError = "Не удалось прочитать настройки. " + ex.Message; }
                        using (var form = new SwitcherWindow(settingsError))
                        {
                            IntPtr handle = form.Handle;
                            RegisteredWaitHandle handler = ThreadPool.RegisterWaitForSingleObject(show, delegate
                            {
                                try { form.BeginInvoke(new Action(form.OpenWindow)); } catch (InvalidOperationException) {}
                            }, null, -1, false);
                            RegisteredWaitHandle exitHandler = ThreadPool.RegisterWaitForSingleObject(exit, delegate
                            {
                                try
                                {
                                    form.BeginInvoke(new Action(delegate
                                    {
                                        // Ignore a delayed request if the caller has timed out.
                                        EventWaitHandle refused;
                                        if (!EventWaitHandle.TryOpenExisting(ExitRefusedName, out refused)) return;
                                        using (refused) { if (!form.TryExternalExit()) refused.Set(); }
                                    }));
                                }
                                catch (InvalidOperationException) {}
                            }, null, -1, false);
                            try
                            {
                                if (startInTray && settingsError == null)
                                {
                                    // Run(form) would display the window at login. The tray
                                    // and input controller are already active at this point.
                                    form.FormClosed += delegate { Application.ExitThread(); };
                                    Application.Run();
                                }
                                else Application.Run(form);
                            }
                            finally { exitHandler.Unregister(null); handler.Unregister(null); }
                        }
                    }
                    finally { single.ReleaseMutex(); }
                }
                return 0;
            }
            catch (Exception ex)
            {
                if (test)
                {
                    if (args.Length == 2 && (args[0] == "--integration-test" || args[0] == "--settings-input-test"))
                        File.AppendAllText(args[1], ex.ToString());
                    Console.Error.WriteLine(ex);
                }
                else MessageBox.Show(ex.Message, "Переключатель раскладки", MessageBoxButtons.OK, MessageBoxIcon.Error);
                return 1;
            }
        }
    }
}
