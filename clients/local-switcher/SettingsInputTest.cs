using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Runtime.InteropServices;
using System.Windows.Automation;
using System.Windows.Automation.Text;
using System.Windows.Forms;

namespace LocalSwitcher
{
    internal static partial class IntegrationTest
    {
        // Opt-in check for the installed-apps search field, on an already-open Windows Settings page.
        // The active switcher must be closed first so exactly one controller sees the test gestures.
        const string SettingsSearchId = "SystemSettings_StorageSense_AppSizesListFilter_DisplayStringValue";
        [DllImport("user32")] static extern bool IsIconic(IntPtr hwnd);
        [DllImport("user32")] static extern bool ShowWindowAsync(IntPtr hwnd, int how);

        static bool ActivateSettings(IntPtr window)
        {
            if (IsIconic(window)) { ShowWindowAsync(window, 9); Pump(100); }
            if (InputNative.GetForegroundWindow() == window) return true;
            SetForegroundWindow(window); Pump(80);
            if (InputNative.GetForegroundWindow() == window) return true;
            uint owner, own = GetCurrentThreadId();
            uint fg = InputNative.GetWindowThreadProcessId(InputNative.GetForegroundWindow(), out owner);
            if (fg != 0 && fg != own && AttachThreadInput(own, fg, true))
            {
                try { BringWindowToTop(window); SetForegroundWindow(window); }
                finally { AttachThreadInput(own, fg, false); }
                Pump(100);
            }
            return InputNative.GetForegroundWindow() == window;
        }

        sealed class SettingsField
        {
            public IntPtr Window, Focus;
            public uint Thread;
            public AutomationElement Element;
            public TextPattern Text;
            public ValuePattern Value;

            public static SettingsField Find()
            {
                var ids = new HashSet<int>();
                foreach (Process p in Process.GetProcessesByName("SystemSettings")) using (p) ids.Add(p.Id);
                var fields = new AndCondition(new PropertyCondition(AutomationElement.AutomationIdProperty, SettingsSearchId),
                                              new PropertyCondition(AutomationElement.ControlTypeProperty, ControlType.Edit));
                foreach (AutomationElement root in AutomationElement.RootElement.FindAll(TreeScope.Children,
                         new PropertyCondition(AutomationElement.ControlTypeProperty, ControlType.Window)))
                {
                    if (root.Current.ClassName != "ApplicationFrameWindow" && !ids.Contains(root.Current.ProcessId)) continue;
                    AutomationElement e = root.FindFirst(TreeScope.Descendants, fields);
                    if (e == null || !ids.Contains(e.Current.ProcessId) || !e.Current.IsEnabled || e.Current.IsPassword) continue;
                    object text, value;
                    if (!e.TryGetCurrentPattern(TextPattern.Pattern, out text) ||
                        !e.TryGetCurrentPattern(ValuePattern.Pattern, out value) || ((ValuePattern)value).Current.IsReadOnly) continue;
                    if (!ActivateSettings(new IntPtr(root.Current.NativeWindowHandle))) continue;
                    e.SetFocus();
                    Pump(100);
                    var result = new SettingsField { Window = new IntPtr(root.Current.NativeWindowHandle), Element = e,
                        Text = (TextPattern)text, Value = (ValuePattern)value };
                    uint pid;
                    uint thread = InputNative.GetWindowThreadProcessId(result.Window, out pid);
                    var gui = new InputNative.GuiThreadInfo { Size = Marshal.SizeOf(typeof(InputNative.GuiThreadInfo)) };
                    if (thread == 0 || !InputNative.GetGUIThreadInfo(thread, ref gui)) continue;
                    result.Focus = gui.Focus;
                    result.Thread = InputNative.GetWindowThreadProcessId(gui.Focus, out pid);
                    if (pid != (uint)e.Current.ProcessId) continue;
                    result.Check();
                    return result;
                }
                throw new InvalidOperationException("Open the installed-apps page in Windows Settings before running this test.");
            }

            public void Check()
            {
                if (!IsActiveField(Window, Focus) || !Element.Current.HasKeyboardFocus || Element.Current.IsPassword ||
                    !Element.Current.IsEnabled || Value.Current.IsReadOnly ||
                    !Automation.Compare(Element, AutomationElement.FocusedElement))
                    throw new InvalidOperationException("The installed-apps search no longer owns keyboard focus. Input stopped.");
            }

            public void Select(int start, int end)
            {
                Check();
                var r = Text.DocumentRange.Clone();
                r.MoveEndpointByRange(TextPatternRangeEndpoint.End, r, TextPatternRangeEndpoint.Start);
                r.MoveEndpointByUnit(TextPatternRangeEndpoint.End, TextUnit.Character, end);
                r.MoveEndpointByUnit(TextPatternRangeEndpoint.Start, TextUnit.Character, start);
                r.Select();
            }

            public int Offset(TextPatternRange range, TextPatternRangeEndpoint endpoint)
            {
                var prefix = Text.DocumentRange.Clone();
                prefix.MoveEndpointByRange(TextPatternRangeEndpoint.End, range, endpoint);
                return prefix.GetText(-1).Length;
            }

            public int Language { get { return (int)(InputNative.GetKeyboardLayout(Thread).ToInt64() & 65535); } }
            public void Prepare(string text, int caret, bool russian)
            {
                Check();
                InputNative.RequestLayout(Focus, russian);
                for (int i = 0; i < 50 && Language != (russian ? 0x419 : 0x409); i++) Pump(20);
                if (Language != (russian ? 0x419 : 0x409)) throw new InvalidOperationException("Cannot set the test keyboard layout.");
                Check(); Value.SetValue(text); Pump(60); Select(caret, caret); Check();
                if (Value.Current.Value != text) throw new InvalidOperationException("Could not prepare the test field.");
            }

            public void Press(params TestInput[] events)
            {
                Check();
                Type(Window, Focus, events);
            }

            public void TypeWord(string expected, params Keys[] keys)
            {
                var sequence = new List<TestInput>();
                for (int i = 0; i < keys.Length; i++)
                {
                    bool shift = (i == 0 && Char.IsUpper(expected[0])) != Control.IsKeyLocked(Keys.CapsLock);
                    if (shift) sequence.Add(Key(Keys.LShiftKey, false));
                    sequence.Add(Key(keys[i], false)); sequence.Add(Key(keys[i], true));
                    if (shift) sequence.Add(Key(Keys.LShiftKey, true));
                }
                Press(sequence.ToArray());
                // The live switcher may already have converted this word. Each caller checks
                // both the resulting value and the keyboard layout after the physical input.
            }
        }

        static int SettingsCheck(StreamWriter report, SettingsField s, string name, string expected, int language)
        {
            var elapsed = Stopwatch.StartNew();
            bool text, layout;
            do
            {
                Pump(30); s.Check();
                text = s.Value.Current.Value == expected;
                layout = s.Language == language;
            } while ((!text || !layout || elapsed.ElapsedMilliseconds < 550) && elapsed.ElapsedMilliseconds < 3500);
            report.WriteLine("{0} {1} (text {2}, input thread HKL {3:X4}/{4:X4})",
                text && layout ? "PASS" : "FAIL", name, text ? "matched" : "mismatch", s.Language, language);
            return text && layout ? 0 : 1;
        }

        internal static int RunSettingsInput(string reportPath)
        {
            using (var report = new StreamWriter(reportPath, false))
            {
                report.AutoFlush = true;
                var f = SettingsField.Find();
                string original = f.Value.Current.Value;
                var originalRanges = f.Text.GetSelection();
                if (originalRanges.Length != 1) throw new InvalidOperationException("Could not save the selection.");
                int start = f.Offset(originalRanges[0], TextPatternRangeEndpoint.Start);
                int end = f.Offset(originalRanges[0], TextPatternRangeEndpoint.End);
                IntPtr initialLayout = InputNative.GetKeyboardLayout(f.Thread);
                int failures = 0;
                try
                {
                    using (var controller = new InputController())
                    {
                        controller.ScopeWindow = f.Window;
                        controller.Automatic = controller.SingleShift = controller.DoubleShift = true;
                        f.Prepare("", 0, false);
                        f.TypeWord("ghbdtn", Keys.G, Keys.H, Keys.B, Keys.D, Keys.T, Keys.N);
                        failures += SettingsCheck(report, f, "auto EN to RU before Space in Settings", "привет", 0x419);
                        f.Press(Key(Keys.ControlKey, false), Key(Keys.Menu, false), Key(Keys.Back, false),
                                Key(Keys.Back, true), Key(Keys.Menu, true), Key(Keys.ControlKey, true));
                        failures += SettingsCheck(report, f, "undo live correction restores typed word and original layout", "ghbdtn", 0x409);
                        f.Press(Key(Keys.Space, false), Key(Keys.Space, true));
                        failures += SettingsCheck(report, f, "explicitly undone live correction stays undone at boundary", "ghbdtn ", 0x409);
                        f.Prepare("ghbdtn", 6, false);
                        f.Press(Key(Keys.Space, false), Key(Keys.Space, true));
                        failures += SettingsCheck(report, f, "auto EN to RU on Space in Settings", "привет ", 0x419);
                        f.Press(Key(Keys.ControlKey, false), Key(Keys.Menu, false), Key(Keys.Back, false),
                                Key(Keys.Back, true), Key(Keys.Menu, true), Key(Keys.ControlKey, true));
                        failures += SettingsCheck(report, f, "undo restores typed word and original layout", "ghbdtn ", 0x409);
                        f.Prepare("", 0, true);
                        f.TypeWord("руддщ", Keys.H, Keys.E, Keys.L, Keys.L, Keys.O);
                        f.Press(Key(Keys.Space, false), Key(Keys.Space, true));
                        failures += SettingsCheck(report, f, "auto RU to EN in Settings", "hello ", 0x409);
                        f.Prepare("", 0, true);
                        f.TypeWord("Сфкфьиф", Keys.C, Keys.A, Keys.R, Keys.A, Keys.M, Keys.B, Keys.A);
                        f.Press(Key(Keys.Space, false), Key(Keys.Space, true));
                        failures += SettingsCheck(report, f, "physical Caramba search in Settings", "Caramba ", 0x409);
                        f.Prepare("сегодян", 7, true);
                        controller.Automatic = false;
                        f.Press(Key(Keys.Space, false), Key(Keys.Space, true), Key(Keys.Space, false), Key(Keys.Space, true));
                        Pump(500); f.Check();
                        // Compare with the field's own behavior (Windows can apply its own double-space rule).
                        string systemOnly = f.Value.Current.Value;
                        if (!systemOnly.StartsWith("сегод", StringComparison.Ordinal)) throw new InvalidOperationException("Unexpected system control text.");
                        controller.Automatic = true;
                        f.Prepare("сегодян", 7, true);
                        f.Press(Key(Keys.Space, false), Key(Keys.Space, true), Key(Keys.Space, false), Key(Keys.Space, true));
                        failures += SettingsCheck(report, f, "search preserves Windows behavior for spelling, case and double space", systemOnly, 0x419);
                        report.WriteLine("System control preserved literal spaces: " + (systemOnly == "сегодян  "));
                        f.Prepare("ghbdtn tail", 6, false);
                        f.Press(Key(Keys.LShiftKey, false), Key(Keys.LShiftKey, true));
                        failures += SettingsCheck(report, f, "single Shift in Settings", "ghbdtn tail", 0x419);
                        f.Prepare("ghbdtn tail", 6, false);
                        f.Press(Key(Keys.LShiftKey, false), Key(Keys.LShiftKey, true),
                                Key(Keys.LShiftKey, false), Key(Keys.LShiftKey, true));
                        failures += SettingsCheck(report, f, "double Shift preserves text after caret", "привет tail", 0x419);
                    }
                }
                finally
                {
                    // SetValue and Select target the saved control directly. Do not send keyboard events during restoration.
                    f.Value.SetValue(original);
                    if (IsActiveField(f.Window, f.Focus)) f.Select(start, end);
                    InputNative.PostMessage(f.Focus, 0x0050, IntPtr.Zero, initialLayout);
                    Pump(150);
                    if (f.Value.Current.Value != original || InputNative.GetKeyboardLayout(f.Thread) != initialLayout)
                        throw new InvalidOperationException("Could not restore the original query or input layout.");
                    report.WriteLine("Restored initial search text and keyboard layout.");
                }
                report.WriteLine("Failures: " + failures);
                return failures == 0 ? 0 : 1;
            }
        }
    }
}
