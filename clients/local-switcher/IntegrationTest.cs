using System;
using System.ComponentModel;
using System.Diagnostics;
using System.Drawing;
using System.IO;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Windows.Forms;

namespace LocalSwitcher
{
    internal static partial class IntegrationTest
    {
        [DllImport("user32")] static extern IntPtr GetFocus();
        [DllImport("user32")] static extern bool SetForegroundWindow(IntPtr window);
        [DllImport("kernel32")] static extern uint GetCurrentThreadId();
        [DllImport("user32")] static extern bool AttachThreadInput(uint first, uint second, bool attach);
        [DllImport("user32")] static extern bool BringWindowToTop(IntPtr handle);

        static void ActivateTestForm(Form form)
        {
            form.Activate();
            if (SetForegroundWindow(form.Handle) && InputNative.GetForegroundWindow() == form.Handle) return;
            uint unused, ownThread = GetCurrentThreadId();
            uint currentThread = InputNative.GetWindowThreadProcessId(InputNative.GetForegroundWindow(), out unused);
            if (currentThread == 0 || currentThread == ownThread || !AttachThreadInput(ownThread, currentThread, true)) return;
            try { BringWindowToTop(form.Handle); SetForegroundWindow(form.Handle); }
            finally { AttachThreadInput(ownThread, currentThread, false); }
        }

        static void FocusTestEditor(Form form, TextBoxBase edit)
        {
            ActivateTestForm(form);
            edit.Focus(); Pump(100);
            if (HasFocus(form, edit)) { Pump(200); if (HasFocus(form, edit)) return; }
            // Only when starting a fixture or returning to it after a child fixture.
            // UIA targets the test control's own verified HWND. No keyboard events are sent.
            IntPtr hwnd = edit.Handle;
            int done = 0;
            ThreadPool.QueueUserWorkItem(delegate {
                try
                {
                    var element = System.Windows.Automation.AutomationElement.FromHandle(hwnd);
                    if (element != null && element.Current.NativeWindowHandle == hwnd.ToInt32() &&
                        element.Current.ProcessId == Process.GetCurrentProcess().Id) element.SetFocus();
                }
                catch (InvalidOperationException) {}
                catch (COMException) {}
                finally { Interlocked.Exchange(ref done, 1); }
            });
            var elapsed = Stopwatch.StartNew();
            while ((Volatile.Read(ref done) == 0 || !HasFocus(form, edit)) && elapsed.ElapsedMilliseconds < 2200) Pump(20);
            RequireFocus(form, edit);
        }
        [DllImport("user32")] static extern IntPtr ActivateKeyboardLayout(IntPtr layout, uint flags);
        [DllImport("user32", SetLastError = true)]
        static extern uint SendInput(uint count, TestInput[] events, int size);

        [StructLayout(LayoutKind.Sequential)]
        struct TestKey
        {
            public ushort Key, Scan;
            public uint Flags, Time;
            public UIntPtr Extra;
        }

        [StructLayout(LayoutKind.Sequential)]
        struct TestMouse
        {
            public int X, Y;
            public uint Data, Flags, Time;
            public UIntPtr Extra;
        }

        [StructLayout(LayoutKind.Explicit)]
        struct TestUnion
        {
            [FieldOffset(0)] public TestKey Key;
            [FieldOffset(0)] public TestMouse Mouse;
        }

        [StructLayout(LayoutKind.Sequential)]
        struct TestInput
        {
            public uint Type;
            public TestUnion Data;
        }

        static TestInput Key(Keys key, bool release)
        {
            return new TestInput { Type = 1, Data = new TestUnion {
                Key = new TestKey { Key = (ushort)key, Flags = release ? 2u : 0u }
            }};
        }

        const uint GestureTag = 0x4C535431;

        // The controller hook is installed after this one and observes the marked gestures first.
        // Swallow only the test's own marked events before another switcher can change its settings.
        sealed class GestureFence : IDisposable
        {
            readonly InputNative.KeyboardCallback filter;
            readonly IntPtr hook;
            public int Blocked;
            public GestureFence()
            {
                filter = delegate(int code, IntPtr msg, IntPtr data)
                {
                    if (code >= 0)
                    {
                        var e = (InputNative.KeyboardEvent)Marshal.PtrToStructure(data, typeof(InputNative.KeyboardEvent));
                        if ((e.Flags & 0x10) != 0 && e.Extra.ToUInt64() == GestureTag)
                        { Blocked++; return new IntPtr(1); }
                    }
                    return InputNative.CallNextHookEx(IntPtr.Zero, code, msg, data);
                };
                hook = InputNative.SetWindowsHookEx(13, filter, InputNative.GetModuleHandle(null), 0);
                if (hook == IntPtr.Zero) throw new Win32Exception(Marshal.GetLastWin32Error());
            }
            public void Dispose() { InputNative.UnhookWindowsHookEx(hook); GC.KeepAlive(filter); }
        }

        static TestInput Gesture(Keys key, bool up)
        {
            TestInput input = Key(key, up);
            input.Data.Key.Extra = new UIntPtr(GestureTag);
            if (key == Keys.LShiftKey) input.Data.Key.Scan = 0x2A;
            if (key == Keys.RShiftKey) input.Data.Key.Scan = 0x36;
            return input;
        }

        static int TestGestures(StreamWriter report, GestureFence fence, InputController controller, Form form, TextBox field)
        {
            controller.SingleShift = controller.DoubleShift = controller.BothShift = true;
            int failed = 0, before = fence.Blocked;
            int wait = (int)InputNative.GetDoubleClickTime() + 100;
            TestInput left = Gesture(Keys.LShiftKey, false), up = Gesture(Keys.LShiftKey, true);
            Prepare(form, field, "", 0, 0, 0x409);
            Type(form, field, left, up);
            Pump(wait);
            if (!Verify(report, "Single Shift changes layout", form, field, "", 0x419)) failed++;
            Prepare(form, field, "x ", 2, 0, 0x409);
            var elapsed = Stopwatch.StartNew();
            Type(form, field, left, up);
            int budget = Math.Min(180, Math.Max(20, (int)InputNative.GetDoubleClickTime() / 2));
            while ((InputNative.GetKeyboardLayout(0).ToInt64() & 65535) != 0x419 && elapsed.ElapsedMilliseconds < budget) Pump(4);
            long firstLayoutMs = elapsed.ElapsedMilliseconds;
            bool early = (InputNative.GetKeyboardLayout(0).ToInt64() & 65535) == 0x419;
            Type(form, field, Key(Keys.G, false), Key(Keys.G, true));
            Pump(100);
            if (!Verify(report, "Single Shift followed by a letter before double-tap timeout", form, field, "x п", 0x419)) failed++;
            report.WriteLine((early ? "PASS" : "FAIL") + " Single Shift resolved in " + firstLayoutMs + " ms (budget " + budget + ")");
            if (!early) failed++;
            Prepare(form, field, "ghbdtn", 6, 0, 0x409);
            Type(form, field, left, up, left, up);
            Pump(wait);
            if (!Verify(report, "Double Shift corrects word once", form, field, "привет", 0x419)) failed++;
            Prepare(form, field, "", 0, 0, 0x419);
            Type(form, field, left, up, left, up);
            Pump(wait);
            if (!Verify(report, "Double Shift switches an empty field", form, field, "", 0x409)) failed++;
            Prepare(form, field, "SQL", 3, 0, 0x409);
            Type(form, field, left, up);
            Pump(Math.Min(130, Math.Max(20, (int)InputNative.GetDoubleClickTime() / 3)));
            Type(form, field, left, up);
            Pump(wait);
            if (!Verify(report, "Double Shift preserves a known acronym and its original layout", form, field, "SQL", 0x409)) failed++;
            Prepare(form, field, "x ghbdtn tail", 5, 0, 0x409);
            Type(form, field, left, up, left, up);
            Pump(wait);
            if (!Verify(report, "Double Shift fixes a whole word around the caret", form, field, "x привет tail", 0x419)) failed++;
            bool caretKept = field.SelectionStart == 5 && field.SelectionLength == 0;
            report.WriteLine((caretKept ? "PASS" : "FAIL") + " Double Shift preserves the caret within the converted word");
            if (!caretKept) failed++;
            Prepare(form, field, "x привtn  tail", 10, 0, 0x409);
            Type(form, field, left, up, left, up);
            Pump(wait);
            if (!Verify(report, "Double Shift fixes a mixed word before spaces", form, field, "x привет  tail", 0x419)) failed++;
            Prepare(form, field, "", 0, 0, 0x409);
            Type(form, field, left, Gesture(Keys.RShiftKey, false), Gesture(Keys.RShiftKey, true), up);
            Pump(wait);
            bool toggled = !controller.Automatic;
            report.WriteLine((toggled ? "PASS" : "FAIL") + " simultaneous Shift keys toggle automatic mode");
            if (!toggled) failed++;
            controller.Automatic = true;
            Type(form, field, left, Gesture(Keys.A, false), Gesture(Keys.A, true), up);
            Pump(wait);
            if (!Verify(report, "Shift with letter keeps layout", form, field, "", 0x409)) failed++;
            Type(form, field, left);
            Pump(480);
            Type(form, field, up);
            Pump(wait);
            if (!Verify(report, "long Shift keeps layout", form, field, "", 0x409)) failed++;
            controller.SingleShift = controller.DoubleShift = controller.BothShift = false;
            report.WriteLine("Marked test events intercepted after own controller: " + (fence.Blocked - before) + "/34");
            if (fence.Blocked - before != 34) failed++;
            return failed;
        }

        [DllImport("user32")] static extern uint MsgWaitForMultipleObjectsEx(uint count, IntPtr handles, uint delay, uint mask, uint flags);
        static void Pump(int milliseconds)
        {
            var elapsed = Stopwatch.StartNew();
            do
            {
                Application.DoEvents();
                MsgWaitForMultipleObjectsEx(0, IntPtr.Zero, 5, 0x04FF, 4);
            } while (elapsed.ElapsedMilliseconds < milliseconds);
        }

        static bool HasFocus(Form form, TextBoxBase field)
        {
            return !form.IsDisposed && !field.IsDisposed && InputNative.GetForegroundWindow() == form.Handle
                && GetFocus() == field.Handle;
        }

        static void RequireFocus(Form form, TextBoxBase field)
        {
            if (!HasFocus(form, field))
            {
                IntPtr foreground = InputNative.GetForegroundWindow();
                throw new InvalidOperationException("The test window lost focus. Input stopped. Foreground class " +
                    InputNative.ClassName(foreground) + ", expected HWND " + form.Handle + " / " + field.Handle +
                    ", current " + foreground + " / " + GetFocus() + ".");
            }
        }

        static void Type(Form form, TextBox field, params TestInput[] keys)
        {
            Type(form.Handle, field.Handle, keys);
        }

        static bool IsActiveField(IntPtr window, IntPtr field)
        {
            uint process;
            uint thread = InputNative.GetWindowThreadProcessId(window, out process);
            var info = new InputNative.GuiThreadInfo { Size = Marshal.SizeOf(typeof(InputNative.GuiThreadInfo)) };
            return thread != 0 && InputNative.GetForegroundWindow() == window
                && InputNative.GetGUIThreadInfo(thread, ref info) && info.Focus == field;
        }

        static void Type(IntPtr window, IntPtr field, params TestInput[] keys)
        {
            foreach (Keys modifier in new[] { Keys.ControlKey, Keys.Menu, Keys.ShiftKey, Keys.LWin, Keys.RWin })
                if (InputNative.GetAsyncKeyState((int)modifier) < 0)
                    throw new InvalidOperationException("A keyboard modifier is held. Input stopped.");
            // Send a complete chord in one array so modifier release cannot be interleaved with other input.
            if (!IsActiveField(window, field))
                throw new InvalidOperationException("The test field lost focus. Input stopped.");
            if (SendInput((uint)keys.Length, keys, Marshal.SizeOf(typeof(TestInput))) != keys.Length)
                throw new Win32Exception(Marshal.GetLastWin32Error(), "SendInput did not deliver the complete chord.");
        }

        static void Space(Form form, TextBox field)
        {
            Type(form, field, Key(Keys.Space, false), Key(Keys.Space, true));
        }

        static void HotKey(Form form, TextBox field)
        {
            Type(form, field, Key(Keys.ControlKey, false), Key(Keys.F12, false),
                 Key(Keys.F12, true), Key(Keys.ControlKey, true));
        }

        static void Prepare(Form form, TextBoxBase field, string text, int start, int count, int locale)
        {
            if (!field.Focus()) throw new InvalidOperationException("Cannot focus the test field.");
            RequireFocus(form, field);
            foreach (InputLanguage language in InputLanguage.InstalledInputLanguages)
                if ((language.Handle.ToInt64() & 65535) == locale)
                {
                    ActivateKeyboardLayout(language.Handle, 0);
                    break;
                }
            Pump(30);
            RequireFocus(form, field);
            if (Language() != locale)
                throw new InvalidOperationException("The required installed keyboard layout is unavailable: " + locale);
            field.Text = text;
            field.Select(start, count);
        }

        static int Language() { return (int)(InputNative.GetKeyboardLayout(0).ToInt64() & 65535); }

        const int PrepareMessage = 0x8051, ResultMessage = 0x8052, KeysMessage = 0x8053;
        const int UnchangedSpace = 1, ChangedSpace = 2, ChangedSelection = 3, ChangedRich = 4,
                  UnchangedWord = 5, ChangedWord = 6, ChangedUnwrappedRich = 7;
        static readonly string Prefix = new string('x', 400) + " ";

        sealed class TargetForm : Form, IMessageFilter
        {
            readonly TextBox edit = new TextBox { Multiline = true, Dock = DockStyle.Top };
            readonly RichTextBox rich = new RichTextBox { Dock = DockStyle.Fill };
            readonly System.Windows.Forms.Timer stop = new System.Windows.Forms.Timer { Interval = 90000 };
            IntPtr initialLayout;
            TextBoxBase current;
            string expected;
            int expectedLocale;
            int seenKeys;

            public TargetForm(string nonce)
            {
                Text = "LocalSwitcher · " + nonce;
                Size = new Size(480, 210);
                StartPosition = FormStartPosition.CenterScreen;
                Controls.Add(rich);
                Controls.Add(edit);
                Shown += delegate {
                    ActivateTestForm(this);
                    edit.Focus();
                    initialLayout = InputNative.GetKeyboardLayout(0);
                    Application.AddMessageFilter(this);
                    stop.Start();
                };
                stop.Tick += delegate { Close(); };
            }

            public bool PreFilterMessage(ref Message m)
            {
                if (current == null || m.HWnd != current.Handle || (m.Msg != 0x100 && m.Msg != 0x101)) return false;
                int key = m.WParam.ToInt32();
                if (key == (int)Keys.F12 || key == (int)Keys.Pause)
                {
                    int bit = key == (int)Keys.F12 ? 1 : 4;
                    seenKeys |= m.Msg == 0x100 ? bit : bit << 1;
                }
                return false;
            }

            protected override void WndProc(ref Message m)
            {
                if (m.Msg == PrepareMessage)
                {
                    int test = m.WParam.ToInt32();
                    if (test < UnchangedSpace || test > ChangedUnwrappedRich) return;
                    bool longLine = test == ChangedRich || test == ChangedUnwrappedRich;
                    if (longLine) rich.WordWrap = test == ChangedRich;
                    current = longLine ? (TextBoxBase)rich : edit;
                    string start = test == ChangedSelection ? "A ghbdtn B" : longLine ? Prefix + "ghbdtn" : "ghbdtn";
                    switch (test)
                    {
                        case UnchangedSpace: expected = "ghbdtn "; break;
                        case ChangedSpace: expected = "привет "; break;
                        case ChangedSelection: expected = "A привет B"; break;
                        case ChangedRich:
                        case ChangedUnwrappedRich: expected = Prefix + "привет "; break;
                        case UnchangedWord: expected = "ghbdtn"; break;
                        default: expected = "привет"; break;
                    }
                    expectedLocale = (test == UnchangedSpace || test == UnchangedWord) ? 0x409 : 0x419;
                    try {
                        Prepare(this, current, start, test == ChangedSelection ? 2 : start.Length, test == ChangedSelection ? 6 : 0, 0x409);
                        seenKeys = 0;
                        m.Result = current.Handle;
                    } catch (InvalidOperationException) { m.Result = IntPtr.Zero; }
                    return;
                }
                if (m.Msg == KeysMessage) { m.Result = new IntPtr(seenKeys); return; }
                if (m.Msg == ResultMessage)
                {
                    m.Result = new IntPtr((current != null && current.Text == expected ? 1 : 0) |
                        (Language() == expectedLocale ? 2 : 0) | (Language() << 8));
                    return;
                }
                base.WndProc(ref m);
            }

            protected override void OnFormClosed(FormClosedEventArgs e)
            {
                stop.Dispose();
                Application.RemoveMessageFilter(this);
                if (initialLayout != IntPtr.Zero) ActivateKeyboardLayout(initialLayout, 0);
                base.OnFormClosed(e);
            }
        }

        public static int RunTarget(string nonce)
        {
            Guid id;
            if (!Guid.TryParseExact(nonce, "N", out id)) return 2;
            using (var form = new TargetForm(nonce)) Application.Run(form);
            return 0;
        }

        [DllImport("user32", CharSet = CharSet.Unicode, SetLastError = true)]
        static extern IntPtr SendMessageTimeout(IntPtr window, int message, IntPtr wparam, IntPtr lparam,
                                                uint flags, uint timeout, out IntPtr result);

        static IntPtr Query(IntPtr window, int message, int value)
        {
            IntPtr result;
            if (SendMessageTimeout(window, message, new IntPtr(value), IntPtr.Zero, 2, 2000, out result) == IntPtr.Zero)
                throw new Win32Exception(Marshal.GetLastWin32Error(), "The test editor did not respond.");
            return result;
        }

        static int WithTarget(Func<IntPtr, int, int> check, string executable = null)
        {
            string nonce = Guid.NewGuid().ToString("N");
            using (var child = Process.Start(new ProcessStartInfo(executable ?? Application.ExecutablePath, "--test-target " + nonce)
                                               { UseShellExecute = false }))
            {
                IntPtr window = IntPtr.Zero;
                try
                {
                    var elapsed = Stopwatch.StartNew();
                    while (elapsed.ElapsedMilliseconds < 7000 && !child.HasExited)
                    {
                        Pump(30);
                        child.Refresh();
                        if (child.MainWindowTitle == "LocalSwitcher · " + nonce && child.MainWindowHandle != IntPtr.Zero)
                        { window = child.MainWindowHandle; break; }
                    }
                    uint windowProcess;
                    if (window == IntPtr.Zero || InputNative.GetWindowThreadProcessId(window, out windowProcess) == 0
                        || windowProcess != (uint)child.Id)
                        throw new InvalidOperationException("Could not identify the child test editor.");
                    return check(window, child.Id);
                }
                finally
                {
                    if (window != IntPtr.Zero) InputNative.PostMessage(window, 0x0010, IntPtr.Zero, IntPtr.Zero);
                    if (!child.WaitForExit(2000)) child.Kill();
                }
            }
        }

        static int CrossProcess(StreamWriter report, InputController controller)
        {
            return WithTarget(delegate(IntPtr window, int process)
            {
                controller.ScopeWindow = window;
                controller.Automatic = false;
                if (CheckChild(report, window, process, UnchangedSpace, Keys.Space, 0, "EDIT control (disabled)") != 0)
                    throw new InvalidOperationException("The cross-process control was not clean.");
                controller.Automatic = true;
                int failed = CheckChild(report, window, process, ChangedSpace, Keys.Space, 0, "EDIT Space");
                failed += CheckChild(report, window, process, ChangedSelection, Keys.F12, 0, "EDIT Ctrl+F12 selection");
                failed += CheckChild(report, window, process, ChangedRich, Keys.Space, 0, "RichTextBox Space on wrapped long line");
                return failed + CheckChild(report, window, process, ChangedUnwrappedRich, Keys.Space, 0,
                    "RichTextBox Space on unwrapped long line through UI Automation");
            });
        }

        static int CheckChild(StreamWriter report, IntPtr window, int process, int scenario, Keys key, int expectedKeys, string name)
        {
            IntPtr field = Query(window, PrepareMessage, scenario);
            uint owner;
            if (field == IntPtr.Zero || InputNative.GetWindowThreadProcessId(field, out owner) == 0 || owner != (uint)process)
                throw new InvalidOperationException("Cannot focus the separate test editor.");
            if (key == Keys.F12)
                Type(window, field, Key(Keys.ControlKey, false), Key(key, false), Key(key, true), Key(Keys.ControlKey, true));
            else Type(window, field, Key(key, false), Key(key, true));
            var elapsed = Stopwatch.StartNew();
            int result = 0, keys = 0;
            int timeout = scenario == ChangedUnwrappedRich ? 5000 : 2200;
            do
            {
                Pump(30);
                if (!IsActiveField(window, field)) throw new InvalidOperationException("Child editor lost focus.");
                result = Query(window, ResultMessage, 0).ToInt32();
                keys = Query(window, KeysMessage, 0).ToInt32();
            } while ((elapsed.ElapsedMilliseconds < 350 || (result & 3) != 3 || keys != expectedKeys) &&
                     elapsed.ElapsedMilliseconds < timeout);
            bool ok = (result & 3) == 3 && keys == expectedKeys;
            report.WriteLine("{0} separate process {1} (text {2}, HKL {3:X4}, received key events {4}/{5})",
                ok ? "PASS" : "FAIL", name, (result & 1) != 0 ? "matched" : "mismatch", result >> 8, keys, expectedKeys);
            return ok ? 0 : 1;
        }

        static bool Verify(StreamWriter report, string name, Form form, TextBox field, string expected, int locale)
        {
            var elapsed = Stopwatch.StartNew();
            while (elapsed.ElapsedMilliseconds < 1500)
            {
                Pump(20);
                RequireFocus(form, field);
                if (elapsed.ElapsedMilliseconds >= 350 && field.Text == expected && Language() == locale) break;
            }
            bool ok = field.Text == expected && Language() == locale;
            // Report lengths only: a concurrently typed character could belong to the user.
            report.WriteLine("{0} {1} (length {2}/{3}, HKL {4:X4}/{5:X4})",
                ok ? "PASS" : "FAIL", name, field.TextLength, expected.Length, Language(), locale);
            return ok;
        }

        internal static int Run(string reportPath)
        {
            const int english = 0x409, russian = 0x419;
            using (var report = new StreamWriter(reportPath, false, new UTF8Encoding(true)))
            using (var form = new Form { Text = "LocalSwitcher · проверка ввода", Size = new Size(480, 210),
                StartPosition = FormStartPosition.CenterScreen })
            using (var edit = new TextBox { Multiline = true, Dock = DockStyle.Fill })
            using (var password = new TextBox { UseSystemPasswordChar = true, Dock = DockStyle.Bottom })
            {
                report.AutoFlush = true;
                Process[] original = Process.GetProcessesByName("CarambaSwitcherPro");
                try { report.WriteLine("Original Caramba processes at test start: " + original.Length); }
                finally { foreach (Process item in original) item.Dispose(); }
                form.Controls.Add(edit);
                form.Controls.Add(password);
                form.Show();
                FocusTestEditor(form, edit);
                Pump(120);
                RequireFocus(form, edit);
                IntPtr initialLayout = InputNative.GetKeyboardLayout(0);
                int failures = 0;
                try
                {
                    using (var fence = new GestureFence())
                    using (var controller = new InputController())
                    {
                        // Verify the original layout-only contract separately from the writing preferences.
                        controller.PhoneTyping = false;
                        controller.ScopeWindow = form.Handle;
                        controller.Automatic = false;
                        Prepare(form, edit, "ghbdtn", 6, 0, english);
                        Space(form, edit);
                        if (!Verify(report, "automatic disabled (control)", form, edit, "ghbdtn ", english))
                            throw new InvalidOperationException("Control case changed. Another input handler may be active.");

                        controller.Automatic = true;
                        Prepare(form, edit, "ghbdtn", 6, 0, english);
                        Space(form, edit);
                        if (!Verify(report, "Space EN to RU", form, edit, "привет ", russian)) failures++;
                        Prepare(form, edit, "руддщ", 5, 0, russian);
                        Space(form, edit);
                        if (!Verify(report, "Space RU to EN", form, edit, "hello ", english)) failures++;
                        Prepare(form, edit, "сегодян", 7, 0, russian);
                        Space(form, edit);
                        if (!Verify(report, "Space corrects a typo", form, edit, "сегодня ", russian)) failures++;

                        Prepare(form, edit, "ghbdtn", 6, 0, english);
                        HotKey(form, edit);
                        if (!Verify(report, "Ctrl+F12 last word", form, edit, "привет", russian)) failures++;
                        Prepare(form, edit, "A ghbdtn B", 2, 6, english);
                        HotKey(form, edit);
                        if (!Verify(report, "Ctrl+F12 selection", form, edit, "A привет B", russian)) failures++;

                        Prepare(form, password, "ghbdtn", 6, 0, english);
                        Space(form, password);
                        if (!Verify(report, "password field ignores auto", form, password, "ghbdtn ", english)) failures++;
                        HotKey(form, password);
                        if (!Verify(report, "password field ignores hotkey", form, password, "ghbdtn ", english)) failures++;
                        failures += CheckNativePasswords(report, form, password, edit, controller);
                        failures += TestGestures(report, fence, controller, form, edit);
                        failures += CheckAppRules(report, form, edit, controller);
                        failures += CrossProcess(report, controller);
                        FocusTestEditor(form, edit);
                        Pump(120);
                        failures += CheckPhoneInput(report, form, edit, controller);
                    }
                }
                finally
                {
                    ActivateKeyboardLayout(initialLayout, 0);
                    form.Close();
                }
                report.WriteLine("Failures: " + failures);
                return failures == 0 ? 0 : 1;
            }
        }
    }
}
