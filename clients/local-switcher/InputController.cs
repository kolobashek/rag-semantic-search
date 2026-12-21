using System;
using System.ComponentModel;
using System.Runtime.InteropServices;
using System.Threading;
using System.Windows.Automation;
using System.Windows.Automation.Text;
using System.Windows.Forms;

namespace LocalSwitcher
{
    public sealed partial class InputController : NativeWindow, IDisposable
    {
        private const int ManualId = 51, PauseId = 52, HotKeyMessage = 0x0312, GestureMessage = 0x800B;
        private const int MaxWord = 128, MaxSelection = 2048;
        private readonly InputNative.KeyboardCallback keyboardCallback;
        private readonly System.Windows.Forms.Timer timer = new System.Windows.Forms.Timer();
        private readonly System.Windows.Forms.Timer shiftTimer = new System.Windows.Forms.Timer();
        private IntPtr hook, scopeWindow;
        private volatile bool disposed, suspended, automatic = true;
        private bool pauseEnabled, manualRegistered, pauseRegistered, hookShortcuts;
        private bool swallowF12, swallowPause, manualPending, shiftCancelled, shiftChord;
        private int pressedShifts, firstTapAt, gesture;
        private uint shiftDownAt;
        private Target shiftTarget, firstTap, gestureTarget;
        private Target pending;
        private int pendingAt;
        private int inputRevision, workerBusy;

        private sealed class Target
        {
            public IntPtr Window, Focus;
            public uint Process, Thread;
            public int? InputRevision;
            public bool IsUndo, LetterInput, TwoSpaces, LayoutOnly;
            public int EndPosition = -1, BurstLength;
            public ulong BurstSpaces;
            public bool NoLiveLayout, ToggleIfEmpty, BrowserSearchBar;
            public bool ModelInput, SpaceAfterModel, PreserveLayout;
            public ComposerWord MaxWordMatch;
            public bool FastBurst, WriteAttempted;
            public IntPtr SourceLayout;
            public IntPtr ShiftStartLayout;
            public volatile bool CancelFirstShift;
            public volatile bool SingleLayoutPosted;
            public Target FirstOfDoubleShift;
            public AutomationElement AutomationField, NativeField, FirstShiftField;
            public TextPatternRange UndoAnchor;
            public bool UndoAtStart;

            public static Target Find()
            {
                IntPtr window = InputNative.GetForegroundWindow();
                IntPtr focus;
                uint process, thread;
                if (!InputNative.TryGetFocusedInput(window, out focus, out thread, out process)) return null;
                return new Target { Window = window, Focus = focus, Process = process, Thread = thread };
            }

            public bool IsCurrent()
            {
                Target now = Find();
                return now != null && Window == now.Window && Focus == now.Focus && Process == now.Process && Thread == now.Thread;
            }

            public bool ReadyForRead(bool auto)
            {
                Target now = Find();
                if (now == null || Window != now.Window || Process != now.Process || Thread != now.Thread) return false;
                if (Focus == now.Focus) return true;
                // Before binding to a field, Chromium can move native focus between its frame
                // and renderer as the very first character reaches an empty editor. No text
                // has been read yet. CorrectAccessible must still identify the focused UIA edit,
                // verify protection and bind every later read and write to that exact element.
                bool boundShift = !auto && ToggleIfEmpty && AutomationField != null;
                if ((!auto && !boundShift) || IsUndo || (AutomationField != null && !boundShift) ||
                    !IsChromiumFrame(Window)) return false;
                IntPtr child = Focus == Window ? now.Focus : now.Focus == Window ? Focus : IntPtr.Zero;
                if (child == IntPtr.Zero || InputNative.ClassName(child) != "Chrome_RenderWidgetHostHWND") return false;
                Focus = now.Focus;
                return true;
            }

            public void RequestLayout(bool toRussian) { InputNative.RequestLayout(Focus, toRussian); }
        }

        public InputController()
        {
            PhoneTyping = true;
            CreateParams parameters = new CreateParams();
            parameters.Parent = new IntPtr(-3); // HWND_MESSAGE
            CreateHandle(parameters);
            keyboardCallback = OnKeyboard;
            hook = InputNative.SetWindowsHookEx(13, keyboardCallback, InputNative.GetModuleHandle(null), 0);
            if (hook == IntPtr.Zero)
            {
                int error = Marshal.GetLastWin32Error();
                DestroyHandle();
                throw new Win32Exception(error, "Не удалось подключиться к событиям клавиатуры Windows.");
            }
            timer.Interval = 25;
            timer.Tick += OnTimer;
            shiftTimer.Interval = 30;
            shiftTimer.Tick += OnShiftTimer;
            InitializeComposerWatch();
            BindHotKeys();
        }

        public bool HotKeyAvailable { get { return !disposed && !suspended && (hookShortcuts || manualRegistered); } }
        public bool PauseHotKeyAvailable { get { return !disposed && !suspended && pauseEnabled && (hookShortcuts || pauseRegistered); } }
        public bool DoubleShift { get; set; }
        public bool SingleShift { get; set; }
        public bool BothShift { get; set; }
        public event Action<bool> AutomaticToggled;
        public bool Automatic
        {
            get { return automatic; }
            set { automatic = value; if (!value && !manualPending) Cancel(); }
        }
        public bool Suspended
        {
            get { return suspended; }
            set { if (suspended != value) { suspended = value; RefreshApplicationRules(); } }
        }
        public IntPtr ScopeWindow
        {
            get { return scopeWindow; }
            set { if (scopeWindow != value) { scopeWindow = value; RefreshApplicationRules(); } }
        }

        public void RefreshApplicationRules()
        {
            if (disposed) return;
            ClearUndo();
            ResetTyping();
            ResetComposer();
            Interlocked.Increment(ref inputRevision);
            Cancel();
            ResetShifts();
            BindHotKeys();
        }

        public bool SetPauseHotKey(bool enable)
        {
            pauseEnabled = enable;
            BindHotKeys();
            return !enable || PauseHotKeyAvailable;
        }

        private void BindHotKeys()
        {
            if (manualRegistered) InputNative.UnregisterHotKey(Handle, ManualId);
            if (pauseRegistered) InputNative.UnregisterHotKey(Handle, PauseId);
            manualRegistered = pauseRegistered = false;
            // RegisterHotKey would reserve the chord even in applications excluded by the current rules.
            hookShortcuts = scopeWindow != IntPtr.Zero || CorrectionOptions.HasApplicationFilter;
            if (hookShortcuts || suspended || disposed) return;
            manualRegistered = InputNative.RegisterHotKey(Handle, ManualId, 0x4002, 0x7B);
            pauseRegistered = pauseEnabled && InputNative.RegisterHotKey(Handle, PauseId, 0x4000, 0x13);
        }

        protected override void WndProc(ref Message message)
        {
            if (message.Msg == GestureMessage)
            {
                Target target = gestureTarget;
                int action = gesture;
                gestureTarget = null;
                if (target != null && InScope(target.Window) && (target.IsCurrent() ||
                    (action == 2 && target.ToggleIfEmpty && target.ReadyForRead(false))))
                {
                    if (action == 2 && DoubleShift && target.InputRevision == Volatile.Read(ref inputRevision)) Schedule(true, target, true);
                    if (action == 3 && BothShift) GuardGesture(target, true);
                }
                return;
            }
            if (message.Msg == HotKeyMessage && !hookShortcuts &&
                ((manualRegistered && message.WParam.ToInt32() == ManualId) ||
                 (pauseRegistered && message.WParam.ToInt32() == PauseId)))
            {
                Schedule(true);
                return;
            }
            base.WndProc(ref message);
        }

        private static bool Down(int key) { return InputNative.GetAsyncKeyState(key) < 0; }
        private static bool ShortcutModifierDown() { return Down(0x11) || Down(0x12) || Down(0x5B) || Down(0x5C); }
        private bool InScope(IntPtr window)
        {
            return !disposed && !suspended && window != IntPtr.Zero && (scopeWindow == IntPtr.Zero || scopeWindow == window) &&
                   CorrectionOptions.AllowsWindow(window);
        }

        private IntPtr OnKeyboard(int code, IntPtr msg, IntPtr data)
        {
            if (code >= 0)
            {
                InputNative.KeyboardEvent e = (InputNative.KeyboardEvent)Marshal.PtrToStructure(data, typeof(InputNative.KeyboardEvent));
                int routed = RouteChatPacketKey(e);
                if (routed != 0)
                    return routed > 0 ? InputNative.CallNextHookEx(hook, code, msg, data) : new IntPtr(1);
                if (disposed || suspended) return InputNative.CallNextHookEx(hook, code, msg, data);
                // Observe keyboard boundaries and shortcuts without recording typed characters.
                bool up = (e.Flags & 0x80) != 0;
                if (!up) Interlocked.Increment(ref inputRevision);
                if (HandleUndoKey(e.Key, up)) return new IntPtr(1);
                if (up && e.Key == 0x20) spaceHeld = false;
                bool shift = e.Key == 0x10 || e.Key == 0xA0 || e.Key == 0xA1;
                if (!up && !shift && composer != null) AdvanceComposer(e.Key);
                if (shift && (SingleShift || DoubleShift || BothShift))
                {
                    if (InScope(InputNative.GetForegroundWindow())) HandleShift(e, up);
                    else ResetShifts();
                }
                if (!up && !shift)
                {
                    if (pressedShifts != 0) { shiftCancelled = true; ClearFirstTap(); }
                    else if (firstTap != null)
                    {
                        // The first release already requested the single-tap layout.
                        ClearFirstTap();
                    }
                    HandleTypingKey(e.Key, e.Time);
                }
                if (hookShortcuts && HandleScopedShortcut(e.Key, up)) return new IntPtr(1);
            }
            return InputNative.CallNextHookEx(hook, code, msg, data);
        }

        private bool HandleScopedShortcut(uint key, bool up)
        {
            bool f12 = key == 0x7B, pause = key == 0x13;
            if (!f12 && !pause) return false;
            if (!InScope(InputNative.GetForegroundWindow()))
            {
                if (f12) swallowF12 = false; else swallowPause = false;
                return false;
            }
            bool previously = f12 ? swallowF12 : swallowPause;
            if (up)
            {
                if (f12) swallowF12 = false; else swallowPause = false;
                return previously;
            }
            if (previously) return true;
            if (Down(0x12) || Down(0x10) || Down(0x5B) || Down(0x5C)) return false;
            if (f12 ? !Down(0x11) : !pauseEnabled || Down(0x11)) return false;
            if (!Schedule(true)) return false;
            if (f12) swallowF12 = true; else swallowPause = true;
            return true;
        }

        private void HandleShift(InputNative.KeyboardEvent key, bool up)
        {
            int side = key.Key == 0xA1 || (key.Key == 0x10 && key.Scan == 0x36) ? 2 : 1;
            if (!up)
            {
                if ((pressedShifts & side) != 0) return; // autorepeat is not a second tap
                if (pressedShifts == 0)
                {
                    shiftTarget = Target.Find();
                    shiftDownAt = key.Time;
                    shiftCancelled = ShortcutModifierDown();
                    shiftChord = false;
                    if (shiftTarget != null && !shiftCancelled && (SingleShift || DoubleShift))
                    {
                        shiftTarget.ShiftStartLayout = InputNative.GetKeyboardLayout(shiftTarget.Thread);
                        CaptureFirstShiftField(shiftTarget);
                    }
                }
                else { shiftChord = true; ClearFirstTap(); }
                pressedShifts |= side;
                return;
            }
            if ((pressedShifts & side) == 0) return;
            pressedShifts &= ~side;
            if (pressedShifts != 0) return;
            Target target = shiftTarget;
            shiftTarget = null;
            if (target != null && !target.IsCurrent())
            {
                Target now = Target.Find();
                var anchor = firstTap ?? target;
                if (SameShiftTarget(anchor, target) && SameShiftTarget(anchor, now))
                {
                    now.ShiftStartLayout = target.ShiftStartLayout;
                    now.FirstShiftField = Volatile.Read(ref anchor.FirstShiftField);
                    target = now;
                }
            }
            if (target == null || !target.IsCurrent() || shiftCancelled || ShortcutModifierDown() ||
                unchecked(key.Time - shiftDownAt) > 400)
            {
                ClearFirstTap();
                return;
            }
            if (shiftChord)
            {
                if (BothShift) QueueGesture(target, 3);
                return;
            }
            // A standalone layout gesture ends the previous typing sequence.
            // Holding Shift to type an uppercase letter never enters this branch.
            if (recentModel && target.Window == burstWindow && target.Focus == burstFocus &&
                unchecked(key.Time - burstTime) <= 350)
            {
                target.ModelInput = target.PreserveLayout = true;
                target.InputRevision = Volatile.Read(ref inputRevision);
                target.BurstLength = burstLength;
                target.BurstSpaces = burstSpaces;
            }
            ResetTyping();
            if (!DoubleShift)
            {
                if (SingleShift) GuardGesture(target, false);
                return;
            }
            if (firstTap != null && SameShiftTarget(firstTap, target) &&
                unchecked((uint)(Environment.TickCount - firstTapAt)) <= InputNative.GetDoubleClickTime())
            {
                var previous = firstTap;
                lock (previous) previous.CancelFirstShift = true;
                ClearFirstTap();
                target.AutomationField = Volatile.Read(ref previous.FirstShiftField);
                target.ShiftStartLayout = previous.ShiftStartLayout;
                target.FirstOfDoubleShift = previous;
                target.ToggleIfEmpty = true;
                QueueGesture(target, 2);
                return;
            }
            firstTap = target;
            firstTapAt = Environment.TickCount;
            shiftTimer.Start();
            if (SingleShift) GuardGesture(target, false);
        }

        private void QueueGesture(Target target, int action)
        {
            target.InputRevision = Volatile.Read(ref inputRevision);
            gestureTarget = target;
            gesture = action;
            InputNative.PostMessage(Handle, GestureMessage, IntPtr.Zero, IntPtr.Zero);
        }

        private void OnShiftTimer(object sender, EventArgs args)
        {
            if (firstTap == null || !SameShiftTarget(firstTap, Target.Find()) || !InScope(firstTap.Window)) { ClearFirstTap(); return; }
            if (unchecked((uint)(Environment.TickCount - firstTapAt)) > InputNative.GetDoubleClickTime())
            {
                // A tap immediately after a digit can cancel an in-flight correction.
                // Finish just the text after the double-tap window, only if no more
                // input arrived and the same public field still owns focus.
                var tapped = firstTap;
                ClearFirstTap();
                if (tapped.ModelInput && tapped.InputRevision == Volatile.Read(ref inputRevision) &&
                    !manualPending && automatic && tapped.IsCurrent())
                {
                    tapped.AutomationField = Volatile.Read(ref tapped.FirstShiftField);
                    if (tapped.AutomationField != null) Schedule(false, tapped);
                }
            }
        }

        private static void SwitchLayout(Target target)
        {
            IntPtr source = target.ToggleIfEmpty && target.ShiftStartLayout != IntPtr.Zero
                ? target.ShiftStartLayout : InputNative.GetKeyboardLayout(target.Thread);
            long language = source.ToInt64() & 0xFFFF;
            if (language == 0x409 || language == 0x419)
                target.RequestLayout(language == 0x409);
        }

        private void ClearFirstTap()
        {
            firstTap = null;
            shiftTimer.Stop();
        }

        private void ResetShifts()
        {
            pressedShifts = 0;
            shiftTarget = gestureTarget = null;
            shiftCancelled = shiftChord = swallowF12 = swallowPause = false;
            ClearFirstTap();
        }

        private void Cancel()
        {
            timer.Stop();
            pending = null;
            manualPending = false;
        }

        private bool Schedule(bool manual, Target gestureSource = null, bool toggleIfEmpty = false)
        {
            Target target = gestureSource ?? Target.Find();
            if (target == null || !InScope(target.Window) || (gestureSource != null && !target.IsCurrent())) return false;
            target.ToggleIfEmpty = toggleIfEmpty;
            target.InputRevision = Volatile.Read(ref inputRevision);
            pending = target;
            pendingAt = Environment.TickCount;
            manualPending = manual;
            timer.Stop();
            timer.Start();
            return true;
        }

        private void OnTimer(object sender, EventArgs args)
        {
            bool undo = pending != null && pending.IsUndo;
            if (manualPending && (Down(0x11) || (undo && Down(0x12))) &&
                unchecked(Environment.TickCount - pendingAt) < (undo ? UndoLifetime : 1200)) return;
            Target target = pending;
            bool auto = !manualPending;
            if (target == null || !Eligible(target, auto) || !target.ReadyForRead(auto) || Down(0x11) || Down(0x12))
            { Cancel(); return; }
            if (Interlocked.CompareExchange(ref workerBusy, 1, 0) != 0)
            {
                // A slow provider for the previous character must not discard the newest caret.
                // The next key replaces this one slot and its revision. No queue of typed text is kept.
                if (unchecked((uint)(Environment.TickCount - pendingAt)) > 1800) Cancel();
                return;
            }
            if (composer != null && !undo) target.MaxWordMatch = composer.Match;
            Cancel();
            // UI Automation providers can take time or call back into this application's UI thread.
            // A single MTA worker keeps the keyboard message loop responsive and bounds outstanding requests.
            ThreadPool.QueueUserWorkItem(delegate
            {
                try
                {
                    if (Correct(target, auto) || !auto || !target.FastBurst) return;
                    // Physical keyboard events can finish before Chromium publishes the completed
                    // paragraph and caret in its accessibility tree. Re-read the same editor only
                    // while this remains the most recent burst and no write has been attempted.
                    string name = InputNative.ClassName(target.Focus);
                    if (!name.StartsWith("Chrome_", StringComparison.OrdinalIgnoreCase)) return;
                    for (int retry = 0; retry < 3; retry++)
                    {
                        if (target.WriteAttempted || !Eligible(target, auto) || !target.ReadyForRead(auto)) return;
                        Thread.Sleep(45 + retry * 35);
                        if (!Eligible(target, auto) || !target.ReadyForRead(auto) || Correct(target, auto)) return;
                    }
                }
                finally { Interlocked.Exchange(ref workerBusy, 0); }
            });
        }

        public bool CorrectFocusedText() { return Correct(Target.Find(), false); }
        public bool CorrectAfterSpace() { return Correct(Target.Find(), true); }

        private bool Eligible(Target target, bool auto)
        {
            return target != null && InScope(target.Window) && (!auto || automatic) &&
                   (!target.InputRevision.HasValue || target.InputRevision.Value == Volatile.Read(ref inputRevision));
        }

        private bool Correct(Target target, bool auto)
        {
            if (!Eligible(target, auto) || !target.ReadyForRead(auto)) return false;
            target.SourceLayout = target.ToggleIfEmpty && target.ShiftStartLayout != IntPtr.Zero
                ? target.ShiftStartLayout : InputNative.GetKeyboardLayout(target.Thread);
            string className = InputNative.ClassName(target.Focus);
            bool nativeEdit = NativeEditor(className);
            if (nativeEdit && !StillPublic(target)) return false;
            if (nativeEdit)
            {
                bool? result = CorrectNativeEdit(target, auto);
                if (result.HasValue) return result.Value;
            }
            try
            {
                if (target.MaxWordMatch != null) return CorrectComposerWord(target, auto);
                return CorrectAccessible(target, auto, nativeEdit);
            }
            catch (ElementNotAvailableException) { return false; }
            catch (ElementNotEnabledException) { return false; }
            catch (InvalidOperationException) { return false; }
            catch (NotSupportedException) { return false; }
            catch (COMException) { return false; }
            catch (UnauthorizedAccessException) { return false; }
            catch (TimeoutException) { return false; }
            catch (NotImplementedException) { return false; }
            catch (ArgumentException) { return false; }
        }

        private sealed class Change
        {
            public string Before, After;
            public bool ToRussian, SwitchLayout;
            public int RightBefore, CaretBack;
            public IntPtr RestoreLayout;
        }

        private static bool Direction(string text, out bool toRussian)
        {
            int latin = 0, cyrillic = 0;
            foreach (char ch in text)
            {
                if ((ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z')) latin++;
                if ((ch >= 'А' && ch <= 'я') || ch == 'ё' || ch == 'Ё') cyrillic++;
            }
            toRussian = latin >= cyrillic;
            return latin + cyrillic > 0;
        }

        private static Change Plan(string text, bool selection, bool truncated, bool auto, bool layoutOnly)
        {
            if (String.IsNullOrEmpty(text) || (auto && (selection || !text.EndsWith(" ", StringComparison.Ordinal)))) return null;
            int start = 0, end = text.Length;
            if (!selection)
            {
                while (end > 0 && (text[end - 1] == ' ' || text[end - 1] == '\t')) end--;
                start = end;
                while (start > 0 && !Char.IsWhiteSpace(text[start - 1])) start--;
                if ((truncated && start == 0) || end - start > MaxWord) return null;
            }
            string word = text.Substring(start, end - start);
            bool toRussian;
            if (!Direction(word, out toRussian)) return null;
            bool switchLayout = true;
            string replacement;
            if (auto)
            {
                replacement = CorrectionOptions.AutomaticReplacement(word, toRussian, layoutOnly, out switchLayout);
                // Sentence punctuation can follow a wrong-layout word. Give the complete token first refusal.
                if (replacement == null)
                {
                    string stem = word.TrimEnd('.', ',', '!', '?', ':', ';', '…', '»', ')');
                    if (stem.Length > 0 && stem.Length < word.Length)
                    {
                        replacement = CorrectionOptions.AutomaticReplacement(stem, toRussian, layoutOnly, out switchLayout);
                        if (replacement != null) replacement += word.Substring(stem.Length);
                    }
                }
            }
            else replacement = LayoutEngine.ConvertWord(word, toRussian);
            if (String.IsNullOrEmpty(replacement) || replacement == word || replacement.IndexOf('\0') >= 0) return null;
            return new Change { Before = text.Substring(start), After = replacement + text.Substring(end),
                                ToRussian = toRussian, SwitchLayout = switchLayout };
        }

        private static bool GetSelection(IntPtr edit, out int start, out int end)
        {
            IntPtr pointers = Marshal.AllocHGlobal(8);
            try
            {
                Marshal.WriteInt32(pointers, -1);
                Marshal.WriteInt32(pointers, 4, -1);
                int ignored;
                InputNative.Send(edit, 0x00B0, pointers, IntPtr.Add(pointers, 4), out ignored);
                start = Marshal.ReadInt32(pointers);
                end = Marshal.ReadInt32(pointers, 4);
                return start >= 0 && end >= start;
            }
            finally { Marshal.FreeHGlobal(pointers); }
        }

        // EDIT and RichEdit both support the system-marshalled EM_GETLINE and EM_REPLACESEL messages.
        // Long unwrapped lines and multiline selections use a bounded UI Automation range.
        private bool? CorrectNativeEdit(Target target, bool auto)
        {
            int start, end, line, lineStart;
            if (!GetSelection(target.Focus, out start, out end)) return null;
            bool selection = start != end;
            if (selection && (auto || end - start > MaxSelection)) return false;
            if (target.ToggleIfEmpty && !selection && start == 0)
            {
                int length;
                if (StillPublic(target) && InputNative.Send(target.Focus, 0x000E, IntPtr.Zero, IntPtr.Zero, out length) &&
                    length == 0 && Eligible(target, auto) && StillPublic(target)) { SwitchLayout(target); return true; }
            }
            if (!InputNative.Send(target.Focus, 0x00C9, new IntPtr(start), IntPtr.Zero, out line) ||
                !InputNative.Send(target.Focus, 0x00BB, new IntPtr(line), IntPtr.Zero, out lineStart)) return null;
            int count = end - lineStart;
            if (lineStart < 0 || count < 0 || count > (selection || target.IsUndo ? MaxSelection : MaxWord + 24)) return null;
            bool readRight = !auto && !selection;
            int requested = count;
            if (readRight)
            {
                int lineLength;
                if (!InputNative.Send(target.Focus, 0x00C1, new IntPtr(start), IntPtr.Zero, out lineLength) ||
                    lineLength < count) return null;
                requested = Math.Min(lineLength, count + MaxWord + 1);
                // A visual wrap can split a token; the UIA text range spans visual lines.
                int nextLine;
                if (requested == lineLength && InputNative.Send(target.Focus, 0x00BB, new IntPtr(line + 1), IntPtr.Zero, out nextLine)
                    && nextLine == lineStart + lineLength) return null;
            }
            if (requested == 0) return false;
            IntPtr buffer = Marshal.AllocHGlobal(2 * (requested + 1));
            string text, right;
            try
            {
                Marshal.WriteInt16(buffer, (short)requested);
                int chars;
                if (!Eligible(target, auto) || !StillPublic(target)) return false;
                if (!InputNative.Send(target.Focus, 0x00C4, new IntPtr(line), buffer, out chars) || chars != requested)
                    return null;
                int skip = selection ? start - lineStart : 0;
                if (skip < 0) return null;
                text = Marshal.PtrToStringUni(IntPtr.Add(buffer, 2 * skip), count - skip);
                right = requested == count ? "" : Marshal.PtrToStringUni(IntPtr.Add(buffer, 2 * count), requested - count);
            }
            finally { Marshal.FreeHGlobal(buffer); }
            if (!selection && line > 0 && text.TrimEnd(' ', '\t').IndexOfAny(new[] { ' ', '\t' }) < 0)
            {
                // A visual line may start in the middle of a word. When the preceding line ends exactly
                // at this offset, obtain the complete token from UIA rather than converting its suffix.
                int previous, length;
                if (!InputNative.Send(target.Focus, 0x00BB, new IntPtr(line - 1), IntPtr.Zero, out previous) ||
                    previous < 0 || !InputNative.Send(target.Focus, 0x00C1, new IntPtr(previous), IntPtr.Zero, out length) ||
                    length < 0 || lineStart <= (long)previous + length) return null;
            }
            bool paragraphStart = lineStart == 0;
            if (!paragraphStart && line > 0 && PhoneTyping && CorrectionOptions.Current.CapitalizeSentences)
            {
                int previous, length;
                paragraphStart = InputNative.Send(target.Focus, 0x00BB, new IntPtr(line - 1), IntPtr.Zero, out previous)
                    && previous >= 0 && InputNative.Send(target.Focus, 0x00C1, new IntPtr(previous), IntPtr.Zero, out length)
                    && length >= 0 && lineStart > (long)previous + length;
            }
            target.EndPosition = end;
            Change change = PlanAtCaret(target, text, right, selection, false, paragraphStart, auto,
                (InputNative.GetWindowLong(target.Focus, -16) & 4) != 0);
            if (change == null && target.ToggleIfEmpty && !selection && lineStart == 0 && ManualEmptyDocument(text + right))
            {
                int whole;
                if (Eligible(target, auto) && StillPublic(target) &&
                    InputNative.Send(target.Focus, 0x000E, IntPtr.Zero, IntPtr.Zero, out whole) && whole == text.Length + right.Length)
                { SwitchLayout(target); return true; }
            }
            if (change == null) return RestoreSkippedDoubleShift(target);
            if (!Eligible(target, auto) || !target.IsCurrent()) return false;
            int currentStart, currentEnd, ignored;
            if (!GetSelection(target.Focus, out currentStart, out currentEnd) || start != currentStart || end != currentEnd)
                return false;
            int replaceEnd = end + change.RightBefore;
            int replaceStart = replaceEnd - change.Before.Length;
            if (!StillPublic(target) ||
                !InputNative.Send(target.Focus, 0x00B1, new IntPtr(replaceStart), new IntPtr(replaceEnd), out ignored)) return false;
            if (!GetSelection(target.Focus, out currentStart, out currentEnd) || currentStart != replaceStart || currentEnd != replaceEnd)
                return false;
            if (!Eligible(target, auto) || !StillPublic(target) ||
                (!auto && !NativeManualRangeMatches(target.Focus, line, lineStart, replaceStart, replaceEnd, change.Before)) ||
                !InputNative.ReplaceSelection(target.Focus, change.After))
            {
                // If the user already typed or moved the caret, their selection now wins.
                if (target.IsCurrent() && GetSelection(target.Focus, out currentStart, out currentEnd) &&
                    currentStart == replaceStart && currentEnd == replaceEnd)
                    InputNative.Send(target.Focus, 0x00B1, new IntPtr(start), new IntPtr(end), out ignored);
                return false;
            }
            target.EndPosition = replaceEnd;
            if (change.CaretBack > 0 && !RestoreNativeManualCaret(target, change, replaceStart, auto)) return false;
            Finish(target, change, auto);
            return true;
        }

        private bool CorrectAccessible(Target target, bool auto, bool nativeEdit)
        {
            // For a native edit GUIThreadInfo identifies the actual focused HWND. Ask that provider directly,
            // even if the global UIA focus notification has not caught up with a recent window change.
            AutomationElement field = nativeEdit ? AutomationElement.FromHandle(target.Focus) : AutomationElement.FocusedElement;
            if (target.AutomationField != null && (field == null || !Automation.Compare(target.AutomationField, field))) return false;
            if (field == null || field.Current.ProcessId != (int)target.Process || field.Current.IsPassword ||
                !field.Current.IsEnabled || (!nativeEdit && !PublicAutomationField(target, field))) return false;
            ControlType type = field.Current.ControlType;
            // A search input with an attached suggestion list is often exposed as a ComboBox.
            // Require a genuine editable selection. A select-only dropdown has no such range.
            if (!nativeEdit && type != ControlType.Edit && !IsBrowserComboBox(field)) return false;
            bool prose = auto && !target.IsUndo && (nativeEdit ?
                (InputNative.GetWindowLong(target.Focus, -16) & 4) != 0 : IsProseField(target, field));
            if (target.ModelInput && (!target.LayoutOnly || target.NoLiveLayout || !IsChromeField(field))) return false;
            if (target.LetterInput && !prose && target.NoLiveLayout) return false;
            target.AutomationField = field;
            if (!Eligible(target, auto) || !StillPublic(target)) return false;
            object pattern;
            if (!field.TryGetCurrentPattern(TextPattern.Pattern, out pattern)) return false;
            TextPattern provider = (TextPattern)pattern;
            if (type == ControlType.ComboBox)
            {
                object value;
                if (provider.SupportedTextSelection == SupportedTextSelection.None ||
                    !field.TryGetCurrentPattern(ValuePattern.Pattern, out value) || ((ValuePattern)value).Current.IsReadOnly)
                    return false;
            }
            TextPatternRange[] ranges = provider.GetSelection();
            if (ranges.Length != 1) return false;
            TextPatternRange original = ranges[0];
            object readOnly = original.GetAttributeValue(TextPattern.IsReadOnlyAttribute);
            if (readOnly is bool && (bool)readOnly) return false;
            if (!(readOnly is bool) && !nativeEdit)
            {
                object value;
                if (!field.TryGetCurrentPattern(ValuePattern.Pattern, out value) || ((ValuePattern)value).Current.IsReadOnly)
                    return false;
            }
            bool selection = original.CompareEndpoints(TextPatternRangeEndpoint.Start, original, TextPatternRangeEndpoint.End) != 0;
            if (selection && auto) return false;
            // In Chromium, moving by a character can cross the edge of an HTML
            // input and reach adjacent page text. Keep both windows of context
            // inside the focused field before requesting any text from them.
            bool bounded = !nativeEdit && !selection && IsChromeField(field) && !IsProseMirror(field);
            TextPatternRange targetRange = original.Clone();
            int limit = selection || target.IsUndo ? MaxSelection : MaxWord + 24;
            bool truncated;
            string text, right = "";
            if (bounded)
            {
                int caret;
                if (!BoundOffset(target, field, provider, original, TextPatternRangeEndpoint.End, auto, out caret) ||
                    !CanAccessBoundField(target, field, auto)) return false;
                string value = provider.DocumentRange.GetText(MaxBoundValue + 1);
                if (!PlainBoundedValue(value) || caret > value.Length) return false;
                truncated = caret > limit;
                text = value.Substring(Math.Max(0, caret - limit), Math.Min(caret, limit));
                if (!auto) right = value.Substring(caret, Math.Min(MaxWord + 1, value.Length - caret));
            }
            else
            {
                truncated = !selection && targetRange.MoveEndpointByUnit(TextPatternRangeEndpoint.Start, TextUnit.Character, -limit) == -limit;
                if (!Eligible(target, auto) || !StillPublic(target)) return false;
                text = targetRange.GetText(limit + 1);
                if (text == null || text.Length > limit) return false;
                if (!auto && !selection)
                {
                    var ahead = original.Clone();
                    ahead.MoveEndpointByUnit(TextPatternRangeEndpoint.End, TextUnit.Character, MaxWord + 1);
                    if (!Eligible(target, auto) || !StillPublic(target)) return false;
                    right = ahead.GetText(MaxWord + 1);
                    if (right == null) return false;
                }
            }
            Change change = PlanAtCaret(target, text, right, selection, truncated, !truncated, auto, prose);
            if (change == null && target.ToggleIfEmpty && !selection &&
                ManualEmptyDocument(provider.DocumentRange.GetText(MaxWord + 1)) &&
                Eligible(target, auto) && StillPublic(target))
            {
                object writable;
                if (!field.TryGetCurrentPattern(ValuePattern.Pattern, out writable) || ((ValuePattern)writable).Current.IsReadOnly ||
                    !ManualEmptyDocument(((ValuePattern)writable).Current.Value) || !Eligible(target, auto) || !StillPublic(target)) return false;
                SwitchLayout(target);
                return true;
            }
            if (change == null) return RestoreSkippedDoubleShift(target);
            if (!selection)
            {
                targetRange = original.Clone();
                targetRange.MoveEndpointByUnit(TextPatternRangeEndpoint.Start, TextUnit.Character, change.RightBefore - change.Before.Length);
                if (change.RightBefore > 0) targetRange.MoveEndpointByUnit(TextPatternRangeEndpoint.End, TextUnit.Character, change.RightBefore);
            }
            if (!Eligible(target, auto) || !StillPublic(target) || targetRange.GetText(change.Before.Length + 1) != change.Before)
                return false;
            if (!nativeEdit && !Automation.Compare(field, AutomationElement.FocusedElement)) return false;
            TextPatternRange[] current = provider.GetSelection();
            if (current.Length != 1 || !current[0].Compare(original)) return false;
            if (!nativeEdit)
            {
                if (!ReplaceAccessibleText(target, field, provider, original, targetRange, change, auto)) return false;
                Finish(target, change, auto);
                return true;
            }
            if (!target.IsUndo) CaptureUndoPosition(target, field, targetRange);
            if (!Eligible(target, auto) || !StillPublic(target)) return false;
            targetRange.Select();
            if (!Eligible(target, auto) || !target.IsCurrent() ||
                (!nativeEdit && !Automation.Compare(field, AutomationElement.FocusedElement))) return false;
            current = provider.GetSelection();
            if (current.Length != 1 || !StillPublic(target) || current[0].GetText(change.Before.Length + 1) != change.Before ||
                !Eligible(target, auto) || !target.IsCurrent()) return false;
            if (!StillPublic(target)) return false;
            bool replaced = InputNative.ReplaceSelection(target.Focus, change.After);
            if (!replaced) { if (target.IsCurrent()) original.Select(); return false; }
            if (change.CaretBack > 0)
            {
                int currentStart, currentEnd;
                if (!GetSelection(target.Focus, out currentStart, out currentEnd) || currentStart != currentEnd ||
                    !RestoreNativeManualCaret(target, change, currentEnd - change.After.Length, auto)) return false;
            }
            Finish(target, change, auto);
            return true;
        }

        private void Finish(Target target, Change change, bool auto)
        {
            if (!Eligible(target, auto)) return;
            RememberChange(target, change, auto);
            if (change.SwitchLayout && StillPublic(target))
            {
                if (change.RestoreLayout != IntPtr.Zero)
                    InputNative.RequestExactLayout(target.Focus, change.RestoreLayout);
                else target.RequestLayout(change.ToRussian);
            }
            CorrectionOptions.NotifyCorrected();
        }

        public void Dispose()
        {
            if (disposed) return;
            disposed = true;
            ClearUndo();
            Cancel();
            ResetShifts();
            BindHotKeys();
            if (hook != IntPtr.Zero) InputNative.UnhookWindowsHookEx(hook);
            hook = IntPtr.Zero;
            timer.Dispose();
            shiftTimer.Dispose();
            composerTimer.Dispose();
            ResetComposer();
            DestroyHandle();
            GC.SuppressFinalize(this);
        }
    }
}
