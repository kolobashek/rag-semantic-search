using System;
using System.Collections.Generic;
using System.Drawing;
using System.Threading;
using System.Windows.Automation;
using System.Windows.Forms;

namespace LocalSwitcher
{
    public sealed partial class InputController
    {
        // Qt Quick has no accessible text range in this composer. Only follow a
        // finite dictionary after a click in the verified message input. Never
        // copy the draft, inspect conversation text, or retain a sequence of keys.
        sealed class ComposerSession
        {
            public Target Target;
            public AutomationElement Panel;
            public readonly QuickWord Lookup = new QuickWord();
            public ComposerWord Match;
            public int At;
        }

        sealed class ComposerWord
        {
            public ComposerSession Session;
            public string Destination;
            public bool ToRussian, Space;
            public int At, Used;
            public Point Pointer;
        }

        readonly System.Windows.Forms.Timer composerTimer = new System.Windows.Forms.Timer();
        volatile ComposerSession composer;
        IntPtr watchedWindow;
        bool watchingMax, pressInMax;
        Point pressedAt;
        int composerGeneration;

        void InitializeComposerWatch()
        {
            QuickWord.Prepare();
            composerTimer.Interval = 100;
            composerTimer.Tick += WatchComposer;
            composerTimer.Start();
        }

        void ResetComposer()
        {
            Interlocked.Increment(ref composerGeneration);
            composer = null;
            pressInMax = false;
        }

        void WatchComposer(object sender, EventArgs args)
        {
            IntPtr window = InputNative.GetForegroundWindow();
            if (window != watchedWindow)
            {
                ResetComposer();
                watchedWindow = window;
                uint pid;
                watchingMax = window != IntPtr.Zero && InputNative.ClassName(window).StartsWith("Qt", StringComparison.Ordinal) &&
                    InputNative.GetWindowThreadProcessId(window, out pid) != 0 && InstalledMax(pid);
                composerTimer.Interval = watchingMax ? 20 : 100;
            }
            if (!watchingMax) return;
            var session = composer;
            if (suspended || !InScope(window) || Down(2) || Down(4) ||
                (session != null && unchecked((uint)(Environment.TickCount - session.At)) > 15000))
            {
                ResetComposer();
                return;
            }
            if (Down(1))
            {
                if (!pressInMax)
                {
                    ResetComposer();
                    pressInMax = true;
                    pressedAt = Cursor.Position;
                }
                return;
            }
            if (!pressInMax) return;
            pressInMax = false;
            var point = pressedAt;
            var target = Target.Find();
            if (target == null || target.Window != window || Cursor.Position != point || !NoPacketModifiers()) return;
            int generation = Volatile.Read(ref composerGeneration), revision = Volatile.Read(ref inputRevision);
            guardedGestures.Add(delegate
            {
                if (disposed || generation != Volatile.Read(ref composerGeneration) || !target.IsCurrent()) return;
                var panel = MaxPanel(target, AutomationElement.FocusedElement, point, null);
                if (panel == null) return;
                gestureUi.Post(delegate(object unused)
                {
                    if (!disposed && generation == composerGeneration && revision == inputRevision &&
                        target.IsCurrent() && InScope(window) && !Down(1))
                        composer = new ComposerSession { Target = target, Panel = panel, At = Environment.TickCount };
                }, null);
            });
        }

        void AdvanceComposer(uint key)
        {
            var session = composer;
            if (session == null) return;
            var target = session.Target;
            if (!target.IsCurrent() || !InScope(target.Window) || ShortcutModifierDown() || Down(1) ||
                Down(2) || Down(4) || unchecked((uint)(Environment.TickCount - session.At)) > 15000)
            { ResetComposer(); return; }
            session.At = Environment.TickCount;
            if (key == 0x20)
            {
                session.Lookup.Reset();
                var hit = session.Match;
                session.Match = hit == null || hit.Space || Volatile.Read(ref hit.Used) != 0 ? null :
                    new ComposerWord { Session = session, Destination = hit.Destination, ToRussian = hit.ToRussian,
                        Pointer = hit.Pointer, At = hit.At, Space = true };
                return;
            }
            if (key == 0x0D)
            {
                session.Lookup.Reset();
                session.Match = null;
                return;
            }
            if (key == 8 || key == 0x2E || (key >= 0x30 && key <= 0x39) ||
                (key >= 0x60 && key <= 0x69) || (key >= 0xBA && key <= 0xC0) || (key >= 0xDB && key <= 0xDE))
            {
                // Skip an edited or non-alphabetic token through the next space.
                session.Lookup.Step(0, false, false);
                session.Match = null;
                return;
            }
            if (key < 'A' || key > 'Z') { ResetComposer(); return; }
            int language = (int)(InputNative.GetKeyboardLayout(target.Thread).ToInt64() & 65535);
            if (language != 0x409 && language != 0x419) { ResetComposer(); return; }
            bool upper = Down(0x10) != Control.IsKeyLocked(Keys.CapsLock);
            string word = session.Lookup.Step(key, upper, language == 0x419);
            session.Match = word == null ? null : new ComposerWord { Session = session, Destination = word,
                ToRussian = language == 0x409, At = session.At, Pointer = Cursor.Position };
        }

        bool CorrectComposerWord(Target target, bool auto)
        {
            var hit = target.MaxWordMatch;
            if (auto && InputNative.FindLayout(hit.ToRussian) == IntPtr.Zero) return false;
            var session = hit.Session;
            if (composer != session || target.Window != session.Target.Window || target.Focus != session.Target.Focus ||
                !session.Target.IsCurrent() || !Eligible(target, auto) || !NoPacketModifiers() ||
                hit.Pointer != Cursor.Position || unchecked((uint)(Environment.TickCount - hit.At)) > 2500 ||
                Volatile.Read(ref hit.Used) != 0 || hit.Destination.Length < 3) return false;
            string source = LayoutEngine.ConvertWord(hit.Destination, !hit.ToRussian);
            if (source.Length != hit.Destination.Length || CorrectionOptions.HasWordOverride(source) ||
                CorrectionOptions.HasWordOverride(hit.Destination)) return false;
            if (auto)
            {
                if (target.LetterInput == hit.Space) return false;
                Change plan = hit.Space ? CompletedLayout(source, 0, source.Length, false, true) : PlanLiveWord(source, false, false);
                if (plan == null || plan.After != hit.Destination || plan.ToRussian != hit.ToRussian) return false;
            }
            uint tick;
            if (!ChatInputTick(out tick)) return false;
            var keys = new List<PacketInput>();
            string result = hit.Destination + (hit.Space ? " " : "");
            PacketKey(keys, 0xA0, 0x2A, 0);
            for (int i = 0; i < result.Length; i++) PacketPress(keys, 0x25, 0, 1);
            PacketKey(keys, 0xA0, 0x2A, 2);
            foreach (char c in result) PacketPress(keys, 0, c, 4);
            var correction = new Change { SwitchLayout = true, ToRussian = hit.ToRussian };
            if (!DeliverCorrection(target, keys.ToArray(), correction, auto, tick, delegate
            {
                return composer == session && MaxPanel(target, AutomationElement.FocusedElement, null, session.Panel) != null &&
                    composer == session && Cursor.Position == hit.Pointer && Eligible(target, auto) &&
                    Interlocked.CompareExchange(ref hit.Used, 1, 0) == 0;
            })) return false;
            CorrectionOptions.NotifyCorrected();
            return true;
        }
    }
}
