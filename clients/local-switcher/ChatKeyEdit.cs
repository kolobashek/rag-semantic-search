using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.Threading;
using System.Windows.Automation;
using System.Windows.Automation.Text;

namespace LocalSwitcher
{
    public sealed partial class InputController
    {
        [StructLayout(LayoutKind.Sequential)]
        struct PacketKeyboard { public ushort Key, Scan; public uint Flags, Time; public UIntPtr Extra; }
        [StructLayout(LayoutKind.Sequential)]
        struct PacketMouse { public int X, Y; public uint Data, Flags, Time; public UIntPtr Extra; }
        [StructLayout(LayoutKind.Explicit)]
        struct PacketBody
        {
            [FieldOffset(0)] public PacketKeyboard Keyboard;
            [FieldOffset(0)] public PacketMouse Mouse;
        }
        [StructLayout(LayoutKind.Sequential)]
        struct PacketInput { public uint Type; public PacketBody Body; }
        [DllImport("user32.dll", SetLastError = true)]
        static extern uint SendInput(uint count, [In] PacketInput[] inputs, int inputSize);
        [DllImport("user32.dll", EntryPoint = "SendNotifyMessageW")]
        static extern bool SendNotifyMessage(IntPtr window, uint message, IntPtr wparam, IntPtr lparam);

        static readonly UIntPtr packetMarker = new UIntPtr(BitConverter.ToUInt32(Guid.NewGuid().ToByteArray(), 0) | 0x80000000u);

        sealed class KeyDelivery
        {
            internal IntPtr Window, Focus, RequestedLayout;
            internal uint Thread, Process;
            internal int Revision, Total, Seen, Cancelled, ShiftDown;
        }
        KeyDelivery delivery;
        int packetShiftOutstanding;

        // Runs in the existing low-level hook. Ordinary input takes one marker comparison.
        // No text or UI Automation calls are needed here. Release a Shift we already delivered
        // even if the foreground changes between two events of our batch.
        int RouteChatPacketKey(InputNative.KeyboardEvent key)
        {
            if (key.Extra != packetMarker || (key.Flags & 0x10) == 0) return 0;
            bool shift = key.Key == 0x10 || key.Key == 0xA0 || key.Key == 0xA1;
            bool up = (key.Flags & 0x80) != 0;
            var gate = Volatile.Read(ref delivery);
            if (gate == null)
                return shift && up && Interlocked.Exchange(ref packetShiftOutstanding, 0) != 0 ? 1 : -1;
            IntPtr focused; uint thread, process;
            if (disposed || suspended || gate.Revision != Volatile.Read(ref inputRevision) ||
                InputNative.GetForegroundWindow() != gate.Window ||
                !InputNative.TryGetFocusedInput(gate.Window, out focused, out thread, out process) ||
                focused != gate.Focus || thread != gate.Thread || process != gate.Process)
                Volatile.Write(ref gate.Cancelled, 1);
            bool allow = Volatile.Read(ref gate.Cancelled) == 0;
            if (shift)
            {
                if (up)
                {
                    Volatile.Write(ref gate.ShiftDown, 0);
                    allow |= Interlocked.Exchange(ref packetShiftOutstanding, 0) != 0;
                }
                else if (allow)
                {
                    Volatile.Write(ref gate.ShiftDown, 1);
                    Volatile.Write(ref packetShiftOutstanding, 1);
                }
            }
            int seen = Interlocked.Increment(ref gate.Seen);
            if (allow && seen == gate.Total && Volatile.Read(ref gate.Cancelled) == 0 &&
                gate.RequestedLayout != IntPtr.Zero && InputNative.GetKeyboardLayout(gate.Thread) != gate.RequestedLayout)
                SendNotifyMessage(gate.Focus, 0x0050, IntPtr.Zero, gate.RequestedLayout);
            return allow ? 1 : -1;
        }

        static void PacketKey(List<PacketInput> result, ushort key, ushort scan, uint flags)
        {
            var keyboard = new PacketKeyboard { Key = key, Scan = scan, Flags = flags, Extra = packetMarker };
            result.Add(new PacketInput { Type = 1, Body = new PacketBody { Keyboard = keyboard } });
        }

        static void PacketPress(List<PacketInput> result, ushort key, ushort scan, uint flags)
        {
            PacketKey(result, key, scan, flags);
            PacketKey(result, key, scan, flags | 2);
        }

        static bool SimpleChatCharacters(string value)
        {
            if (String.IsNullOrEmpty(value) || value.Length > MaxSelection) return false;
            // Left/Right moves one caret stop per character for this supported single-line alphabet.
            // Never estimate cursor distances across composed, bidi or supplementary characters.
            foreach (char c in value)
                if (!((c >= ' ' && c <= '~') || (c >= 'А' && c <= 'я') || c == 'Ё' || c == 'ё' ||
                    c == '\u00A0' || c == '«' || c == '»' || c == '–' || c == '—' ||
                    c == '“' || c == '”' || c == '„' || c == '’' || c == '…')) return false;
            return true;
        }

        static bool NoPacketModifiers()
        {
            return !ShortcutModifierDown() && !Down(0x10) &&
                !Down(0x01) && !Down(0x02) && !Down(0x04) && !Down(0x05) && !Down(0x06);
        }

        static void WaitForPacketHook(KeyDelivery gate, uint sent)
        {
            int started = Environment.TickCount;
            while (Volatile.Read(ref gate.Seen) < sent && unchecked((uint)(Environment.TickCount - started)) < 500)
                Thread.Sleep(1);
        }

        static bool PlainParagraphStyle(string css)
        {
            if (String.IsNullOrEmpty(css)) return true;
            foreach (string token in css.Split(' '))
                if (token.Length != 0 && token != "whitespace-pre-wrap" && token != "whitespace-break-spaces" &&
                    token != "break-words") return false;
            return true;
        }

        static bool PlainChatLeaves(AutomationElement paragraph)
        {
            var walker = TreeWalker.RawViewWalker;
            var leaf = walker.GetFirstChild(paragraph, chatNodeProperties);
            int count = 0;
            while (leaf != null && count++ < 64)
            {
                if (leaf.Cached.ControlType != ControlType.Text || (!String.IsNullOrEmpty(leaf.Cached.ClassName) &&
                    leaf.Cached.ClassName != "ProseMirror-trailingBreak") || walker.GetFirstChild(leaf) != null) return false;
                leaf = walker.GetNextSibling(leaf, chatNodeProperties);
            }
            return count > 0 && leaf == null;
        }

        static bool CanTypeInChatRange(AutomationElement field, TextPatternRange range)
        {
            if (range.GetChildren().Length != 0) return false;
            object weight = range.GetAttributeValue(TextPattern.FontWeightAttribute);
            object italic = range.GetAttributeValue(TextPattern.IsItalicAttribute);
            if (!(weight is int) || (int)weight < 350 || (int)weight > 500 || !(italic is bool) || (bool)italic ||
                !NormalDecoration(range, TextPattern.UnderlineStyleAttribute) ||
                !NormalDecoration(range, TextPattern.StrikethroughStyleAttribute)) return false;
            object flow = range.GetAttributeValue(TextPattern.TextFlowDirectionsAttribute);
            if (flow == TextPattern.MixedAttributeValue || (flow is FlowDirections && (FlowDirections)flow != FlowDirections.Default) ||
                (flow is int && (int)flow != 0))
                return false;
            AutomationElement paragraph, leaf;
            if ((SingleChild(field, ControlType.Text, out leaf) ||
                 (SingleChild(field, ControlType.Group, out paragraph) && SingleChild(paragraph, ControlType.Text, out leaf))) &&
                TreeWalker.RawViewWalker.GetFirstChild(leaf) == null) return true;
            if (GridEditor(field) && PlainChatLeaves(field)) return true;
            // GetEnclosingElement identifies the deepest provider that contains the full range.
            // In Chromium, RangeFromChild on this very same static text can return an endpoint
            // *before* a valid selection (notably in the second paragraph). Do not use that
            // second, incompatible coordinate space to validate a provider-owned selection.
            var inside = range.GetEnclosingElement();
            if (inside == null) return false;
            var walker = TreeWalker.RawViewWalker;
            if (inside.Current.ControlType == ControlType.Text)
            {
                if (!String.IsNullOrEmpty(inside.Current.ClassName) || walker.GetFirstChild(inside) != null) return false;
                paragraph = walker.GetParent(inside);
                if (paragraph != null && Automation.Compare(paragraph, field)) return true;
            }
            else
            {
                paragraph = inside;
                if (paragraph.Current.ControlType != ControlType.Group || !PlainChatLeaves(paragraph))
                    return false;
            }
            return paragraph != null && paragraph.Current.ControlType == ControlType.Group &&
                PlainParagraphStyle(paragraph.Current.ClassName) && Automation.Compare(walker.GetParent(paragraph), field);
        }

        bool ReplaceChromeSelection(Target target, AutomationElement field, TextPattern provider, TextPatternRange original,
            TextPatternRange range, Change change, bool auto)
        {
            uint tick;
            if (!ChatInputTick(out tick) || !NoPacketModifiers() || !SimpleChatCharacters(change.Before) ||
                !SimpleChatCharacters(change.After) || change.CaretBack < 0 || change.CaretBack > change.After.Length ||
                !CanAccessBoundField(target, field, auto) || !CanTypeInChatRange(field, range)) return false;
            object readOnly = range.GetAttributeValue(TextPattern.IsReadOnlyAttribute);
            if (readOnly is bool && (bool)readOnly) return false;
            bool selected = original.CompareEndpoints(TextPatternRangeEndpoint.Start, original, TextPatternRangeEndpoint.End) != 0;
            if (selected && !original.Compare(range)) return false;
            int right = 0;
            if (!selected)
            {
                if (original.CompareEndpoints(TextPatternRangeEndpoint.Start, range, TextPatternRangeEndpoint.Start) < 0 ||
                    original.CompareEndpoints(TextPatternRangeEndpoint.Start, range, TextPatternRangeEndpoint.End) > 0) return false;
                var suffix = range.Clone();
                suffix.MoveEndpointByRange(TextPatternRangeEndpoint.Start, original, TextPatternRangeEndpoint.End);
                if (!CanAccessBoundField(target, field, auto)) return false;
                string trailing = suffix.GetText(change.Before.Length + 1);
                if (trailing == null || !change.Before.EndsWith(trailing, StringComparison.Ordinal)) return false;
                right = trailing.Length;
            }
            var keys = new List<PacketInput>();
            if (!selected)
            {
                for (int i = 0; i < right; i++) PacketPress(keys, 0x27, 0, 1);
                PacketKey(keys, 0xA0, 0x2A, 0);
                for (int i = 0; i < change.Before.Length; i++) PacketPress(keys, 0x25, 0, 1);
                PacketKey(keys, 0xA0, 0x2A, 2);
            }
            foreach (char c in change.After) PacketPress(keys, 0, c, 4);
            for (int i = 0; i < change.CaretBack; i++) PacketPress(keys, 0x25, 0, 1);
            var inputs = keys.ToArray();
            int end;
            if (BoundOffset(target, field, provider, range, TextPatternRangeEndpoint.End, auto, out end)) target.EndPosition = end;
            else if (!target.IsUndo) CaptureUndoPosition(target, field, range);
            if (!CanAccessBoundField(target, field, auto) || range.GetText(change.Before.Length + 1) != change.Before) return false;
            var now = provider.GetSelection();
            if (now.Length != 1 || !now[0].Compare(original) || !NoPacketModifiers() ||
                !CanAccessBoundField(target, field, auto) || !SameChatInput(tick)) return false;
            return DeliverCorrection(target, inputs, change, auto, tick, delegate { return SamePublicChatEditor(target, field); });
        }

        bool DeliverCorrection(Target target, PacketInput[] inputs, Change change, bool auto, uint tick, Func<bool> verifyField)
        {
            IntPtr layout = change.RestoreLayout != IntPtr.Zero ? change.RestoreLayout :
                change.SwitchLayout ? InputNative.FindLayout(change.ToRussian) : IntPtr.Zero;
            var gate = new KeyDelivery { Window = target.Window, Focus = target.Focus, Thread = target.Thread, Process = target.Process,
                Total = inputs.Length, RequestedLayout = layout,
                Revision = target.InputRevision ?? Volatile.Read(ref inputRevision) };
            if (Interlocked.CompareExchange(ref delivery, gate, null) != null) return false;
            try
            {
                if (!verifyField() || !Eligible(target, auto) || !target.IsCurrent() ||
                    !NoPacketModifiers() || !SameChatInput(tick)) return false;
                target.WriteAttempted = true;
                uint sent = SendInput((uint)inputs.Length, inputs, Marshal.SizeOf(typeof(PacketInput)));
                // SendInput submits the batch in order. Let the hook finish checking it before
                // removing the marker context, including when a user immediately continues typing.
                WaitForPacketHook(gate, sent);
                if (Volatile.Read(ref gate.ShiftDown) != 0)
                {
                    // A partially submitted batch may end after our Shift down and before its up.
                    // Only release the marked modifier that our own hook actually passed through.
                    Volatile.Write(ref gate.Cancelled, 1);
                    var release = new List<PacketInput>(1);
                    PacketKey(release, 0xA0, 0x2A, 2);
                    uint released = SendInput(1, release.ToArray(), Marshal.SizeOf(typeof(PacketInput)));
                    WaitForPacketHook(gate, sent + released);
                }
                return sent == (uint)inputs.Length && Volatile.Read(ref gate.Seen) == inputs.Length &&
                    Volatile.Read(ref gate.Cancelled) == 0;
            }
            finally { Interlocked.CompareExchange(ref delivery, null, gate); }
        }
    }
}
