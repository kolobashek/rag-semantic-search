using System;
using System.Threading;
using System.Windows.Automation;
using System.Windows.Automation.Text;

namespace LocalSwitcher
{
    public sealed partial class InputController
    {
        const int UndoLifetime = 10000;
        readonly object undoLock = new object();
        UndoRecord lastChange;
        CapitalizationException skippedCapital;
        System.Threading.Timer undoExpiry;
        bool undoKeyHeld;

        sealed class UndoRecord
        {
            public Target Target;
            public string Before, After;
            public int At, NativeCaret, RightBefore, CaretBack;
            public bool LiveLayout;
        }

        sealed class CapitalizationException
        {
            public Target Target;
            public int NativeStart, BoundStart;
            public char Letter;
            public bool SkipLayout;
        }

        static bool UndoModifier(uint key)
        {
            return key == 0x11 || key == 0x12 || (key >= 0xA2 && key <= 0xA5);
        }

        bool HandleUndoKey(uint key, bool up)
        {
            if (key == 8 && undoKeyHeld)
            {
                if (up) undoKeyHeld = false;
                else if (pending != null && pending.IsUndo) pending.InputRevision = Volatile.Read(ref inputRevision);
                return true;
            }
            if (up || UndoModifier(key)) return false;
            bool shift = key == 0x10 || key == 0xA0 || key == 0xA1;
            if (Volatile.Read(ref skippedCapital) != null && key != 0x20 && !shift && !LetterKey(key))
                Volatile.Write(ref skippedCapital, null);
            if (key != 8 || !Down(0x11) || !Down(0x12) || Down(0x10) || Down(0x5B) || Down(0x5C))
            {
                if (Volatile.Read(ref lastChange) != null) ClearUndo();
                return false;
            }

            var record = RecentChange();
            if (record == null || !record.Target.IsCurrent() || !InScope(record.Target.Window)) return false;
            if (record.NativeCaret >= 0 && !NativeCaretMatches(record)) return false;
            if (!Schedule(true)) return false;
            pending.IsUndo = true;
            undoKeyHeld = true;
            return true;
        }

        static bool NativeCaretMatches(UndoRecord record)
        {
            int start, end;
            return GetSelection(record.Target.Focus, out start, out end) && start == end && end == record.NativeCaret;
        }

        UndoRecord RecentChange()
        {
            lock (undoLock)
            {
                if (lastChange != null && unchecked((uint)(Environment.TickCount - lastChange.At)) >= UndoLifetime)
                    lastChange = null;
                return lastChange;
            }
        }

        void ClearUndo()
        {
            lock (undoLock)
            {
                lastChange = null;
                skippedCapital = null;
                if (undoExpiry != null) { undoExpiry.Dispose(); undoExpiry = null; }
            }
        }

        void ExpireUndo(object state)
        {
            lock (undoLock)
            {
                if (lastChange == null) return;
                uint elapsed = unchecked((uint)(Environment.TickCount - lastChange.At));
                if (elapsed < UndoLifetime)
                {
                    if (undoExpiry != null) undoExpiry.Change(UndoLifetime - (int)elapsed, Timeout.Infinite);
                    return;
                }
                ClearUndo();
            }
        }

        static void CaptureUndoPosition(Target target, AutomationElement field, TextPatternRange range)
        {
            // Store a point outside the text being replaced. The provider tracks that point without
            // transferring preceding document content or walking the text all the way to its beginning.
            TextPatternRange point = range.Clone();
            point.MoveEndpointByRange(TextPatternRangeEndpoint.End, point, TextPatternRangeEndpoint.Start);
            int moved = point.MoveEndpointByUnit(TextPatternRangeEndpoint.Start, TextUnit.Character, -1);
            target.UndoAtStart = moved == 0;
            target.UndoAnchor = point;
            target.AutomationField = field;
        }

        static bool SameAutomationStart(Target original, AutomationElement field, int fromCaret)
        {
            if (field == null || original.AutomationField == null ||
                !Automation.Compare(field, original.AutomationField) || original.UndoAnchor == null) return false;
            object pattern;
            if (!field.TryGetCurrentPattern(TextPattern.Pattern, out pattern)) return false;
            var ranges = ((TextPattern)pattern).GetSelection();
            if (ranges.Length != 1) return false;
            var point = ranges[0].Clone();
            if (point.CompareEndpoints(TextPatternRangeEndpoint.Start, point, TextPatternRangeEndpoint.End) != 0 ||
                point.MoveEndpointByUnit(TextPatternRangeEndpoint.Start, TextUnit.Character, -fromCaret) != -fromCaret)
                return false;
            int moved = point.MoveEndpointByUnit(TextPatternRangeEndpoint.Start, TextUnit.Character, -1);
            if (original.UndoAtStart) return moved == 0;
            return moved == -1 && point.CompareEndpoints(TextPatternRangeEndpoint.Start,
                original.UndoAnchor, TextPatternRangeEndpoint.Start) == 0;
        }

        Change PlanUndo(Target target, string text, bool selection, int nativeCaret, AutomationElement element)
        {
            var record = RecentChange();
            if (record == null || selection || text == null || !text.EndsWith(record.After, StringComparison.Ordinal) ||
                target.Focus != record.Target.Focus || target.Window != record.Target.Window ||
                target.Process != record.Target.Process || target.Thread != record.Target.Thread) return null;
            bool matches;
            if (record.NativeCaret >= 0)
                matches = nativeCaret >= 0 ? nativeCaret == record.NativeCaret : NativeCaretMatches(record);
            else if (record.Target.EndPosition >= 0 && record.Target.AutomationField != null)
                matches = BoundCaretMatches(target, record.Target.AutomationField,
                    record.Target.EndPosition - record.Before.Length + record.After.Length - record.CaretBack, false);
            else matches = SameAutomationStart(record.Target, element, record.After.Length - record.CaretBack);
            if (!matches) return null;
            IntPtr layout = record.Target.SourceLayout;
            return new Change { Before = record.After, After = record.Before, RestoreLayout = layout,
                RightBefore = record.CaretBack, CaretBack = record.RightBefore,
                SwitchLayout = layout != IntPtr.Zero && target.SourceLayout != layout };
        }

        bool SuppressCapitalization(Target target, string text, bool selection, out bool skipLayout)
        {
            skipLayout = false;
            CapitalizationException skip = Volatile.Read(ref skippedCapital);
            if (skip == null) return false;
            bool matches = !selection && !string.IsNullOrEmpty(text) && target.Focus == skip.Target.Focus &&
                target.Window == skip.Target.Window && target.Process == skip.Target.Process && target.Thread == skip.Target.Thread;
            int end = text == null ? 0 : text.Length;
            while (end > 0 && !Char.IsLetterOrDigit(text[end - 1])) end--;
            int start = end;
            while (start > 0 && (Char.IsLetter(text[start - 1]) || text[start - 1] == '\'' || text[start - 1] == '’')) start--;
            matches = matches && start < end && text[start] == skip.Letter;
            if (matches)
            {
                int distance = text.Length - start;
                if (skip.NativeStart >= 0) matches = target.EndPosition >= 0 && target.EndPosition - distance == skip.NativeStart;
                else if (skip.BoundStart >= 0) matches = BoundCaretMatches(target, skip.Target.AutomationField, skip.BoundStart + distance, true);
                else matches = SameAutomationStart(skip.Target, target.AutomationField, distance);
            }
            if (!matches || end != text.Length) Interlocked.CompareExchange(ref skippedCapital, null, skip);
            skipLayout = matches && skip.SkipLayout;
            return matches;
        }

        void RememberChange(Target target, Change change, bool auto)
        {
            if (target.IsUndo)
            {
                var previous = RecentChange();
                ClearUndo();
                if (previous != null && previous.Before.Length > 0 && previous.After.Length > 0 &&
                    (previous.LiveLayout || (Char.IsLower(previous.Before[0]) && Char.ToUpperInvariant(previous.Before[0]) == previous.After[0])))
                {
                    Volatile.Write(ref skippedCapital, new CapitalizationException { Target = previous.Target,
                        Letter = previous.Before[0], SkipLayout = previous.LiveLayout,
                        NativeStart = previous.NativeCaret < 0 ? -1 : previous.NativeCaret - previous.After.Length,
                        BoundStart = previous.Target.AutomationField != null && previous.Target.EndPosition >= 0 ?
                            previous.Target.EndPosition - previous.Before.Length : -1 });
                }
                return;
            }
            if (change.Before.Length > MaxSelection || change.After.Length > MaxSelection) { ClearUndo(); return; }
            // Both native indices are UTF-16 offsets. UIA changes keep their provider's own text range.
            int caret = target.AutomationField == null && target.EndPosition >= 0
                ? target.EndPosition - change.Before.Length + change.After.Length - change.CaretBack : -1;
            if (caret < 0 && target.UndoAnchor == null && (target.AutomationField == null || target.EndPosition < 0)) { ClearUndo(); return; }
            lock (undoLock)
            {
                if (disposed || (target.InputRevision.HasValue && target.InputRevision.Value != Volatile.Read(ref inputRevision))) return;
                lastChange = new UndoRecord { Target = target, Before = change.Before, After = change.After,
                    At = Environment.TickCount, NativeCaret = caret, RightBefore = change.RightBefore, CaretBack = change.CaretBack,
                    LiveLayout = auto && target.LetterInput && change.SwitchLayout };
                if (undoExpiry == null) undoExpiry = new System.Threading.Timer(ExpireUndo, null, UndoLifetime, Timeout.Infinite);
                else undoExpiry.Change(UndoLifetime, Timeout.Infinite);
            }
        }
    }
}
