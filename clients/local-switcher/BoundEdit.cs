using System;
using System.Windows.Automation;
using System.Windows.Automation.Text;

namespace LocalSwitcher
{
    public sealed partial class InputController
    {
        const int MaxBoundValue = MaxSelection;

        static bool IsBrowserComboBox(AutomationElement field)
        {
            return field.Current.ControlType == ControlType.ComboBox && IsChromeField(field);
        }

        bool CanAccessBoundField(Target target, AutomationElement field, bool auto)
        {
            return target.AutomationField != null && field != null && Automation.Compare(target.AutomationField, field) &&
                Eligible(target, auto) && StillPublic(target) && Eligible(target, auto);
        }

        static bool PlainBoundedValue(string value)
        {
            return value != null && value.Length <= MaxBoundValue &&
                value.IndexOf('\0') < 0 && value.IndexOf('\uFFFC') < 0;
        }

        bool BoundOffset(Target target, AutomationElement field, TextPattern provider, TextPatternRange range,
                         TextPatternRangeEndpoint endpoint, bool auto, out int offset)
        {
            offset = -1;
            var prefix = provider.DocumentRange.Clone();
            prefix.MoveEndpointByRange(TextPatternRangeEndpoint.End, range, endpoint);
            if (!CanAccessBoundField(target, field, auto)) return false;
            string value = prefix.GetText(MaxBoundValue + 1);
            if (!PlainBoundedValue(value)) return false;
            offset = value.Length;
            return true;
        }

        bool BoundCaretMatches(Target target, AutomationElement originalField, int expected, bool auto)
        {
            var field = target.AutomationField;
            if (expected < 0 || expected > MaxBoundValue || field == null || originalField == null ||
                !Automation.Compare(originalField, field) || !CanAccessBoundField(target, field, auto)) return false;
            object pattern;
            if (!field.TryGetCurrentPattern(TextPattern.Pattern, out pattern)) return false;
            var provider = (TextPattern)pattern;
            var selection = provider.GetSelection();
            if (selection.Length != 1 || selection[0].CompareEndpoints(TextPatternRangeEndpoint.Start, selection[0],
                TextPatternRangeEndpoint.End) != 0) return false;
            int actual;
            return BoundOffset(target, field, provider, selection[0], TextPatternRangeEndpoint.End, auto, out actual) && actual == expected;
        }

        bool SelectBoundCaret(Target target, AutomationElement field, TextPattern provider, string value, int offset, bool auto,
            TextPatternRange textNode = null, uint? inputTick = null)
        {
            var document = textNode ?? provider.DocumentRange;
            var point = document.Clone();
            if (offset == value.Length)
                point.MoveEndpointByRange(TextPatternRangeEndpoint.Start, point, TextPatternRangeEndpoint.End);
            else
            {
                point.MoveEndpointByRange(TextPatternRangeEndpoint.End, point, TextPatternRangeEndpoint.Start);
                if (offset > 0)
                {
                    // Character units can differ from UTF-16 offsets around emoji or combining marks.
                    string prefix = value.Substring(0, offset);
                    point.MoveEndpointByUnit(TextPatternRangeEndpoint.End, TextUnit.Character, offset);
                    if (!CanAccessBoundField(target, field, auto)) return false;
                    if (point.GetText(MaxBoundValue + 1) != prefix)
                    {
                        if (!CanAccessBoundField(target, field, auto)) return false;
                        point = document.FindText(prefix, false, false);
                        if (point == null || point.CompareEndpoints(TextPatternRangeEndpoint.Start, document,
                            TextPatternRangeEndpoint.Start) != 0) return false;
                    }
                    point.MoveEndpointByRange(TextPatternRangeEndpoint.Start, point, TextPatternRangeEndpoint.End);
                }
            }
            if (!CanAccessBoundField(target, field, auto) || (inputTick.HasValue && !SameChatInput(inputTick.Value))) return false;
            point.Select();
            return BoundCaretMatches(target, field, offset, auto);
        }

        bool ReplaceAccessibleText(Target target, AutomationElement field, TextPattern provider, TextPatternRange original,
                                   TextPatternRange targetRange, Change change, bool auto)
        {
            if ((field.Current.ControlType != ControlType.Edit && !IsBrowserComboBox(field)) ||
                provider.SupportedTextSelection == SupportedTextSelection.None ||
                !CanAccessBoundField(target, field, auto)) return false;
            object pattern;
            if (!field.TryGetCurrentPattern(ValuePattern.Pattern, out pattern)) return false;
            var writable = (ValuePattern)pattern;
            if (writable.Current.IsReadOnly || !CanAccessBoundField(target, field, auto)) return false;
            bool chrome = IsChromeField(field);
            if (chrome && KnownParagraphEditor(target, field))
                return ReplaceChromeSelection(target, field, provider, original, targetRange, change, auto);
            string document = provider.DocumentRange.GetText(MaxBoundValue + 1);
            if (!PlainBoundedValue(document) || !CanAccessBoundField(target, field, auto) ||
                writable.Current.Value != document) return false;
            if (auto && target.BrowserSearchBar && !PlainSearchQuery(document)) return false;
            if (chrome && GridEditor(field))
            {
                if (GridFormula(document)) return false;
                // Sheets consumes keyboard edits to maintain its cell model and
                // undo stack. Never replace the entire DOM of that editor.
                if (IsSupportedBrowser(target) && TrustedWebEditor(target, field, false, true))
                    return ReplaceChromeSelection(target, field, provider, original, targetRange, change, auto);
            }
            ChromeShape shape = chrome ? EditorShape(target, field) : ChromeShape.Unsupported;
            if (chrome && !PlainChromeContent(provider, document, shape)) return false;
            int start, end;
            if (!BoundOffset(target, field, provider, targetRange, TextPatternRangeEndpoint.Start, auto, out start) ||
                !BoundOffset(target, field, provider, targetRange, TextPatternRangeEndpoint.End, auto, out end) ||
                end > document.Length || end - start != change.Before.Length ||
                String.CompareOrdinal(document, start, change.Before, 0, change.Before.Length) != 0) return false;
            if (target.ModelInput && end != document.Length) return false;
            string updated = document.Substring(0, start) + change.After + document.Substring(end);
            if (!PlainBoundedValue(updated)) return false;
            int caret = start + change.After.Length - change.CaretBack;
            TextPatternRange searchCaret = null;
            if (shape == ChromeShape.Atomic && caret == end && end < document.Length &&
                change.Before.Length == change.After.Length && IsBrowserComboBox(field))
            {
                // A layout-only replacement keeps the same UTF-16 boundary. Bind the
                // collapsed range to this input while Chromium still exposes the selection.
                searchCaret = targetRange.Clone();
                searchCaret.MoveEndpointByRange(TextPatternRangeEndpoint.Start, searchCaret, TextPatternRangeEndpoint.End);
            }

            var selection = provider.GetSelection();
            if (selection.Length != 1 || !selection[0].Compare(original) || writable.Current.IsReadOnly ||
                (chrome && (EditorShape(target, field) != shape || !PlainChromeContent(provider, document, shape))) ||
                !CanAccessBoundField(target, field, auto) || writable.Current.Value != document ||
                !CanAccessBoundField(target, field, auto)) return false;
            // This provider call addresses the verified element. Focus changes cannot redirect the replacement
            // into a sibling editor behind the same HWND, including when both belong to the same XAML host.
            uint inputTick = 0;
            if (chrome && !ChatInputTick(out inputTick)) return false;
            target.WriteAttempted = true;
            writable.SetValue(updated);
            if (chrome)
            {
                // SetValue already places the caret at the end of plain search
                // inputs. Avoid another asynchronous selection and its delay when
                // the browser has confirmed both the new query and the caret.
                bool atEnd = auto && target.LayoutOnly && shape == ChromeShape.Atomic && caret == updated.Length &&
                    SameChatInput(inputTick) && CanAccessBoundField(target, field, auto) &&
                    writable.Current.Value == updated && BoundCaretMatches(target, field, caret, auto) &&
                    SameChatInput(inputTick);
                if (!atEnd && !RestoreChatCaret(target, field, provider, writable, updated, caret, auto, shape, inputTick,
                    searchCaret, document)) return false;
            }
            else if (!CanAccessBoundField(target, field, auto) || writable.Current.Value != updated ||
                     !SelectBoundCaret(target, field, provider, updated, caret, auto)) return false;
            target.EndPosition = end;
            return true;
        }
    }
}
