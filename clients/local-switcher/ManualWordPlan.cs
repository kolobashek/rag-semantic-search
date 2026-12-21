using System;
using System.Text;
using System.Runtime.InteropServices;
using System.Threading;
using System.Windows.Automation;

namespace LocalSwitcher
{
    public sealed partial class InputController
    {
        private int checkingFirstShift;

        private static bool SameShiftTarget(Target first, Target next)
        {
            if (next == null || first.Window != next.Window || first.Process != next.Process || first.Thread != next.Thread) return false;
            if (first.Focus == next.Focus) return true;
            IntPtr child = first.Focus == first.Window ? next.Focus : next.Focus == first.Window ? first.Focus : IntPtr.Zero;
            return child != IntPtr.Zero && Volatile.Read(ref first.FirstShiftField) != null &&
                IsChromiumFrame(first.Window) &&
                InputNative.ClassName(child) == "Chrome_RenderWidgetHostHWND";
        }

        private void CaptureFirstShiftField(Target first)
        {
            if (!IsChromiumFrame(first.Window) ||
                Interlocked.CompareExchange(ref checkingFirstShift, 1, 0) != 0) return;
            ThreadPool.QueueUserWorkItem(delegate
            {
                try
                {
                    if (disposed || !first.IsCurrent()) return;
                    var field = AutomationElement.FocusedElement;
                    if (field != null && (PublicAutomationField(first, field) || PublicNavigation(first, field)) &&
                        first.IsCurrent() && Automation.Compare(field, AutomationElement.FocusedElement))
                        Volatile.Write(ref first.FirstShiftField, field);
                }
                catch (Exception ex)
                {
                    if (!(ex is ElementNotAvailableException || ex is InvalidOperationException || ex is NotSupportedException || ex is COMException ||
                        ex is UnauthorizedAccessException || ex is TimeoutException || ex is ArgumentException ||
                        ex is NotImplementedException)) throw;
                }
                finally { Interlocked.Exchange(ref checkingFirstShift, 0); }
            });
        }

        private static bool HorizontalSpace(char c)
        {
            return c == '\t' || char.GetUnicodeCategory(c) == System.Globalization.UnicodeCategory.SpaceSeparator;
        }

        private sealed class ManualToken
        {
            public int Start, Split = -1;
            public string Word, Replacement;
            public bool ToRussian, Known, Evidence;
        }

        // A capital at a script boundary can mark a missing space. Both the word on the left
        // and the mapped word on the right must exist in the same language.
        private static string SplitManualWord(string word, out bool russian, out int split)
        {
            russian = false; split = -1;
            int edge = 0;
            for (int i = 1; i < word.Length; i++)
            {
                if (!char.IsUpper(word[i])) continue;
                if (edge != 0) return null;
                edge = i;
            }
            if (edge < 3 || word.Length - edge < 3) return null;
            string left = word.Substring(0, edge), right = word.Substring(edge);
            bool rightRussian;
            if (!SingleManualScript(left, out russian) || !SingleManualScript(right, out rightRussian) || russian == rightRussian ||
                !LayoutEngine.IsDictionaryWord(left.ToLowerInvariant(), russian, false) ||
                LayoutEngine.IsDictionaryWord(right.ToLowerInvariant(), rightRussian, true)) return null;
            string converted = LayoutEngine.ConvertWord(right, russian);
            if (!LayoutEngine.IsDictionaryWord(converted.ToLowerInvariant(), russian, false)) return null;
            split = edge;
            return left + " " + converted;
        }

        private static bool SingleManualScript(string word, out bool russian)
        {
            russian = word.Length > 0 && ((word[0] >= 'А' && word[0] <= 'я') || word[0] == 'ё' || word[0] == 'Ё');
            foreach (char c in word)
            {
                char ch = char.ToLowerInvariant(c);
                if (russian ? ((ch < 'а' || ch > 'я') && ch != 'ё') : (ch < 'a' || ch > 'z')) return false;
            }
            return word.Length > 0;
        }

        private static ManualToken ReadManualToken(string phrase, int start, int end)
        {
            while (start < end && "«“(„".IndexOf(phrase[start]) >= 0) start++;
            int b = end;
            while (b > start && ".,!?…:;»”)]".IndexOf(phrase[b - 1]) >= 0) b--;
            if (b < end && LayoutEngine.IsDictionaryWord(LayoutEngine.ConvertWord(phrase.Substring(start, end - start), true).ToLowerInvariant(), true, false))
                b = end;
            string word = phrase.Substring(start, b - start);
            var token = new ManualToken { Start = start, Word = word };
            if (!Direction(word, out token.ToRussian)) return token;
            bool latin = false, cyrillic = false;
            foreach (char c in word)
            {
                if (c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z') latin = true;
                else if (c >= 'А' && c <= 'я' || c == 'ё' || c == 'Ё') cyrillic = true;
                else if (",.;'[]`".IndexOf(c) < 0) return token;
            }
            if (latin && cyrillic)
            {
                token.Replacement = SplitManualWord(word, out token.ToRussian, out token.Split);
                if (token.Replacement == null) token.Replacement = LayoutEngine.CompleteMixedWord(word, out token.ToRussian);
                token.Evidence = token.Replacement != null;
                return token;
            }
            if (!LayoutEngine.IsNaturalCase(word) || latin && LayoutEngine.IsTechnicalEnglish(word)) return token;
            token.Known = LayoutEngine.IsDictionaryWord(word.ToLowerInvariant(), !token.ToRussian, true);
            token.Replacement = LayoutEngine.ConvertWord(word, token.ToRussian);
            token.Evidence = !token.Known && LayoutEngine.IsDictionaryWord(token.Replacement.ToLowerInvariant(), token.ToRussian, false);
            return token;
        }

        private static string ManualReplacement(string phrase, bool selected, out bool toRussian, out int insertedAt)
        {
            toRussian = false; insertedAt = -1;
            string single = phrase.Trim();
            bool destination;
            string code = ConvertCode(single, out destination);
            if (code != null)
            {
                toRussian = destination;
                return phrase.Replace(single, code);
            }
            var tokens = new System.Collections.Generic.List<ManualToken>();
            bool knownRu = false, knownEn = false, repairRu = false, repairEn = false;
            for (int i = 0; i < phrase.Length;)
            {
                if (char.IsWhiteSpace(phrase[i])) { i++; continue; }
                int start = i;
                while (i < phrase.Length && !char.IsWhiteSpace(phrase[i])) i++;
                var t = ReadManualToken(phrase, start, i);
                if (selected && tokens.Count > 0)
                {
                    var lead = tokens[tokens.Count - 1];
                    string model = ConvertCode(t.Word, out destination);
                    if (model != null && ((lead.Known && lead.ToRussian) || (lead.Evidence && !lead.ToRussian)))
                    {
                        // Preserve a recognized English name when the selection
                        // contains both a brand and its model number.
                        if (lead.Known) lead.Replacement = null;
                        if (!destination) { t.Replacement = model; t.Evidence = true; }
                    }
                    var pronoun = RussianPronounPhrase(phrase, start, i, false);
                    if (pronoun != null && lead.Word.Length == 1 && t.Word.Length == i - start)
                    {
                        lead.Replacement = pronoun.After.Substring(0, 1);
                        t.Replacement = pronoun.After.Substring(2);
                        t.Evidence = lead.Evidence = t.ToRussian = lead.ToRussian = true;
                    }
                }
                tokens.Add(t);
                if (t.Known) { if (t.ToRussian) knownEn = true; else knownRu = true; }
                if (t.Split >= 0) { if (t.ToRussian) knownRu = true; else knownEn = true; }
                if (t.Evidence) { if (t.ToRussian) repairRu = true; else repairEn = true; }
            }
            bool normalize = selected && ((repairRu && !repairEn && knownRu) || (repairEn && !repairRu && knownEn));
            if (selected && knownRu && knownEn && !repairRu && !repairEn) return phrase;
            var result = new StringBuilder(phrase.Length);
            int copied = 0;
            foreach (var t in tokens)
            {
                if (t.Replacement == null || t.Replacement == t.Word || normalize && (!t.Evidence || t.ToRussian != repairRu)) continue;
                result.Append(phrase, copied, t.Start - copied).Append(t.Replacement);
                copied = t.Start + t.Word.Length;
                if (t.Split >= 0) insertedAt = t.Start + t.Split;
                toRussian = t.ToRussian;
            }
            return result.Append(phrase, copied, phrase.Length - copied).ToString();
        }
        private static Change PlanManual(string left, string right, bool selection, bool truncated)
        {
            if (left == null || right == null) return null;
            int start = 0, takeRight = 0;
            if (!selection)
            {
                int end = left.Length;
                while (end > 0 && HorizontalSpace(left[end - 1])) end--;
                start = end;
                while (start > 0 && !char.IsWhiteSpace(left[start - 1])) start--;
                bool hasWord = start != end;
                if (hasWord && truncated && start == 0) return null;
                if (!hasWord) start = left.Length;
                if (left.Length == end || !hasWord)
                    while (takeRight < right.Length && !char.IsWhiteSpace(right[takeRight])) takeRight++;
                int leftWordLength = hasWord ? end - start : 0;
                if (leftWordLength + takeRight > MaxWord) return null;
            }
            string before = left.Substring(start) + right.Substring(0, takeRight);
            bool destination;
            int insertedAt;
            string after = ManualReplacement(before, selection, out destination, out insertedAt);
            if (after == before || after.IndexOf('\0') >= 0) return null;
            return new Change { Before = before, After = after, ToRussian = destination, SwitchLayout = true, RightBefore = takeRight,
                CaretBack = takeRight + (!selection && takeRight > 0 && insertedAt >= before.Length - takeRight ? 1 : 0) };
        }

        Change PlanAtCaret(Target target, string left, string right, bool selection, bool truncated, bool paragraphStart,
                           bool auto, bool prose)
        {
            if (target.IsUndo)
            {
                var previous = RecentChange();
                int back = previous == null ? 0 : previous.CaretBack;
                if (back > right.Length) return null;
                return PlanUndo(target, left + right.Substring(0, back), selection, target.EndPosition, target.AutomationField);
            }
            if (!auto) return PlanManual(left, right, selection, truncated);
            Change planned = PlanForField(target, left, selection, truncated, paragraphStart, true, prose);
            // Avoid leaving a partially converted word on PCs without the destination layout.
            if (planned != null && planned.SwitchLayout && InputNative.FindLayout(planned.ToRussian) == IntPtr.Zero)
                return null;
            return planned;
        }

        private static bool ManualEmptyDocument(string document)
        {
            return document != null && document.Length <= MaxWord &&
                (string.IsNullOrWhiteSpace(document) || document == "\u200B");
        }

        private bool RestoreNativeManualCaret(Target target, Change change, int replaceStart, bool auto)
        {
            int currentStart, currentEnd, ignored;
            int insertedEnd = replaceStart + change.After.Length;
            int caret = insertedEnd - change.CaretBack;
            return replaceStart >= 0 && Eligible(target, auto) && StillPublic(target) &&
                GetSelection(target.Focus, out currentStart, out currentEnd) && currentStart == insertedEnd && currentEnd == insertedEnd &&
                InputNative.Send(target.Focus, 0x00B1, new IntPtr(caret), new IntPtr(caret), out ignored) &&
                GetSelection(target.Focus, out currentStart, out currentEnd) && currentStart == caret && currentEnd == caret;
        }

        private static bool NativeManualRangeMatches(IntPtr edit, int line, int lineStart, int start, int end, string expected)
        {
            int count = end - lineStart, skip = start - lineStart;
            if (count < 1 || count > MaxSelection || skip < 0 || count - skip != expected.Length) return false;
            IntPtr buffer = Marshal.AllocHGlobal(2 * (count + 1));
            try
            {
                Marshal.WriteInt16(buffer, (short)count);
                int read;
                return InputNative.Send(edit, 0x00C4, new IntPtr(line), buffer, out read) && read == count &&
                    Marshal.PtrToStringUni(IntPtr.Add(buffer, 2 * skip), expected.Length) == expected;
            }
            finally { Marshal.FreeHGlobal(buffer); }
        }
    }
}
