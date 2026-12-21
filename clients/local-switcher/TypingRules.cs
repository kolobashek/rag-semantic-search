using System;
using System.Collections.Generic;
using System.Text.RegularExpressions;

namespace LocalSwitcher
{
    internal static class TypingRules
    {
        private static readonly HashSet<string> Abbreviations = new HashSet<string>(
            "г ул им рис стр ст п пр тел руб коп напр т.д т.п т.е т.к т.н mr mrs ms dr prof vs etc e.g i.e no inc fig".Split(' '),
            StringComparer.OrdinalIgnoreCase);
        private static readonly HashSet<string> Durations = new HashSet<string>(
            "дня недели месяца года часа минуты секунды суток полугода квартала".Split(' '), StringComparer.OrdinalIgnoreCase);
        private static readonly HashSet<string> Participles = new HashSet<string>(
            "been done known seen gone said taken written".Split(' '), StringComparer.OrdinalIgnoreCase);
        private static readonly HashSet<string> Commands = new HashSet<string>(
            "git cd ls sudo pip npm curl echo rg node python select return foreach var const def".Split(' '), StringComparer.Ordinal);
        private static readonly Regex RussianDuration = Phrase(@"в[ \t]+(?<change>течении)[ \t]+\p{L}+");
        private static readonly Regex RussianAccording = Phrase(@"согласно[ \t]+(?<change>\p{L}+)");
        private static readonly Dictionary<string, string> AccordingForms = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase) {
            { "приказа", "приказу" }, { "распоряжения", "распоряжению" }, { "документа", "документу" },
            { "договора", "договору" }, { "устава", "уставу" }, { "графика", "графику" },
            { "плана", "плану" }, { "регламента", "регламенту" }, { "пункта", "пункту" }
        };
        private static readonly Regex EnglishModal = Phrase(
            @"(?:should|could|would|might|must)[ \t]+(?<change>of)[ \t]+\p{L}+");
        private static readonly char[] CodeMarks = { '=', '{', '}', '[', ']', '`' };

        private static Regex Phrase(string words)
        {
            return new Regex(@"(?<![\p{L}\p{N}_])" + words + @"\z",
                RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);
        }

        internal static string Format(string text, bool trueStart, bool letterInput, bool doubleSpace, Preferences preferences)
        {
            return Format(text, trueStart, letterInput, doubleSpace, preferences, false);
        }

        internal static string Format(string text, bool trueStart, bool letterInput, bool doubleSpace,
            Preferences preferences, bool skipCapitalization)
        {
            if (string.IsNullOrEmpty(text) || preferences == null) return text;
            bool period = preferences.DoubleSpacePeriod && doubleSpace && EndsWithWordAndTwoSpaces(text);
            int end = text.Length;
            if (!letterInput)
            {
                while (end > 0 && text[end - 1] == ' ') end--;
                while (end > 0 && IsClosingMark(text[end - 1])) end--;
            }
            if (end == 0 || !char.IsLetterOrDigit(text[end - 1])) return text;
            int start = end;
            while (start > 0 && !char.IsWhiteSpace(text[start - 1])) start--;
            int lineStart = start;
            while (lineStart > 0 && text[lineStart - 1] != '\r' && text[lineStart - 1] != '\n') lineStart--;
            if (IsCodeLine(text, lineStart, end)) return text;
            while (start < end && IsOpeningMark(text[start])) start++;
            if (start == end) return text;
            string word = text.Substring(start, end - start);
            bool plain = IsPlainToken(word);
            if (preferences.CapitalizeSentences && !skipCapitalization && plain && char.IsLower(word[0])
                && StartsSentence(text, start, trueStart) && MayCapitalize(word, letterInput)
                && !Excluded(preferences.Words, word, letterInput))
                text = text.Substring(0, start) + char.ToUpperInvariant(word[0]) + text.Substring(start + 1);
            if (preferences.Grammar && !letterInput && plain)
                text = CorrectPhrase(text, end, word, preferences.Words);
            if (period && plain && !IsMixedCaseIdentifier(word))
                text = text.Substring(0, text.Length - 2) + ". ";
            return text;
        }

        private static bool EndsWithWordAndTwoSpaces(string text)
        {
            return text.Length >= 3 && text.EndsWith("  ", StringComparison.Ordinal)
                && char.IsLetterOrDigit(text[text.Length - 3]);
        }

        private static bool IsPlainToken(string word)
        {
            bool letters = false, digits = false;
            for (int i = 0; i < word.Length; i++)
            {
                char ch = word[i];
                if (char.IsLetter(ch)) letters = true;
                else if (char.IsDigit(ch)) digits = true;
                else if (IsApostrophe(ch) && i > 0 && i < word.Length - 1
                    && char.IsLetter(word[i - 1]) && char.IsLetter(word[i + 1])) continue;
                else return false;
            }
            return !(digits && letters);
        }

        private static bool IsCodeLine(string text, int start, int end)
        {
            if (text[start] == '\t' || (end - start >= 4 && text.Substring(start, 4) == "    ")) return true;
            int space = text.IndexOf(' ', start, end - start);
            if (space > start && space - start <= 7 && Commands.Contains(text.Substring(start, space - start))) return true;
            return text.IndexOfAny(CodeMarks, start, end - start) >= 0;
        }

        private static bool IsMixedCaseIdentifier(string word)
        {
            if (!char.IsLower(word[0])) return false;
            foreach (char ch in word) if (char.IsUpper(ch)) return true;
            return false;
        }

        private static bool MayCapitalize(string word, bool letterInput)
        {
            bool latin = word[0] >= 'a' && word[0] <= 'z';
            bool russian = (word[0] >= 'а' && word[0] <= 'я') || word[0] == 'ё';
            if (!latin && !russian) return false;
            foreach (char ch in word)
            {
                if (latin && IsApostrophe(ch)) continue;
                if (latin && (ch < 'a' || ch > 'z')) return false;
                if (russian && ((ch < 'а' || ch > 'я') && ch != 'ё')) return false;
            }
            if (latin && LayoutEngine.IsTechnicalEnglish(word)) return false;
            // Wait for enough evidence before capitalizing Latin input. A lone "h"
            // may become an address, "a" may become "api".
            if (letterInput && latin) return word.Length >= 3 && LayoutEngine.IsDictionaryWord(word.Replace('’', '\''), false, false);
            return true;
        }

        private static bool StartsSentence(string text, int start, bool trueStart)
        {
            int i = start;
            while (i > 0 && IsOpeningMark(text[i - 1])) i--;
            if (i == 0) return trueStart;
            if (!char.IsWhiteSpace(text[i - 1])) return false;
            while (i > 0 && (text[i - 1] == ' ' || text[i - 1] == '\t')) i--;
            if (i == 0) return trueStart;
            char preceding = text[i - 1];
            if (preceding == '\n' || preceding == '\r') return true;
            while (i > 0 && IsClosingQuote(text[i - 1])) i--;
            if (i == 0) return false;
            preceding = text[i - 1];
            if (preceding == '!' || preceding == '?' || preceding == '…') return true;
            if (preceding != '.') return false;
            if (i >= 3 && text[i - 2] == '.' && text[i - 3] == '.') return true;
            int beforeDot = i - 1;
            int token = beforeDot;
            while (token > 0 && (char.IsLetter(text[token - 1]) || text[token - 1] == '.')) token--;
            string previous = text.Substring(token, beforeDot - token);
            return previous.Length != 1 && !Abbreviations.Contains(previous);
        }

        private static bool IsApostrophe(char ch) { return ch == '\'' || ch == '’'; }
        private static bool IsOpeningMark(char ch) { return ch == '«' || ch == '“' || ch == '"' || ch == '('; }
        private static bool IsClosingQuote(char ch) { return ch == '»' || ch == '”' || ch == '"' || ch == ')'; }
        private static bool IsClosingMark(char ch)
        {
            return IsClosingQuote(ch) || ch == '.' || ch == ',' || ch == '!' || ch == '?' || ch == ':' || ch == ';' || ch == '…';
        }

        private sealed class ExceptionIndex
        {
            internal readonly string[] Source, Sorted;
            internal ExceptionIndex(string[] words)
            {
                Source = words;
                Sorted = (string[])words.Clone();
                Array.Sort(Sorted, StringComparer.OrdinalIgnoreCase);
            }
        }
        private static volatile ExceptionIndex lastExceptions;

        private static bool Excluded(string[] words, string word, bool includePrefixes)
        {
            if (words == null || words.Length == 0) return false;
            // Saving preferences replaces its word array. Only this read-only index
            // contains configured exceptions, never text typed into applications.
            ExceptionIndex index = lastExceptions;
            if (index == null || !ReferenceEquals(index.Source, words))
                lastExceptions = index = new ExceptionIndex(words);
            int position = Array.BinarySearch(index.Sorted, word, StringComparer.OrdinalIgnoreCase);
            if (position >= 0) return true;
            int next = ~position;
            return includePrefixes && next < index.Sorted.Length && index.Sorted[next] != null
                && index.Sorted[next].StartsWith(word, StringComparison.OrdinalIgnoreCase);
        }

        private static string CorrectPhrase(string text, int end, string lastWord, string[] exceptions)
        {
            Regex pattern;
            string replacement;
            if (Durations.Contains(lastWord)) { pattern = RussianDuration; replacement = "течение"; }
            else if (Participles.Contains(lastWord)) { pattern = EnglishModal; replacement = "have"; }
            else if (AccordingForms.TryGetValue(lastWord, out replacement)) pattern = RussianAccording;
            else return text;
            Match match = pattern.Match(text.Substring(0, end));
            if (!match.Success) return text;
            Group change = match.Groups["change"];
            string word = change.Value;
            if (Excluded(exceptions, word, false) || Excluded(exceptions, replacement, false)
                || Excluded(exceptions, lastWord, false)) return text;
            if (word == word.ToUpperInvariant()) replacement = replacement.ToUpperInvariant();
            else if (char.IsUpper(word[0]) && word.Substring(1) == word.Substring(1).ToLowerInvariant())
                replacement = char.ToUpperInvariant(replacement[0]) + replacement.Substring(1);
            else if (word != word.ToLowerInvariant()) return text;
            return text.Substring(0, change.Index) + replacement + text.Substring(change.Index + change.Length);
        }
    }
}
