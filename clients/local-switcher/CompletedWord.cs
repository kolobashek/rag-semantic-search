using System;
using System.Collections.Generic;

namespace LocalSwitcher
{
    public sealed partial class InputController
    {
        static readonly HashSet<string> AfterRussianU = new HashSet<string>(
            new[] { "меня", "тебя", "нее", "неё", "него", "нас", "вас", "них" }, StringComparer.OrdinalIgnoreCase);

        // The two words jointly identify the Russian preposition and pronoun.
        // A single Latin E or an isolated short token is ambiguous.
        static Change RussianPronounPhrase(string text, int start, int end, bool truncated)
        {
            int space = start - 1;
            if (space < 1 || text[space] != ' ') return null;
            int first = space - 1;
            char lead = text[first];
            if (lead != 'E' && lead != 'e' && lead != 'У' && lead != 'у') return null;
            if (first == 0 ? truncated : !char.IsWhiteSpace(text[first - 1])) return null;
            string original = text.Substring(start, end - start);
            string pronoun = LayoutEngine.ConvertWord(original, true);
            if (!AfterRussianU.Contains(pronoun) || pronoun == original || !char.IsLower(original[0])) return null;
            if (CorrectionOptions.HasWordOverride(lead.ToString()) || CorrectionOptions.HasWordOverride(original) ||
                CorrectionOptions.HasWordOverride(pronoun) || CorrectionOptions.HasWordOverride("у") ||
                CorrectionOptions.HasWordOverride("неё") && pronoun == "нее") return null;
            if (pronoun == "нее" && CorrectionOptions.Current.UseYo) pronoun = "неё";
            return new Change { Before = text.Substring(first, end - first),
                After = (char.IsUpper(lead) ? "У " : "у ") + pronoun, SwitchLayout = true, ToRussian = true };
        }

        static Change CompletedLayout(string text, int start, int end, bool truncated, bool includeSingleScript)
        {
            if (end <= start || (start == 0 && truncated) || LayoutEngine.IsCommandContext(text, start)) return null;
            var phrase = RussianPronounPhrase(text, start, end, truncated);
            if (phrase != null) return phrase;
            string word = text.Substring(start, end - start);
            if (CorrectionOptions.HasWordOverride(word)) return null;
            bool toRussian;
            string replacement = LayoutEngine.CompleteMixedWord(word, out toRussian);
            if (replacement == null && includeSingleScript && Direction(word, out toRussian))
            {
                bool changeLayout;
                replacement = CorrectionOptions.AutomaticReplacement(word, toRussian, true, out changeLayout);
            }
            if (replacement == null || CorrectionOptions.HasWordOverride(replacement)) return null;
            return new Change { Before = word, After = replacement, SwitchLayout = true, ToRussian = toRussian };
        }

        static Change ContextAtBoundary(string text, bool truncated)
        {
            if (string.IsNullOrEmpty(text) || text[text.Length - 1] != ' ') return null;
            int end = text.Length;
            while (end > 0 && text[end - 1] == ' ') end--;
            int start = end;
            while (start > 0 && !char.IsWhiteSpace(text[start - 1])) start--;
            var change = CompletedLayout(text, start, end, truncated, false);
            if (change == null) return null;
            string tail = text.Substring(end);
            change.Before += tail;
            change.After += tail;
            return change;
        }
    }
}
