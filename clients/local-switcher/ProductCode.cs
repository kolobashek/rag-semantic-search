using System;

namespace LocalSwitcher
{
    public sealed partial class InputController
    {
        // A single letter followed by a short number. Do not treat paths, SKU
        // strings with punctuation, abbreviations or a number alone as words.
        static string ConvertCode(string word, out bool toRussian)
        {
            toRussian = false;
            if (word.Length < 2 || word.Length > 5) return null;
            for (int i = 1; i < word.Length; i++)
                if (word[i] < '0' || word[i] > '9') return null;
            if (!Direction(word, out toRussian)) return null;
            string converted = LayoutEngine.ConvertWord(word, toRussian);
            return Char.IsLetter(converted[0]) && converted != word ? converted : null;
        }

        static bool ModelStrokes(int count, ulong spaces, int length)
        {
            // The immediately preceding delimiter and all the characters of
            // the model must belong to this uninterrupted sequence of keys.
            if (length < 2 || length > 5 || count <= length + 1) return false;
            ulong boundary = 1UL << length;
            return (spaces & (boundary * 2 - 1)) == boundary;
        }

        static Change SearchModel(string text, bool truncated, int count, ulong spaces)
        {
            if (String.IsNullOrEmpty(text) || !PlainSearchQuery(text)) return null;
            int split = text.LastIndexOf(' ');
            if (split < 4 || !ModelStrokes(count, spaces, text.Length - split - 1)) return null;
            string code = text.Substring(split + 1);
            bool latin;
            string mapped = ConvertCode(code, out latin);
            if (mapped == null || CorrectionOptions.HasWordOverride(code) || CorrectionOptions.HasWordOverride(mapped)) return null;

            int start = text.LastIndexOf(' ', split - 1) + 1;
            if (split - start < 4 || (start == 0 && truncated) || text.Length - start > count ||
                LayoutEngine.IsCommandContext(text, split)) return null;
            string word = text.Substring(start, split - start);
            if (CorrectionOptions.HasWordOverride(word)) return null;
            string name = word;
            bool russian;
            if (!SingleManualScript(word, out russian) || russian)
            {
                var previous = CompletedLayout(text, start, split, truncated, true);
                if (previous == null || previous.ToRussian || previous.Before != word) return null;
                name = previous.After;
            }
            if (!SingleManualScript(name, out russian) || russian ||
                !LayoutEngine.IsDictionaryWord(name.ToLowerInvariant(), false, true) ||
                CorrectionOptions.HasWordOverride(name)) return null;

            // Keep a Latin code, even when it happens to look like Cyrillic.
            // When the brand already reached the editor, replace only the code.
            string model = latin ? code : mapped;
            if (name == word && model == code) return null;
            return new Change {
                Before = name == word ? code : text.Substring(start),
                After = name == word ? model : name + " " + model,
                ToRussian = false, SwitchLayout = true
            };
        }
    }
}
