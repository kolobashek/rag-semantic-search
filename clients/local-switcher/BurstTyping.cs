using System;

namespace LocalSwitcher
{
    public sealed partial class InputController
    {
        Change RepairBurst(Target target, string text, Change current, bool truncated, bool paragraphStart, bool prose)
        {
            if (string.IsNullOrEmpty(text) || target.BurstSpaces == 0) return current;
            // A timer for a space can be superseded by the following key. Recover only complete
            // words whose letters AND following spaces match the uninterrupted recent input.
            int available = Math.Min(text.Length, target.BurstLength), n = 0;
            while (n < available)
            {
                char ch = text[text.Length - 1 - n];
                bool space = (target.BurstSpaces & (1UL << n)) != 0;
                if (space ? ch != ' ' : !char.IsLetter(ch)) break;
                n++;
            }
            int floor = text.Length - n, edge = text.Length, earliest = text.Length;
            while (edge > floor && text[edge - 1] == ' ') edge--;
            while (edge > floor && char.IsLetter(text[edge - 1])) edge--;
            string result = current == null ? text : text.Substring(0, text.Length - current.Before.Length) + current.After;
            if (current != null) earliest = text.Length - current.Before.Length;
            while (edge > floor && text[edge - 1] == ' ')
            {
                while (edge > floor && text[edge - 1] == ' ') edge--;
                int end = edge;
                while (edge > floor && char.IsLetter(text[edge - 1])) edge--;
                if (edge == end || (edge > 0 && !char.IsWhiteSpace(text[edge - 1]))) break;
                if (end > earliest) continue;
                // These words have a real, recently typed delimiter even if the worker only
                // saw the final key of the burst. Apply the same boundary rules as for Space.
                Change older = CompletedLayout(text, edge, end, truncated, true);
                if (older == null) continue;
                edge = end - older.Before.Length;
                string replacement = older.After;
                if (PhoneTyping && prose && CorrectionOptions.Current.CapitalizeSentences)
                {
                    string throughWord = text.Substring(0, edge) + replacement;
                    string capped = TypingRules.Format(throughWord, paragraphStart, true, false, CorrectionOptions.Current);
                    replacement = capped.Substring(edge);
                }
                result = result.Substring(0, edge) + replacement + result.Substring(end);
                earliest = edge;
            }
            if (earliest == text.Length || (current != null && earliest == text.Length - current.Before.Length)) return current;
            return new Change { Before = text.Substring(earliest), After = result.Substring(earliest),
                ToRussian = current != null && current.ToRussian, SwitchLayout = current != null && current.SwitchLayout };
        }
    }
}
