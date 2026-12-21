using System;
using System.Windows.Automation;

namespace LocalSwitcher
{
    public sealed partial class InputController
    {
        internal bool PhoneTyping { get; set; }
        bool spaceHeld, recentModel;
        uint lastSpaceAt, burstTime;
        int burstLength, burstMouseX, burstMouseY;
        ulong burstSpaces;
        IntPtr burstFocus, burstWindow;
        Target lastSpace;

        void ResetTyping()
        {
            burstLength = 0;
            recentModel = false;
            spaceHeld = false;
            lastSpace = null;
        }

        void RecordStroke(Target target, uint time, bool space)
        {
            var mouse = System.Windows.Forms.Cursor.Position;
            if (burstFocus != target.Focus || burstWindow != target.Window || unchecked(time - burstTime) > 750 ||
                mouse.X != burstMouseX || mouse.Y != burstMouseY)
                burstLength = 0;
            target.FastBurst = burstLength >= 2 && unchecked(time - burstTime) <= 45;
            burstMouseX = mouse.X; burstMouseY = mouse.Y;
            burstFocus = target.Focus;
            burstWindow = target.Window;
            burstTime = time;
            // Only stroke counts and space positions. Letters are read from a verified editable field.
            target.BurstSpaces = burstSpaces = (burstSpaces << 1) | (space ? 1UL : 0UL);
            target.BurstLength = burstLength = Math.Min(64, burstLength + 1);
        }

        static bool LetterKey(uint key)
        {
            // Includes OEM keys occupied by letters on a standard Russian keyboard.
            return (key >= 0x41 && key <= 0x5A) || (key >= 0xBA && key <= 0xC0) || (key >= 0xDB && key <= 0xDE);
        }

        void HandleTypingKey(uint key, uint time)
        {
            if (manualPending) return;
            bool afterModel = recentModel;
            recentModel = false;
            if (!automatic || ShortcutModifierDown())
            {
                Cancel();
                ResetTyping();
                return;
            }
            if (key == 0x20)
            {
                bool freshSpace = !spaceHeld;
                spaceHeld = true;
                if (!Schedule(false)) { lastSpace = null; return; }
                RecordStroke(pending, time, true);
                pending.SpaceAfterModel = afterModel && pending.BurstLength > 1;
                if (PhoneTyping && CorrectionOptions.Current.DoubleSpacePeriod && freshSpace && lastSpace != null
                    && unchecked(time - lastSpaceAt) <= 650 && lastSpace.Window == pending.Window && lastSpace.Focus == pending.Focus)
                    pending.TwoSpaces = true;
                lastSpace = freshSpace ? pending : null;
                lastSpaceAt = time;
                return;
            }
            lastSpace = null;
            if (LetterKey(key))
            {
                if (Schedule(false)) { RecordStroke(pending, time, false); pending.LetterInput = true; return; }
            }
            if (((key >= 0x30 && key <= 0x39) || (key >= 0x60 && key <= 0x69)) &&
                burstLength >= 6 && (burstSpaces & 31) != 0 && IsChromiumFrame(burstWindow) && Schedule(false))
            {
                RecordStroke(pending, time, false);
                for (int length = 2; length <= 5; length++)
                    if (ModelStrokes(pending.BurstLength, pending.BurstSpaces, length))
                    {
                        recentModel = pending.ModelInput = true;
                        pending.FastBurst = true;
                        return;
                    }
            }
            burstLength = 0;
            if (pending != null) Cancel();
        }

        static bool PlainSearchQuery(string text)
        {
            // The browser toolbar accepts both free text and addresses. Keep URLs, paths,
            // emails and file names intact, including when the caret precedes the suffix.
            foreach (char ch in text)
                if (!char.IsLetterOrDigit(ch) && ch != ' ' && ch != '-' && ch != ',') return false;
            return true;
        }

        static bool IsProseField(Target target, AutomationElement field)
        {
            if (target.IsUndo || !CorrectionOptions.Current.Automatic) return false;
            var info = field.Current;
            if (info.ControlType == ControlType.ComboBox || GridEditor(field))
            {
                target.LayoutOnly = true;
                return false;
            }
            if (IsYandexSearchBar(target, field))
            {
                target.BrowserSearchBar = true;
                target.LayoutOnly = true;
                return false;
            }
            string process = ApplicationCatalog.ExecutableKeyForWindow(target.Window);
            if (String.Equals(process, "exe:systemsettings.exe", StringComparison.OrdinalIgnoreCase) ||
                info.AutomationId.StartsWith("SystemSettings_", StringComparison.OrdinalIgnoreCase))
            {
                target.LayoutOnly = true;
                return false;
            }
            string description = (info.AutomationId + " " + info.ClassName + " " + info.Name).ToLowerInvariant();
            foreach (string marker in NonProseFields)
                if (description.IndexOf(marker, StringComparison.Ordinal) >= 0)
                {
                    target.LayoutOnly = true;
                    target.NoLiveLayout = Array.IndexOf(SearchFields, marker) == -1;
                    return false;
                }
            return info.ControlType == ControlType.Document || info.ControlType == ControlType.Edit;
        }

        static readonly string[] NonProseFields = {
            "address", "адрес", "omnibox", "urlbar", "filename", "имя файла", "username",
            "password", "пароль", "командная строка", "command line", "search", "поиск", "найти", "искать"
        };
        static readonly string[] SearchFields = { "search", "поиск", "найти", "искать" };

        Change PlanForField(Target target, string text, bool selection, bool truncated, bool paragraphStart,
                            bool auto, bool prose)
        {
            if (target.IsUndo) return PlanUndo(target, text, selection, target.EndPosition, target.AutomationField);
            bool skipLayout;
            bool skipCapital = SuppressCapitalization(target, text, selection, out skipLayout);
            if (auto && (target.ModelInput || target.SpaceAfterModel))
            {
                Change model = null;
                if (!selection && !skipLayout && target.LayoutOnly && !target.NoLiveLayout)
                {
                    if (target.ModelInput)
                        model = SearchModel(text, truncated, target.BurstLength, target.BurstSpaces);
                    else if (text.EndsWith(" ", StringComparison.Ordinal))
                    {
                        model = SearchModel(text.Substring(0, text.Length - 1), truncated,
                            target.BurstLength - 1, target.BurstSpaces >> 1);
                        if (model != null) { model.Before += " "; model.After += " "; }
                    }
                    if (model != null && target.PreserveLayout) model.SwitchLayout = false;
                }
                if (target.ModelInput || model != null) return model;
            }
            Change word = auto && skipLayout ? null : target.LetterInput
                ? (auto && !target.NoLiveLayout ? PlanLiveWord(text, selection, truncated) : null)
                : Plan(text, selection, truncated, auto, target.LayoutOnly);
            if (auto && !skipLayout && !selection && !target.LetterInput && !target.NoLiveLayout)
                word = ContextAtBoundary(text, truncated) ?? word;
            if (auto && !selection && !skipLayout && !target.NoLiveLayout && target.BurstLength > 1)
                word = RepairBurst(target, text, word, truncated, paragraphStart, prose);
            if (!PhoneTyping || !auto || selection || !prose || string.IsNullOrEmpty(text)) return word;
            // Only inspect the active word at the caret or an actual space boundary. Never round-trip
            // the editor's complete value, which could discard other paragraphs or an edit after the caret.
            if (!target.LetterInput && !text.EndsWith(" ", StringComparison.Ordinal)) return word;
            string amended = word == null ? text : text.Substring(0, text.Length - word.Before.Length) + word.After;
            string formatted = TypingRules.Format(amended, paragraphStart, target.LetterInput, target.TwoSpaces,
                CorrectionOptions.Current, skipCapital);
            if (formatted == amended) return word;
            int common = 0;
            while (common < text.Length && common < formatted.Length && text[common] == formatted[common]) common++;
            if (common >= text.Length || formatted.Length - common == 0) return word;
            return new Change { Before = text.Substring(common), After = formatted.Substring(common),
                ToRussian = word != null && word.ToRussian, SwitchLayout = word != null && word.SwitchLayout };
        }
    }
}
