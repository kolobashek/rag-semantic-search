using System.IO;
using System.Windows.Forms;

namespace LocalSwitcher
{
    internal static partial class IntegrationTest
    {
        static void PressLetter(Form form, TextBox edit, Keys key)
        {
            // The test needs a lowercase physical input even if Caps Lock is already on.
            if (Control.IsKeyLocked(Keys.CapsLock))
                Type(form, edit, Key(Keys.LShiftKey, false), Key(key, false), Key(key, true), Key(Keys.LShiftKey, true));
            else Type(form, edit, Key(key, false), Key(key, true));
        }

        static void TwoSpaces(Form form, TextBox edit)
        {
            Type(form, edit, Key(Keys.Space, false), Key(Keys.Space, true),
                             Key(Keys.Space, false), Key(Keys.Space, true));
        }

        static void UndoCorrection(Form form, TextBox edit)
        {
            Type(form, edit, Key(Keys.ControlKey, false), Key(Keys.Menu, false),
                 Key(Keys.Back, false), Key(Keys.Back, true), Key(Keys.Menu, true), Key(Keys.ControlKey, true));
        }

        static void EndOfText(Form form, TextBox field, string text, int locale)
        {
            Prepare(form, field, text, text.Length, 0, locale);
        }

        internal static int CheckPhoneInput(StreamWriter report, Form form, TextBox edit, InputController controller)
        {
            const int ru = 0x419, en = 0x409;
            const string grammar = "Он был в течении дня";
            const string typo = "Он ответил сегодян";
            const string wrongLayout = "Сообщение: ghbdtn";
            Preferences previous = CorrectionOptions.Current;
            bool phone = controller.PhoneTyping, automatic = controller.Automatic;
            System.IntPtr scope = controller.ScopeWindow;
            int failures = 0;
            var enabled = new Preferences { CapitalizeSentences = true, DoubleSpacePeriod = true, Grammar = true };
            try
            {
                controller.ScopeWindow = form.Handle;
                controller.Automatic = true;
                CorrectionOptions.Apply(enabled);
                controller.PhoneTyping = false;
                EndOfText(form, edit, "", ru);
                PressLetter(form, edit, Keys.G);
                if (!Verify(report, "Typing baseline: physical G on Russian layout", form, edit, "п", ru)) failures++;

                controller.PhoneTyping = true;
                EndOfText(form, edit, "", ru);
                PressLetter(form, edit, Keys.G);
                if (!Verify(report, "First Russian letter capitalized without a delimiter", form, edit, "П", ru)) failures++;
                UndoCorrection(form, edit);
                if (!Verify(report, "Undo capitalized letter", form, edit, "п", ru)) failures++;
                PressLetter(form, edit, Keys.H);
                PressLetter(form, edit, Keys.B);
                PressLetter(form, edit, Keys.D);
                PressLetter(form, edit, Keys.T);
                PressLetter(form, edit, Keys.N);
                Space(form, edit);
                if (!Verify(report, "Finishing a word preserves explicitly undone lowercase", form, edit, "привет ", ru)) failures++;

                EndOfText(form, edit, "Готово", ru);
                TwoSpaces(form, edit);
                if (!Verify(report, "Rapid double space inserts period and space", form, edit, "Готово. ", ru)) failures++;
                UndoCorrection(form, edit);
                if (!Verify(report, "Undo period restores both spaces", form, edit, "Готово  ", ru)) failures++;

                EndOfText(form, edit, "Готово", ru);
                TwoSpaces(form, edit);
                if (!Verify(report, "Repeat double space before next sentence", form, edit, "Готово. ", ru)) failures++;
                PressLetter(form, edit, Keys.L);
                if (!Verify(report, "First letter after double-space period", form, edit, "Готово. Д", ru)) failures++;

                EndOfText(form, edit, grammar, ru);
                Space(form, edit);
                if (!Verify(report, "Russian grammar at word boundary", form, edit, "Он был в течение дня ", ru)) failures++;
                UndoCorrection(form, edit);
                if (!Verify(report, "Undo grammar preserves original phrase", form, edit, grammar + " ", ru)) failures++;

                EndOfText(form, edit, typo, ru);
                Space(form, edit);
                if (!Verify(report, "Typo corrected before undo", form, edit, "Он ответил сегодня ", ru)) failures++;
                UndoCorrection(form, edit);
                if (!Verify(report, "Undo typo preserves original token", form, edit, typo + " ", ru)) failures++;

                EndOfText(form, edit, wrongLayout, en);
                Space(form, edit);
                if (!Verify(report, "Layout conversion before undo", form, edit, "Сообщение: привет ", ru)) failures++;
                UndoCorrection(form, edit);
                if (!Verify(report, "Undo restores original token and EN layout", form, edit, wrongLayout + " ", en)) failures++;

                EndOfText(form, edit, "", en);
                var sequence = new System.Collections.Generic.List<TestInput>();
                foreach (Keys key in new[] { Keys.G, Keys.H, Keys.B, Keys.D, Keys.T, Keys.N })
                {
                    if (Control.IsKeyLocked(Keys.CapsLock)) sequence.Add(Key(Keys.LShiftKey, false));
                    sequence.Add(Key(key, false)); sequence.Add(Key(key, true));
                    if (Control.IsKeyLocked(Keys.CapsLock)) sequence.Add(Key(Keys.LShiftKey, true));
                }
                Type(form, edit, sequence.ToArray());
                if (!Verify(report, "Live EN to RU before Space", form, edit, "Привет", ru)) failures++;
                UndoCorrection(form, edit);
                if (!Verify(report, "Undo live conversion restores English", form, edit, "ghbdtn", en)) failures++;
                Space(form, edit);
                if (!Verify(report, "Space respects explicitly undone live word", form, edit, "ghbdtn ", en)) failures++;

                EndOfText(form, edit, "E ytt", en);
                Space(form, edit);
                if (!Verify(report, "Short Russian preposition and pronoun at a typed boundary", form, edit, "У неё ", ru)) failures++;
                EndOfText(form, edit, "E mail", en);
                Space(form, edit);
                if (!Verify(report, "English following single E keeps layout", form, edit, "E mail ", en)) failures++;
                EndOfText(form, edit, "ghbвет", ru);
                Space(form, edit);
                if (!Verify(report, "Recover word split between keyboard layouts", form, edit, "Привет ", ru)) failures++;
                EndOfText(form, edit, "", en);
                sequence.Clear();
                foreach (char ch in "E ytt yjdst Rybub Jgznm ")
                {
                    bool shift = char.IsLetter(ch) && char.IsUpper(ch) != Control.IsKeyLocked(Keys.CapsLock);
                    Keys key = ch == ' ' ? Keys.Space : (Keys)char.ToUpperInvariant(ch);
                    if (shift) sequence.Add(Key(Keys.LShiftKey, false));
                    sequence.Add(Key(key, false));
                    sequence.Add(Key(key, true));
                    if (shift) sequence.Add(Key(Keys.LShiftKey, true));
                }
                Type(form, edit, sequence.ToArray());
                if (!Verify(report, "Continuous mixed-layout report preserves all word boundaries",
                    form, edit, "У неё новые Книги Опять ", ru)) failures++;

                Preferences options = enabled.Copy();
                options.CapitalizeSentences = false;
                CorrectionOptions.Apply(options);
                EndOfText(form, edit, "", ru);
                PressLetter(form, edit, Keys.G);
                if (!Verify(report, "Capitalization independently disabled", form, edit, "п", ru)) failures++;

                options = enabled.Copy();
                options.DoubleSpacePeriod = false;
                CorrectionOptions.Apply(options);
                EndOfText(form, edit, "Готово", ru);
                TwoSpaces(form, edit);
                if (!Verify(report, "Period independently disabled", form, edit, "Готово  ", ru)) failures++;

                options = enabled.Copy();
                options.Grammar = false;
                CorrectionOptions.Apply(options);
                EndOfText(form, edit, grammar, ru);
                Space(form, edit);
                if (!Verify(report, "Grammar independently disabled", form, edit, grammar + " ", ru)) failures++;

                CorrectionOptions.Apply(enabled);
                using (var search = new TextBox { Name = "SearchBox", AccessibleName = "Поиск",
                    Multiline = false, Dock = DockStyle.Top })
                {
                    form.Controls.Add(search);
                    search.BringToFront();
                    EndOfText(form, search, "", ru);
                    PressLetter(form, search, Keys.G);
                    if (!Verify(report, "Search field keeps lowercase", form, search, "п", ru)) failures++;
                    EndOfText(form, search, "Готово", ru);
                    TwoSpaces(form, search);
                    if (!Verify(report, "Search field keeps both spaces", form, search, "Готово  ", ru)) failures++;
                    EndOfText(form, search, grammar, ru);
                    Space(form, search);
                    if (!Verify(report, "Search field keeps grammar as typed", form, search, grammar + " ", ru)) failures++;
                }
            }
            finally
            {
                controller.PhoneTyping = phone;
                CorrectionOptions.Apply(previous);
                controller.Automatic = automatic;
                controller.ScopeWindow = scope;
                if (InputNative.GetForegroundWindow() == form.Handle && !edit.IsDisposed) edit.Focus();
            }
            return failures;
        }
    }
}
