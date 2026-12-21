using System;

namespace LocalSwitcher
{
    public sealed partial class InputController
    {
        internal static void TestManualWordPlan()
        {
            TestSingleShiftScheduling();
            if (!GridFormula(" =SUM(A1:A2)") || !GridFormula("=ghbdtn") || GridFormula("стоимость = 2"))
                throw new InvalidOperationException("Spreadsheet formula classification failed.");
            CheckManual("jetour е2", "", false, false, "е2", "t2", 0, false);
            CheckManual("jetour е", "2", false, false, "е2", "t2", 1, false);
            CheckManual("е2", "", true, false, "е2", "t2", 0, false);
            CheckManual("Jetour Е2", "", true, false, "Jetour Е2", "Jetour T2", 0, false);
            CheckManual("jetour е2", "", true, false, "jetour е2", "jetour t2", 0, false);
            CheckManual("оуещгк е2", "", true, false, "оуещгк е2", "jetour t2", 0, false);
            CheckManual("jetour t2", "", true, false, null, null, 0, false);
            CheckManual("1С", "", true, false, null, null, 0, false);
            CheckManual("ABC12", "", true, false, null, null, 0, false);
            CheckSearchModel("jetour е2", "jetour t2");
            CheckSearchModel("Оуещгк Е2", "Jetour T2");
            CheckSearchModel("оуещгк е2", "jetour t2");
            CheckSearchModel("jetour E2", null);
            CheckSearchModel("jetour t2", null);
            CheckSearchModel("номер е2", null);
            CheckSearchModel("jetour е2.ru", null);
            CheckSearchModel("jetour 12", null);
            CheckSearchModel("jetour е23456", null);
            CheckSearchModel("jetour 1С", null);
            if (SearchModel("jetour е2", false, 3, 4) != null || SearchModel("jetour е2", false, 9, 0) != null)
                throw new InvalidOperationException("The product must be typed in the same burst.");
            CheckManual(",thtpjdj", "", true, false, ",thtpjdj", "березово", 0, true);
            CheckManual("ghbdtn rfr ltkf", "", true, false, "ghbdtn rfr ltkf", "привет как дела", 0, true);
            if (!PlainSearchQuery(",thtpjdj прогноз погоды") || PlainSearchQuery("ghbdtn.ru") ||
                PlainSearchQuery("https://ghbdtn.ru") || PlainSearchQuery("me@ghbdtn.ru"))
                throw new InvalidOperationException("Search/address classification failed.");
            CheckManual("до ghbdtn", "", false, false, "ghbdtn", "привет", 0, true);
            CheckManual("до ghbdtn   ", "следующее", false, false, "ghbdtn   ", "привет   ", 0, true);
            CheckManual("до ghb", "dtn после", false, false, "ghbdtn", "привет", 3, true);
            CheckManual("", "руддщ world", false, false, "руддщ", "hello", 5, false);
            CheckManual("prefix\n", "руддщ!", false, false, "руддщ!", "hello!", 6, false);
            CheckManual("ghbdtn, ", "", false, false, "ghbdtn, ", "привет, ", 0, true);
            CheckManual("Rfhfv,f", "", false, false, "Rfhfv,f", "Карамба", 0, true);
            CheckManual("привtn", "", false, false, "привtn", "привет", 0, true);
            CheckManual("heддщ", "", false, false, "heддщ", "hello", 0, false);
            CheckManual("новыеRybub", "", false, false, "новыеRybub", "новые Книги", 0, true);
            CheckManual("нов", "ыеRybub tail", false, false, "новыеRybub", "новые Книги", 8, true);
            CheckManual("E ytt новыеRybub Опять", "", true, false, "E ytt новыеRybub Опять",
                (CorrectionOptions.Current.UseYo ? "У неё" : "У нее") + " новые Книги Опять", 0, true);
            CheckManual("ЯндексGo", "", false, false, null, null, 0, false);
            CheckManual("новыеHello", "", false, false, null, null, 0, false);
            CheckManual("hello привет", "", true, false, null, null, 0, false);
            CheckManual("SQL_таблица", "", false, false, null, null, 0, false);
            CheckManual("YouTube", "", false, false, null, null, 0, false);
            CheckManual("SQL", "", false, false, null, null, 0, false);
            CheckManual("ghbdtn  руддщ\r\nGHBDTN!", "", true, false,
                "ghbdtn  руддщ\r\nGHBDTN!", "привет  hello\r\nПРИВЕТ!", 0, true);
            CheckManual("no guess\n  ", "  ", false, false, null, null, 0, false);
            CheckManual("ghb", "dtn", false, true, null, null, 0, false);
            CheckManual("before ", new string('x', 129), false, false, "before ", "иуащку ", 0, true);
            CheckManual("", new string('g', 129), false, false, null, null, 0, false);
            if (!ManualEmptyDocument("") || !ManualEmptyDocument("\r\n") || !ManualEmptyDocument("\u200B") ||
                !ManualEmptyDocument("  \t") || ManualEmptyDocument(" g") || ManualEmptyDocument(".") ||
                ManualEmptyDocument(null) || ManualEmptyDocument(new string(' ', MaxWord + 1)))
                throw new InvalidOperationException("Manual empty-field layout action.");
        }

        static void CheckSearchModel(string text, string expected)
        {
            var change = SearchModel(text, false, text.Length, 1UL << (text.Length - text.LastIndexOf(' ') - 1));
            if (change == null ? expected == null : change.SwitchLayout && !change.ToRussian &&
                text.Substring(0, text.Length - change.Before.Length) + change.After == expected) return;
            throw new InvalidOperationException("Unexpected search conversion of " + text);
        }

        private static void CheckManual(string left, string right, bool selection, bool truncated,
            string before, string after, int caretBack, bool toRussian)
        {
            var change = PlanManual(left, right, selection, truncated);
            if (change == null ? before == null : change.Before == before && change.After == after &&
                change.CaretBack == caretBack && change.SwitchLayout && change.ToRussian == toRussian) return;
            throw new InvalidOperationException("Manual conversion at [" + left + "|" + right + "] expected " +
                after + ", actual " + (change == null ? "(none)" : change.After));
        }
    }
}
