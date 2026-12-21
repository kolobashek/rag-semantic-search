using System;

namespace LocalSwitcher
{
    internal static class TypingRulesTests
    {
        internal static void Run()
        {
            var p = new Preferences { CapitalizeSentences = true, DoubleSpacePeriod = true, Grammar = true };
            Check("п", "П", true, true, false, p);
            Check("п", "п", false, true, false, p);
            Check("h", "h", true, true, false, p);
            Check("hello", "Hello", true, true, false, p);
            Check("hello ", "Hello ", true, false, false, p);
            Check("карамба ", "Карамба ", true, false, false, p);
            Check("caramba ", "Caramba ", true, false, false, p);
            Check("Fine! куда", "Fine! Куда", false, true, false, p);
            Check("Уже здесь? «да", "Уже здесь? «Да", false, true, false, p);
            Check("Привет!» как ", "Привет!» Как ", false, false, false, p);
            Check("Раз… раз", "Раз… Раз", false, true, false, p);
            Check("Привет\r\nя", "Привет\r\nЯ", false, true, false, p);
            Check("Фрагмент без границы ", "Фрагмент без границы ", false, false, false, p);
            Check("тест следующая", "тест следующая", true, true, false, p);
            Check("E.g. this ", "E.g. this ", true, false, false, p);
            Check("На ул. лесной ", "На ул. лесной ", false, false, false, p);
            Check("fine. it's ", "fine. It's ", false, false, false, p);
            foreach (string token in new[] { "pdf", "sql", "cpu", "yaml", "userName", "user_name", "https://example.org", "user@example.org", "123abc" })
                Check(token + " ", token + " ", true, false, false, p);
            Check("Первое слово  ", "Первое слово. ", false, false, true, p);
            Check("Всего 10  ", "Всего 10. ", false, false, true, p);
            Check("Первое слово  ", "Первое слово  ", false, false, false, p);
            Check("Слово.  ", "Слово.  ", false, false, true, p);
            foreach (string technical in new[] { "    ", "   ", "    indent  ", "git status  ", "userName  ", "foo_bar  ",
                "user@example.org  ", "https://example.org  ", "name = value  ", "10.0.0.1  " })
                Check(technical, technical, true, false, true, p);
            Check("В течении дня ", "В течение дня ", false, false, false, p);
            Check("Жду в течении месяца. ", "Жду в течение месяца. ", false, false, false, p);
            Check("В течении реки ", "В течении реки ", true, false, false, p);
            Check("Работаем согласно приказа. ", "Работаем согласно приказу. ", false, false, false, p);
            Check("Согласно распоряжения ", "Согласно распоряжению ", true, false, false, p);
            Check("СОГЛАСНО ДОКУМЕНТА ", "СОГЛАСНО ДОКУМЕНТУ ", false, false, false, p);
            Check("Ожидаем копию приказа ", "Ожидаем копию приказа ", true, false, false, p);
            Check("Согласно требованиям документа ", "Согласно требованиям документа ", true, false, false, p);
            Check("Согласно пункту ", "Согласно пункту ", true, false, false, p);
            Check("Он в течении дня ж", "Он в течении дня ж", true, true, false, p);
            Check("you should of been ", "you should have been ", false, false, false, p);
            Check("I could of known  ", "I could have known. ", false, false, true, p);
            Check("This kind of thing ", "This kind of thing ", false, false, false, p);
            p.Words = new[] { "привет", "ТЕЧЕНИИ", "Have", "приказу" };
            Check("п", "п", true, true, false, p);
            Check("привет ", "привет ", true, false, false, p);
            Check("призма ", "Призма ", true, false, false, p);
            Check("В течении дня ", "В течении дня ", true, false, false, p);
            Check("We should of been ", "We should of been ", true, false, false, p);
            Check("Согласно приказа ", "Согласно приказа ", true, false, false, p);
            Check("привет  ", "привет. ", true, false, true, p);
            if (TypingRules.Format("призма", true, true, false, p, true) != "призма")
                throw new InvalidOperationException("После явной отмены слово должно сохранить регистр.");
            p.Words = new string[0];
            Check("п", "П", true, true, false, p);
            p.Grammar = false;
            Check("В течении дня ", "В течении дня ", false, false, false, p);
            p.DoubleSpacePeriod = false;
            Check("Готово  ", "Готово  ", false, false, true, p);
            p.CapitalizeSentences = false;
            Check("привет", "привет", true, true, false, p);
        }

        private static void Check(string input, string expected, bool trueStart, bool letterInput, bool doubleSpace, Preferences p)
        {
            string actual = TypingRules.Format(input, trueStart, letterInput, doubleSpace, p);
            if (actual != expected)
                throw new InvalidOperationException("Правила ввода: «" + input + "» → «" + actual + "», ожидалось «" + expected + "»");
        }
    }
}
