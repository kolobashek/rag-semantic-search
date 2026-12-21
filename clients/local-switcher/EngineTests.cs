using System;

namespace LocalSwitcher
{
    internal static class EngineTests
    {
#if ENGINE_BENCHMARK
        // Standalone csc build with /optimize+ /define:ENGINE_BENCHMARK and Engine.cs,
        // SpellingDictionary.cs, EngineTests.cs and /r:System.IO.Compression.dll.
        // The shipping executable does not include the benchmark.
        private struct Sample { internal string Text; internal bool ToRussian; }

        private static void Main()
        {
            LayoutEngine.WarmUp();
            var samples = new System.Collections.Generic.List<Sample>();
            AddSamples(samples, "hello word question world Windows because tests single employee registry conversion file working json git SQL udp uuid yaml dns pdf vpn csv oauth api jwt domain cache docker tcp utf html https Caramba GPU city term gitlab rdp", true, false);
            AddSamples(samples, "привет вопрос сотрудник проектирования автоматического возможности предприятие контроль клавиатуры осторожность приложение словарь перепроверяли юридический всё уже файл настройки сутки карта цена поезд скрипт мир читатель вечер Карамба где она моя кто две нет это они", false, false);
            AddSamples(samples, "проектирования возможностями несуществующий автоматического документов котёнок мышь договор дерево отчёт пример слова привет программа работа хорошо книга заказ правильный регистрационный сохранение платформенного Карамба ёлочка человек планы", true, true);
            AddSamples(samples, "elephants thoughtfully programmable development authentication corrected requirements keyboard testing permission retry switch English documents hello world tomorrow model Caramba api sql dns udp vpn cli json cpu gpu csv jwt xml html http sdk mfa usb gui yaml tcp", false, true);
            AddSamples(samples, "ghbdtn.exe https://ghbdtn.ru user@example.org ghbdtn123 foo_bar ABC12 aBcd c++ C# $var 1С when.DOT weird#case gHbdtn [[hello test-a xqzzmx pqwrtx ghjklz øøø əəə ыфabc", true, false);
            AddSamples(samples, "что123 ёж-еж абвг123 foo_бар дом.ру имя@почта.ру что-либо регистрA арпыргж ыфлдэж вфцдьз штфрцщ дышжыр", false, false);
            Sample[] corpus = samples.ToArray();
            int corrected = MeasureDecisions(corpus, 1);
            MeasureDecisions(corpus, 100);
            var observations = new double[7];
            for (int i = 0; i < observations.Length; i++)
            {
                var elapsed = System.Diagnostics.Stopwatch.StartNew();
                int count = MeasureDecisions(corpus, 1200);
                elapsed.Stop();
                if (count != corrected * 1200) throw new InvalidOperationException("Inconsistent decisions");
                observations[i] = elapsed.Elapsed.TotalMilliseconds * 1000000 / (corpus.Length * 1200);
            }
            Array.Sort(observations);
            Console.WriteLine("{0} words, {1} corrections, median {2:F1} ns/word ({3:F1} to {4:F1})",
                corpus.Length, corrected, observations[3], observations[0], observations[6]);
        }

        private static void AddSamples(System.Collections.Generic.List<Sample> samples, string words, bool toRussian, bool mistyped)
        {
            foreach (string word in words.Split(' '))
                samples.Add(new Sample { Text = mistyped ? LayoutEngine.ConvertWord(word, !toRussian) : word, ToRussian = toRussian });
        }

        private static int MeasureDecisions(Sample[] samples, int repeats)
        {
            int count = 0;
            for (int i = 0; i < repeats; i++)
                foreach (Sample word in samples) if (LayoutEngine.ShouldConvert(word.Text, word.ToRussian)) count++;
            return count;
        }
#endif

        internal static void Run()
        {
            Equal("Привет", LayoutEngine.ConvertWord("Ghbdtn", true));
            Equal("Hello", LayoutEngine.ConvertWord("Руддщ", false));
            Equal("Хлеб и ёж.", LayoutEngine.ConvertWord("{kt, b `;/", true));
            Equal("!\"№;%:?*()", LayoutEngine.ConvertWord("!@#$%^&*()", true));
            Equal("123\r\nHello", LayoutEngine.ConvertWord("123\r\nРуддщ", false));
            const string symbols = "`~@#$%^&*()[]{};:'\",.<>/?\\|";
            Equal(symbols, LayoutEngine.ConvertWord(LayoutEngine.ConvertWord(symbols, true), false));
            Expect("ghbdtn", true, true);
            Expect("Ghbdtn", true, true);
            Expect("GHBDTN", true, true);
            Expect("cgfcb,j", true, true);
            Expect("[kt,", true, true);
            Expect("руддщ", false, true);
            Expect("Цщкдв", false, true);
            Expect("привет", false, false);
            Expect("привет", true, false);
            Expect("hello", true, false);
            Expect("hello", false, false);
            Expect("foo_bar", true, false);
            Expect("ghBdtN", true, false);
            Expect("ghbdtn2026", true, false);
            Expect("ghbdtn.ru", true, false);
            Expect("https://ghbdtn.ru", true, false);
            Expect("руддщ@example.org", false, false);
            Expect("a1", true, false);
            Expect("GH", true, false);
            Expect("git", true, false);
            Expect("приvet", true, false);
            Expect("", true, false);
            Expect(null, false, false);

            Equal("Карамба", LayoutEngine.ConvertWord("Rfhfv,f", true));
            Equal("Caramba", LayoutEngine.ConvertWord("Сфкфьиф", false));
            Expect("Rfhfv,f", true, true);
            Expect("Сфкфьиф", false, true);
            Expect("Карамба", false, false);
            Expect("caramba", true, false);
            foreach (string token in new[] { "sql", "cpu", "vpn", "gui", "jwt", "yaml", "sdk", "cli", "usb", "csv" })
            {
                Expect(token, true, false);
                Expect(LayoutEngine.ConvertWord(token, true), false, true);
            }
            Equal("szu", LayoutEngine.ConvertWord("ыяг", false));
            Expect("ыяг", false, false);
            foreach (string russianWord in new[] { "еды", "миф", "азы", "шву", "сущ", "тез" })
                Expect(russianWord, false, false);

            Live("ghbdtn", "привет");
            Live("Слово Ghbdtn", "Привет");
            Live("«GHBDTN", "ПРИВЕТ");
            Live("руддщ", "hello");
            Live(",thtpjdj", "березово");
            Live("найти ,thtpjdj", "березово");
            Live(",hello", null);
            Live(",thtpjdj.ru", null);
            Expect(",thtpjdj", true, true);
            const string driveAndSentence = "G:\\\nКопия готова. Марка автомобиля - ";
            Live(driveAndSentence + "оуещгк", "jetour");
            Live(driveAndSentence + "Оуещгк", "Jetour");
            Live(driveAndSentence + "оуещг", null);
            Live(driveAndSentence + "jetour", null);
            Live(driveAndSentence + "машину", null);
            Live(@"G:\оуещгк", null);
            Expect("оуещгк", false, true);
            Live(driveAndSentence + "оуещгк", null, false, new[] { "jetour" }, null);
            if (LayoutEngine.IsDictionaryWord("toyota", false, true))
            {
                string toyota = LayoutEngine.ConvertWord("toyota", true);
                Live(driveAndSentence + toyota, "toyota");
                Expect(toyota, false, true);
            }
            Live("Приветbr", "Приветик");
            Live("рудlo", "hello");
            Live("новыеRybub", null);
            bool mixedRussian;
            Equal("привет", LayoutEngine.CompleteMixedWord("ghbвет", out mixedRussian));
            if (!mixedRussian) throw new InvalidOperationException("Mixed Russian word chose the wrong layout");
            Equal("hello", LayoutEngine.CompleteMixedWord("рудlo", out mixedRussian));
            if (mixedRussian || LayoutEngine.CompleteMixedWord("новыеRybub", out mixedRussian) != null ||
                LayoutEngine.CompleteMixedWord("СберID", out mixedRussian) != null)
                throw new InvalidOperationException("Mixed-word ambiguity or identifier handling");
            Live("Руддщ", "Hello");
            Live("ghbdtnb", "привети");
            Live("ghbdtnbr", "приветик");
            Live("cgfcb,j", "спасибо");
            Live("Rfhfv,f", "Карамба");
            Live("Сфкфьиф", "Caramba");
            // Partial natural words and short ambiguities must remain editable.
            foreach (string token in new[] { "ghbd", "ghbdt", "рудд", "ghbdtnxx", "rfr", "вты", "утешен",
                "скуфь", "штуке", "hel", "hello", "desktop", "привет", "gHbdtn", "name=ghbdtn",
                "https://example.test/ghbdtn", "user@ghbdtn", "foo_ghbdtn", "test.ghbdtn", "foo-ghbdtn",
                "123ghbdtn", "a[0] = ghbdtn", "git checkout ghbdtn", "    ghbdtn", "`ghbdtn", "ghbdtn " })
                Live(token, null);
            Live("ghbdtn", null, true, null, null);
            Live("известная граница ghbdtn", "привет", true, null, null);
            Live("ghbdtn", null, false, new[] { "приветик" }, null);
            Live("ghbdtn", null, false, new[] { "GHBDTN123" }, null);
            Live("руддщ", null, false, null, new[] { "руддщик=Слово" });

            string spelling;
            if (!SpellingDictionary.TryFind("Отчет", false, true, out spelling) || spelling != "Отчёт")
                throw new InvalidOperationException("Ё correction lost word casing");
            if (SpellingDictionary.TryFind("Отчет", true, false, out spelling)
                || SpellingDictionary.TryFind("ворпос", false, true, out spelling)
                || SpellingDictionary.TryFind("небо", true, true, out spelling)
                || SpellingDictionary.TryFind("совершенный", true, true, out spelling)
                || SpellingDictionary.TryFind("macOS", true, true, out spelling))
                throw new InvalidOperationException("Spelling options or ambiguous word handling");
        }

        private static void Equal(string expected, string actual)
        {
            if (actual != expected) throw new InvalidOperationException("Layout mapping: expected " + expected + ", got " + actual);
        }

        private static void Live(string context, string expected, bool truncated = false, string[] exclusions = null, string[] rules = null)
        {
            string source;
            bool russian;
            string result = LayoutEngine.LiveReplacement(context, truncated, exclusions, rules, out source, out russian);
            if (result != expected || (result != null && (!context.EndsWith(source, StringComparison.Ordinal)
                || LayoutEngine.ConvertWord(source, russian) != result)))
                throw new InvalidOperationException("Live switch: " + context + " → " + result + ", expected " + expected);
        }

        private static void Expect(string word, bool russian, bool expected)
        {
            if (LayoutEngine.ShouldConvert(word, russian) != expected)
                throw new InvalidOperationException("Automatic switch decision: " + word + ", toRussian=" + russian);
        }
    }
}
