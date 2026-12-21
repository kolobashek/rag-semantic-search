using System;

namespace LocalSwitcher
{
    internal sealed partial class QuickWord
    {
        public static void SelfTest()
        {
            Prepare();
            var match = new QuickWord();
            Check(match, "ghbdtn", false, "привет");
            Check(match, "Ghbdtn", false, "Привет");
            Check(match, "GHBDTN", false, "ПРИВЕТ");
            Check(match, "hello", true, "hello");
            Check(match, "Hello", true, "Hello");
            Check(match, "HELLO", true, "HELLO");
            Check(match, "Jetour", true, "Jetour");
            Check(match, "ghbdtnbr", false, "приветик");
            Check(match, "ghbdt", false, null);
            Check(match, "ghBdtN", false, null);
            Check(match, "GHbdtn", false, null);
            Check(match, "zzzzghbdtn", false, null);
            Check(match, "ghbdtn1ghbdtn", false, null);
            Check(match, "ghbdtnx", false, null);
            match.Reset();
            match.Step('G', false, false);
            match.Step('H', false, true);
            if (Feed(match, "bdtn", false) != null || Feed(match, "ghbdtn", false) != null)
                throw new InvalidOperationException("A layout change inside a word must cancel the match.");
            Check(match, "ghbdtn", false, "привет");
        }

        static string Feed(QuickWord match, string sample, bool russian)
        {
            string result = null;
            foreach (char c in sample)
                result = match.Step(Char.ToUpperInvariant(c), Char.IsUpper(c), russian);
            return result;
        }

        static void Check(QuickWord match, string sample, bool russian, string expected)
        {
            match.Reset();
            if (Feed(match, sample, russian) != expected)
                throw new InvalidOperationException("Unexpected built-in word match for " + sample);
        }
    }
}
