using System;

namespace LocalSwitcher
{
    // The table contains only built-in words. A match holds a single position
    // in the table and a casing state, never the input or a list of events.
    internal sealed partial class QuickWord
    {
        sealed class Node
        {
            internal readonly Node[] Next = new Node[26];
            internal string Lower, Title, Upper;
        }

        static readonly Node ToEnglish = Build(false);
        static readonly Node ToRussian = Build(true);

        public static void Prepare()
        {
            // Force both tables to be built before input processing begins.
            GC.KeepAlive(ToEnglish);
            GC.KeepAlive(ToRussian);
        }

        static Node Build(bool toRussian)
        {
            var root = new Node();
            foreach (string word in LayoutEngine.CommonWords(toRussian))
            {
                string path = toRussian ? LayoutEngine.ConvertWord(word, false) : word;
                var node = root;
                foreach (char c in path)
                {
                    if (c < 'a' || c > 'z') { node = null; break; }
                    int slot = c - 'a';
                    if (node.Next[slot] == null) node.Next[slot] = new Node();
                    node = node.Next[slot];
                }
                if (node == null || node == root) continue;
                node.Lower = word;
                node.Title = Char.ToUpperInvariant(word[0]) + word.Substring(1);
                node.Upper = word.ToUpperInvariant();
            }
            return root;
        }

        enum Style { Start, Lower, Initial, Title, Upper, Blocked }
        Node position;
        Style style;
        bool sourceRussian;

        public void Reset()
        {
            position = null;
            style = Style.Start;
            sourceRussian = false;
        }

        string Reject()
        {
            position = null;
            style = Style.Blocked;
            return null;
        }

        public string Step(uint key, bool upper, bool russianLayout)
        {
            if (style == Style.Blocked || key < 'A' || key > 'Z') return Reject();
            if (style == Style.Start)
            {
                sourceRussian = russianLayout;
                position = russianLayout ? ToEnglish : ToRussian;
                style = upper ? Style.Initial : Style.Lower;
            }
            else
            {
                if (sourceRussian != russianLayout) return Reject();
                if (style == Style.Initial) style = upper ? Style.Upper : Style.Title;
                else if (upper != (style == Style.Upper)) return Reject();
            }
            position = position.Next[key - 'A'];
            if (position == null) return Reject();
            if (style == Style.Lower) return position.Lower;
            return style == Style.Title ? position.Title : position.Upper;
        }
    }
}
