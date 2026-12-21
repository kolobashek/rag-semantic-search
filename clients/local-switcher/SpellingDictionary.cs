using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Compression;
using System.Xml;

namespace LocalSwitcher
{
    internal static class SpellingDictionary
    {
        private const string BlockList = "http://openoffice.org/2001/block-list";
        private static readonly Lazy<Dictionary<string, string>> Typos =
            new Lazy<Dictionary<string, string>>(LoadCorrections);

        // The Russian dictionary includes both spellings even for heteronyms
        // (e.g. небо / нёбо). Restore ё only in these distinct word families.
        private static readonly string[] YoFamilies = {
            "ёлоч", "ёжик", "берёз", "ребён", "самолёт", "вертолёт", "лётчик",
            "трёх", "четырёх", "шофёр", "дирижёр", "стажёр", "тренажёр", "суфлёр",
            "репортёр", "контролёр", "призёр", "платёж", "отчёт", "учёт", "расчёт",
            "подсчёт", "актёр", "партнёр", "объём", "съёмк", "пулемёт", "гранатомёт"
        };

        internal static void WarmUp()
        {
            GC.KeepAlive(Typos.Value);
        }

        internal static bool TryFind(string word, bool enableTypos, bool enableYo, out string replacement)
        {
            replacement = null;
            if (string.IsNullOrEmpty(word) || word.Length < 4 || word.Length > 48 || (!enableTypos && !enableYo))
                return false;
            for (int i = 1; i < word.Length; i++)
                if (char.IsUpper(word[i])) return false;
            string lower = word.ToLowerInvariant();
            bool russian = IsRussian(lower[0]);
            if (!IsPlainWord(lower, russian)) return false;
            string result = null;
            if (enableTypos) Typos.Value.TryGetValue(lower, out result);
            if (russian && enableYo)
            {
                string accented = AddYo(result ?? lower);
                if (accented != null) result = accented;
            }
            if (result == null) return false;
            replacement = char.IsUpper(word[0]) ? char.ToUpperInvariant(result[0]) + result.Substring(1) : result;
            return true;
        }

        private static string AddYo(string word)
        {
            foreach (string family in YoFamilies)
            {
                int index = family.IndexOf('ё');
                if (word.Length < family.Length || word[index] != 'е') continue;
                if (string.CompareOrdinal(word, 0, family, 0, index) != 0) continue;
                if (string.CompareOrdinal(word, index + 1, family, index + 1, family.Length - index - 1) != 0) continue;
                string candidate = word.Substring(0, index) + "ё" + word.Substring(index + 1);
                if (LayoutEngine.IsDictionaryWord(candidate, true, false)) return candidate;
            }
            return null;
        }

        private static Dictionary<string, string> LoadCorrections()
        {
            var result = new Dictionary<string, string>(StringComparer.Ordinal);
            foreach (string share in LayoutEngine.LibreOfficeShares())
            {
                foreach (string language in new[] { "ru-RU", "en-US" })
                {
                    string path = Path.Combine(share, "autocorr", "acor_" + language + ".dat");
                    if (!File.Exists(path)) continue;
                    try
                    {
                        using (FileStream file = File.OpenRead(path))
                        using (var zip = new ZipArchive(file, ZipArchiveMode.Read))
                        {
                            var entry = zip.GetEntry("DocumentList.xml");
                            if (entry == null) continue;
                            using (var stream = entry.Open())
                            using (var reader = XmlReader.Create(stream, new XmlReaderSettings { DtdProcessing = DtdProcessing.Prohibit, XmlResolver = null }))
                                ReadEntries(reader, language == "ru-RU", result);
                        }
                    }
                    catch (IOException) { }
                    catch (InvalidDataException) { }
                    catch (UnauthorizedAccessException) { }
                    catch (XmlException) { }
                }
            }
            return result;
        }

        private static void ReadEntries(XmlReader reader, bool russian, Dictionary<string, string> corrections)
        {
            while (reader.Read())
            {
                if (reader.NodeType != XmlNodeType.Element || reader.LocalName != "block" || reader.NamespaceURI != BlockList) continue;
                string from = reader.GetAttribute("abbreviated-name", BlockList);
                string to = reader.GetAttribute("name", BlockList);
                if (!IsPlainWord(from, russian) || !IsPlainWord(to, russian) || from.Length < 4 || from == to) continue;
                if (russian && from.Replace('ё', 'е') == to.Replace('ё', 'е')) continue;
                if (!LayoutEngine.IsDictionaryWord(from, russian, true) && LayoutEngine.IsDictionaryWord(to, russian, false))
                    corrections[from] = to;
            }
        }

        private static bool IsPlainWord(string word, bool russian)
        {
            if (string.IsNullOrEmpty(word) || word.Length > 48) return false;
            foreach (char ch in word)
            {
                if (russian ? !IsRussian(ch) : (ch < 'a' || ch > 'z')) return false;
            }
            return true;
        }

        private static bool IsRussian(char ch)
        {
            return (ch >= 'а' && ch <= 'я') || ch == 'ё';
        }
    }
}
