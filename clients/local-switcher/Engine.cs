using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.RegularExpressions;

namespace LocalSwitcher
{
    internal static class LayoutEngine
    {
        // Each position represents the same physical key, including Shift.
        private const string EnKeys =
            "`1234567890-=qwertyuiop[]\\asdfghjkl;'zxcvbnm,./" +
            "~!@#$%^&*()_+QWERTYUIOP{}|ASDFGHJKL:\"ZXCVBNM<>?";
        private const string RuKeys =
            "ё1234567890-=йцукенгшщзхъ\\фывапролджэячсмитьбю." +
            "Ё!\"№;%:?*()_+ЙЦУКЕНГШЩЗХЪ/ФЫВАПРОЛДЖЭЯЧСМИТЬБЮ,";
        private static readonly char[] EnglishToRussian = KeyMap(EnKeys, RuKeys);
        private static readonly char[] RussianToEnglish = KeyMap(RuKeys, EnKeys);

        private static readonly HashSet<string> CommonRussian = WordSet(
            "это для кто что где как или нет ещё уже мой при мне без всё все его наш под над нам там тут раз дом мир год " +
            "она они был были быть день час лет два три сам так чем эту имя чат код вот привет приветик приветы приветствую " +
            "здравствуй здравствуйте здравия добрый доброе доброго вечер утро доброй ночи пока спасибо пожалуйста " +
            "извините конечно отлично хорошо плохо правильно очень можно нельзя нужно должен почему потому когда сегодня " +
            "завтра вчера сейчас потом снова здесь туда сюда всегда иногда скоро будет будут было была этом этого эти " +
            "который которая которые только тоже даже если есть если ещё чтобы чего нету текст слово слова письмо сообщение " +
            "ответ вопрос работа работы работу работает работаю писать пишу написал пишите писать сделать сделал готов " +
            "готово файл файлы папка папку программа программы документ документы открыть сохранить отправить получение " +
            "компьютер клавиатура клавиатуры раскладка раскладку раскладке язык русский английский русский русская " +
            "переключить переключение ошибка ошибки пример проверка проверить проверяем тест тестовый система таблица " +
            "счёт счет товар товары цена цены деньги сумма заказ заказчик данные база сервер запрос отчёт отчет учёт учет " +
            "новый новая новое новые первый время много немного больше меньше жизнь человек люди мир города " +
            "семья друзья книга книги музыка машина вместе люблю тебя дела хлеб кошка точка почта адрес карамба " +
            "скан сканы сканов пропал пропала пропали опять березово " +
            // Genuine Russian inputs on the same keys as common English abbreviations.
            "азы шву еды тез миф сущ");
        private static readonly HashSet<string> CommonEnglish = WordSet(
            "the and for are but not you all any can had her was one our out who get has how its may new now old see " +
            "two way day use let put run end say set try yes why yet too she his may did off per red own key add map " +
            "hello hi there hey world good bye goodbye morning afternoon evening night thanks thank please " +
            "welcome today tomorrow yesterday always never often time people have has with from this that what when " +
            "where which about these those much many more less other into also your email mail message text word words " +
            "write read file files folder document open save send sent copy paste check checking test tests testing " +
            "project code server client database data number phone price item items order invoice account report " +
            "table query work working works first last home book keyboard layout english russian language switch " +
            "windows computer program desktop update before after right left again because should could would jetour " +
            "there their they them every while through quick brown fox jumps over lazy dog " +
            "don't can't won't isn't it's you're we're they're caramba try catch true false return select where group insert update delete echo");
        private static readonly HashSet<string> TechnicalEnglish = WordSet(
            "github docker postgres linux git ssh api sql json http " +
            "https www src lib tmp exe cmd sys php tcp udp dns rdp pdf xml css html npm pip int var void " +
            "null bool char byte sudo grep curl pwd " +
            // Exact whole tokens only. These also supply targets below the normal length threshold.
            "acl aes amd ascii asn asp aws bios bmp bsd cctv cdn ceo cfo cio cli cms cpu crm csv cuda ddl ddr dhcp dll dom dos " +
            "dsl dvi dvd eof erp faq fps ftp gcc gif gnu gpl gps gpu grpc gui guid hdd hdmi hdr iam ide ios iot iso isp " +
            "jpeg jpg jwt kpi lan lcd led mac mbr mfa mime mpeg msi mssql mysql nas nat nfc nic nlp ntfs ntp oauth " +
            "ocr oem orm otp pam pci pid png pos ppp ppt pptx psd ram rar rom rpc rpm rsa rss rtf sdk seo sftp sku sla " +
            "smb smtp sms snmp soap spf ssd ssl svg svn tiff tls ttl txt uefi uid uri url usb utf uuid vba vlan vnc voip " +
            "vpn vps wan wav webp wifi wlan yaml yml zip aka brb btw diy eta fyi imo imho lol omg tbh tldr pls thx lmk " +
            "id ip ui ux ai db os js ts sh cpp uint constexpr foreach struct enum typeof namespace async await " +
            "def elif endif const nullptr npm scss jsx tsx url uri crt vds ico");

        private static readonly string[] CommonEnglishIndex, CommonRussianIndex;
        static LayoutEngine()
        {
            CommonEnglish.UnionWith(TechnicalEnglish);
            CommonEnglishIndex = PrefixIndex(CommonEnglish);
            CommonRussianIndex = PrefixIndex(CommonRussian);
        }

        internal static bool IsTechnicalEnglish(string word) { return TechnicalEnglish.Contains(word); }

        internal static IEnumerable<string> CommonWords(bool russian)
        {
            foreach (string word in russian ? CommonRussian : CommonEnglish) yield return word;
        }

        private static readonly Lazy<Lexicon> Russian = new Lazy<Lexicon>(delegate { return Lexicon.Load("ru", "ru_RU"); });
        private static readonly Lazy<Lexicon> English = new Lazy<Lexicon>(delegate { return Lexicon.Load("en", "en_US"); });

        internal static void WarmUp()
        {
            // Read optional installed dictionaries before registering the keyboard hook.
            GC.KeepAlive(Russian.Value);
            GC.KeepAlive(English.Value);
        }

        internal static bool IsDictionaryWord(string word, bool russian, bool protectNames)
        {
            return (russian ? CommonRussian : CommonEnglish).Contains(word)
                || (russian ? Russian.Value : English.Value).Contains(word, protectNames);
        }

        internal static IEnumerable<string> LibreOfficeShares()
        {
            var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (string root in new[] {
                Environment.GetFolderPath(Environment.SpecialFolder.ProgramFiles),
                Environment.GetEnvironmentVariable("ProgramW6432"),
                Environment.GetFolderPath(Environment.SpecialFolder.ProgramFilesX86)
            })
            {
                if (!string.IsNullOrEmpty(root) && seen.Add(root))
                    yield return Path.Combine(root, "LibreOffice", "share");
            }
        }

        internal static string ConvertWord(string text, bool toRussian)
        {
            if (string.IsNullOrEmpty(text)) return text;
            return MapWord(text, toRussian, false);
        }

        private static char[] KeyMap(string source, string destination)
        {
            var map = new char[source.Max() + 1];
            for (int i = 0; i < source.Length; i++) map[source[i]] = destination[i];
            return map;
        }

        private static string MapWord(string text, bool toRussian, bool requireAll)
        {
            char[] map = toRussian ? EnglishToRussian : RussianToEnglish;
            char[] result = text.ToCharArray();
            for (int i = 0; i < result.Length; i++)
            {
                char ch = result[i];
                if (ch < map.Length && map[ch] != '\0') result[i] = map[ch];
                else if (requireAll) return null;
            }
            return new string(result);
        }

        internal static bool ShouldConvert(string text, bool toRussian)
        {
            if (text == null || text.Length < 3 || text.Length > 48 || !IsNaturalCase(text)) return false;
            var sourceCommon = toRussian ? CommonEnglish : CommonRussian;
            if (sourceCommon.Contains(text)) return false;
            string converted = MapWord(text, toRussian, true);
            if (converted == null || !IsNaturalCase(converted)) return false;
            string target = converted.ToLowerInvariant();
            if (!IsWordInLayout(target, toRussian)) return false;

            var targetCommon = toRussian ? CommonRussian : CommonEnglish;
            bool frequent = targetCommon.Contains(target);
            if (!frequent && target.Length < 5) return false;

            var sourceDictionary = toRussian ? English.Value : Russian.Value;
            if (sourceDictionary.Contains(text.ToLowerInvariant(), true)) return false;
            if (frequent) return true;
            var targetDictionary = toRussian ? Russian.Value : English.Value;
            return targetDictionary.Contains(target, false) || targetDictionary.IsFullName(target);
        }

        internal static string CompleteMixedWord(string word, out bool toRussian)
        {
            toRussian = false;
            if (word.Length < 4 || word.Length > 48 || !IsNaturalCase(word)) return null;
            bool english = false, russian = false;
            foreach (char c in word)
            {
                char ch = char.ToLowerInvariant(c);
                if (ch >= 'a' && ch <= 'z') english = true;
                else if ((ch >= 'а' && ch <= 'я') || ch == 'ё') russian = true;
                else return null;
            }
            if (!english || !russian) return null;
            string ru = ConvertWord(word, true), en = ConvertWord(word, false);
            bool validRu = IsWordInLayout(ru.ToLowerInvariant(), true) && IsDictionaryWord(ru.ToLowerInvariant(), true, false);
            bool validEn = IsWordInLayout(en.ToLowerInvariant(), false) && IsDictionaryWord(en.ToLowerInvariant(), false, false);
            if (validRu == validEn) return null;
            toRussian = validRu;
            return validRu ? ru : en;
        }

        private static readonly string[] RussianLiveStems = {
            "привет", "здравств", "спасиб", "пожалуйст", "сообщен", "расклад", "клавиат", "компьют"
        };
        private static readonly string[] EnglishLiveStems = {
            "keyboar", "messag", "welcom", "switch", "mornin", "pleas", "thank", "documen"
        };
        private static readonly HashSet<string> CommandWords = WordSet(
            "git cd ls sudo rg grep ssh curl echo cmd powershell pwsh pip npm python docker select insert " +
            "update delete from where function class namespace const let var def return import using export");

        // The text is a bounded left-of-caret snapshot. Only the complete active token
        // is eligible. No typed word is added to a cache or dictionary.
        internal static string LiveReplacement(string text, bool truncated, string[] exclusions, string[] rules,
            out string original, out bool toRussian)
        {
            original = null; toRussian = false;
            if (string.IsNullOrEmpty(text) || !char.IsLetter(text[text.Length - 1])) return null;
            int start = text.Length;
            while (start > 0 && !char.IsWhiteSpace(text[start - 1])) start--;
            if (truncated && start == 0) return null;
            while (start < text.Length && (text[start] == '«' || text[start] == '“')) start++;
            int length = text.Length - start;
            if (length < 5 || length > 48 || IsCommandContext(text, start)) return null;

            string word = text.Substring(start);
            // A physical key can already have been translated using the old layout when
            // the editor commits the previous replacement. Recover a uniquely recognized
            // complete word after the user's next key, without requiring a trailing space.
            bool mixedRussian;
            string mixed = CompleteMixedWord(word, out mixedRussian);
            if (mixed != null)
            {
                if (ReservedPrefix(exclusions, word, mixed, false) || ReservedPrefix(rules, word, mixed, true)) return null;
                original = word;
                toRussian = mixedRussian;
                return mixed;
            }
            char first = char.ToLowerInvariant(word[0]);
            // On a standard RU keyboard the comma key is also the first letter of
            // words such as «билет». A dictionary match is still required below.
            bool latin = first >= 'a' && first <= 'z' || first == ',';
            if (!latin && !(first >= 'а' && first <= 'я') && first != 'ё') return null;
            if (!IsNaturalCase(word)) return null;
            for (int i = 0; i < word.Length; i++)
            {
                char ch = char.ToLowerInvariant(word[i]);
                if (latin && ((ch >= 'a' && ch <= 'z') || ch == ',')) continue;
                if (!latin && ((ch >= 'а' && ch <= 'я') || ch == 'ё')) continue;
                return null;
            }

            string converted = MapWord(word, latin, true);
            if (converted == null || !IsNaturalCase(converted)) return null;
            string target = converted.ToLowerInvariant();
            if (!IsWordInLayout(target, latin) || (!latin && TechnicalEnglish.Contains(target))) return null;
            var targetCommon = latin ? CommonRussian : CommonEnglish;
            if (!targetCommon.Contains(target))
            {
                var lexicon = latin ? Russian.Value : English.Value;
                bool knownWord = (length >= 7 && lexicon.Contains(target, false)) || lexicon.IsFullName(target);
                if (!knownWord)
                {
                    // A partial target needs a distinctive stem and a possible completion.
                    // Short targets such as "hell" and arbitrary dictionary prefixes wait.
                    string[] stems = latin ? RussianLiveStems : EnglishLiveStems;
                    if (!stems.Any(s => target.StartsWith(s, StringComparison.Ordinal))
                        || (!HasPrefix(latin ? CommonRussianIndex : CommonEnglishIndex, target) && !lexicon.HasPrefix(target))) return null;
                }
            }

            string source = word.ToLowerInvariant();
            var sourceLexicon = latin ? English.Value : Russian.Value;
            // A legal prefix of a source word (including a proper name) wins until
            // the word boundary, even when the other keyboard already spells a word.
            if (HasPrefix(latin ? CommonEnglishIndex : CommonRussianIndex, source)
                || sourceLexicon.HasPrefix(source) || sourceLexicon.Contains(source, true)) return null;
            if (ReservedPrefix(exclusions, word, converted, false) || ReservedPrefix(rules, word, converted, true)) return null;
            original = word; toRussian = latin;
            return converted;
        }

        internal static bool IsCommandContext(string text, int start)
        {
            int line = start;
            while (line > 0 && text[line - 1] != '\n' && text[line - 1] != '\r') line--;
            if (line == start) return false;
            if (text[line] == '\t' || (start - line >= 4 && text.Substring(line, 4) == "    ")) return true;
            int firstEnd = line;
            while (firstEnd < start && !char.IsWhiteSpace(text[firstEnd])) firstEnd++;
            if (firstEnd > line && firstEnd - line <= 10 && CommandWords.Contains(text.Substring(line, firstEnd - line))) return true;
            for (int i = line; i < start; i++)
            {
                char ch = text[i];
                if (ch == '=' || ch == '{' || ch == '}' || ch == '[' || ch == ']' || ch == '`') return true;
            }
            return false;
        }

        private static bool ReservedPrefix(string[] entries, string source, string target, bool rule)
        {
            if (entries == null) return false;
            foreach (string entry in entries)
            {
                if (string.IsNullOrEmpty(entry)) continue;
                string token = entry;
                if (rule)
                {
                    int separator = token.IndexOf('=');
                    if (separator <= 0) continue;
                    token = token.Substring(0, separator).Trim();
                }
                if (token.StartsWith(source, StringComparison.OrdinalIgnoreCase)
                    || token.StartsWith(target, StringComparison.OrdinalIgnoreCase)) return true;
            }
            return false;
        }

        private static string[] PrefixIndex(IEnumerable<string> words)
        {
            return words.OrderBy(w => w, StringComparer.OrdinalIgnoreCase).ToArray();
        }

        private static bool HasPrefix(string[] words, string prefix)
        {
            int pos = Array.BinarySearch(words, prefix, StringComparer.OrdinalIgnoreCase);
            if (pos >= 0) return true;
            int next = ~pos;
            return next < words.Length && words[next].StartsWith(prefix, StringComparison.OrdinalIgnoreCase);
        }

        private static bool IsWordInLayout(string word, bool russian)
        {
            for (int i = 0; i < word.Length; i++)
            {
                char ch = word[i];
                if (russian ? ((ch >= 'а' && ch <= 'я') || ch == 'ё') : (ch >= 'a' && ch <= 'z')) continue;
                if (!russian && ch == '\'' && i > 0 && i < word.Length - 1) continue;
                return false;
            }
            return true;
        }

        internal static bool IsNaturalCase(string word)
        {
            bool lower = false;
            int upperCount = 0;
            foreach (char ch in word)
            {
                if (char.IsLower(ch)) lower = true;
                if (char.IsUpper(ch)) upperCount++;
            }
            if (!lower) return upperCount > 0;
            return upperCount == 0 || (upperCount == 1 && char.IsUpper(word[0]));
        }

        private static HashSet<string> WordSet(string words)
        {
            return new HashSet<string>(words.Split(' '), StringComparer.OrdinalIgnoreCase);
        }

        // Look up bases and one affix in installed UTF-8 Hunspell dictionaries.
        // Only dictionary entries and explicitly flagged affixes count as evidence.
        private sealed class Lexicon
        {
            private readonly Dictionary<string, string> stems = new Dictionary<string, string>(StringComparer.Ordinal);
            private readonly HashSet<string> names = new HashSet<string>(StringComparer.Ordinal);
            private readonly Dictionary<string, List<Affix>> prefixes = new Dictionary<string, List<Affix>>(StringComparer.Ordinal);
            private readonly Dictionary<string, List<Affix>> suffixes = new Dictionary<string, List<Affix>>(StringComparer.Ordinal);
            private int[] prefixLengths = new int[0];
            private int[] suffixLengths = new int[0];
            private string[] prefixesOfWords = new string[0];

            internal bool HasPrefix(string prefix) { return LayoutEngine.HasPrefix(prefixesOfWords, prefix); }

            // Proper names from Hunspell are exact destinations only. Short names and
            // fragments are too ambiguous for a layout change during typing.
            internal bool IsFullName(string word) { return word.Length >= 5 && names.Contains(word); }

            internal static Lexicon Load(string language, string name)
            {
                foreach (string share in LibreOfficeShares())
                {
                    string path = Path.Combine(share, "extensions", "dict-" + language, name);
                    if (!File.Exists(path + ".dic") || !File.Exists(path + ".aff")) continue;
                    try
                    {
                        var result = new Lexicon();
                        result.ReadAffixes(path + ".aff");
                        result.ReadWords(path + ".dic");
                        result.prefixesOfWords = PrefixIndex(result.stems.Keys.Concat(result.names));
                        return result;
                    }
                    catch (IOException) { }
                    catch (UnauthorizedAccessException) { }
                }
                return new Lexicon();
            }

            private void ReadWords(string path)
            {
                using (var reader = new StreamReader(path, Encoding.UTF8, true))
                {
                    reader.ReadLine(); // Hunspell entry count
                    string line;
                    while ((line = reader.ReadLine()) != null)
                    {
                        int annotation = line.IndexOf('\t');
                        if (annotation >= 0) line = line.Substring(0, annotation);
                        int separator = line.IndexOf('/');
                        string word = separator < 0 ? line : line.Substring(0, separator);
                        string flags = separator < 0 ? "" : line.Substring(separator + 1);
                        if (word.Length < 2 || flags.Contains("!") || flags.Contains("c")) continue;
                        if (char.IsUpper(word[0])) names.Add(word.ToLowerInvariant());
                        else stems[word] = flags;
                    }
                }
            }

            private void ReadAffixes(string path)
            {
                foreach (string line in File.ReadLines(path, Encoding.UTF8))
                {
                    bool prefix = line.StartsWith("PFX ", StringComparison.Ordinal);
                    if (!prefix && !line.StartsWith("SFX ", StringComparison.Ordinal)) continue;
                    string[] parts = line.Split((char[])null, StringSplitOptions.RemoveEmptyEntries);
                    if (parts.Length < 5 || parts[1].Length != 1 || parts[3].Contains("/")) continue;
                    string ending = parts[3] == "0" ? "" : parts[3];
                    var index = prefix ? prefixes : suffixes;
                    List<Affix> rules;
                    if (!index.TryGetValue(ending, out rules)) index[ending] = rules = new List<Affix>();
                    rules.Add(new Affix(parts[1][0], parts[2], parts[4], prefix));
                }
                prefixLengths = prefixes.Keys.Select(k => k.Length).Distinct().OrderBy(n => n).ToArray();
                suffixLengths = suffixes.Keys.Select(k => k.Length).Distinct().OrderBy(n => n).ToArray();
            }

            internal bool Contains(string word, bool protectNames)
            {
                if (stems.ContainsKey(word) || (protectNames && names.Contains(word))) return true;
                if (stems.Count == 0) return false;
                return HasAffix(word, prefixes, prefixLengths, true) || HasAffix(word, suffixes, suffixLengths, false);
            }

            private bool HasAffix(string word, Dictionary<string, List<Affix>> index, int[] lengths, bool prefix)
            {
                foreach (int n in lengths)
                {
                    if (n >= word.Length) break;
                    int baseLength = word.Length - n;
                    List<Affix> rules;
                    string ending = prefix ? word.Substring(0, n) : word.Substring(baseLength);
                    if (!index.TryGetValue(ending, out rules)) continue;
                    string remainder = prefix ? word.Substring(n) : word.Substring(0, baseLength);
                    if (Matches(remainder, rules, prefix)) return true;
                }
                return false;
            }

            private bool Matches(string remainder, List<Affix> rules, bool prefix)
            {
                foreach (Affix rule in rules)
                {
                    string stem = prefix ? rule.Restore + remainder : remainder + rule.Restore;
                    string flags;
                    if (stems.TryGetValue(stem, out flags) && flags.IndexOf(rule.Flag) >= 0 && rule.Condition.IsMatch(stem))
                        return true;
                }
                return false;
            }
        }

        private sealed class Affix
        {
            internal readonly char Flag;
            internal readonly string Restore;
            internal readonly Regex Condition;

            internal Affix(char flag, string restore, string condition, bool prefix)
            {
                Flag = flag;
                Restore = restore == "0" ? "" : restore;
                Condition = new Regex(prefix ? "^" + condition : condition + "$", RegexOptions.CultureInvariant);
            }
        }
    }
}
