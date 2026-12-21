using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Media;
using System.Runtime.InteropServices;
using System.Xml.Linq;

namespace LocalSwitcher
{
    internal sealed class AppRule
    {
        internal readonly string Key, Name;
        internal readonly bool Enabled;

        internal AppRule(string key, string name, bool enabled)
        {
            Key = key;
            Name = name;
            Enabled = enabled;
        }
    }

    internal sealed class Preferences
    {
        internal bool Automatic = true;
        internal bool Typos = true;
        internal bool UseYo = true;
        internal bool CapitalizeSentences = true;
        internal bool DoubleSpacePeriod = true;
        internal bool Grammar = true;
        internal bool Sound;
        internal bool SingleShift = true;
        internal bool DoubleShift = true;
        internal bool BothShift = true;
        internal string[] Words = new string[0];
        internal bool OnlySelected;
        internal AppRule[] AppRules = new AppRule[0];
        internal string[] Rules = new string[0];

        internal Preferences Copy() { return (Preferences)MemberwiseClone(); }
    }

    internal static class CorrectionOptions
    {
        internal static Preferences Current { get; private set; }
        internal static readonly string SettingsPath = Path.Combine(
            Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData),
            "LocalSwitcher", "settings.xml");
        static readonly StringComparer Comparer = StringComparer.OrdinalIgnoreCase;
        static HashSet<string> exceptions = new HashSet<string>(Comparer);
        sealed class WindowPolicy
        {
            internal readonly bool OnlySelected, HasPathRules;
            internal readonly Dictionary<string, bool> Rules = new Dictionary<string, bool>(StringComparer.OrdinalIgnoreCase);
            internal WindowPolicy(Preferences p)
            {
                OnlySelected = p.OnlySelected;
                foreach (AppRule rule in p.AppRules)
                {
                    Rules[rule.Key] = rule.Enabled;
                    if (rule.Key.StartsWith("path:", StringComparison.OrdinalIgnoreCase)) HasPathRules = true;
                }
            }
        }
        static volatile WindowPolicy windowPolicy;
        internal static IntPtr MainWindow, PreviewEditor;

        internal static bool HasApplicationFilter
        {
            get { var policy = windowPolicy; return policy.OnlySelected || policy.Rules.Count != 0; }
        }

        internal static bool IsOwnWindow(IntPtr window) { return window != IntPtr.Zero && window == MainWindow; }

        internal static bool AllowsWindow(IntPtr window)
        {
            if (window == IntPtr.Zero) return false;
            if (IsOwnWindow(window))
            {
                uint process;
                uint thread = InputNative.GetWindowThreadProcessId(window, out process);
                var gui = new InputNative.GuiThreadInfo { Size = Marshal.SizeOf(typeof(InputNative.GuiThreadInfo)) };
                return PreviewEditor != IntPtr.Zero && thread != 0 && InputNative.GetGUIThreadInfo(thread, ref gui)
                    && gui.Focus == PreviewEditor;
            }
            var policy = windowPolicy;
            if (policy.Rules.Count == 0) return !policy.OnlySelected;
            bool enabled;
            if (policy.HasPathRules)
            {
                string pathKey = ApplicationCatalog.PathKeyForWindow(window);
                if (pathKey != null && policy.Rules.TryGetValue(pathKey, out enabled)) return enabled;
            }
            string key = ApplicationCatalog.KeyForWindow(window);
            if (key != null && policy.Rules.TryGetValue(key, out enabled)) return enabled;
            string executable = ApplicationCatalog.ExecutableKeyForWindow(window);
            return executable != null && policy.Rules.TryGetValue(executable, out enabled) ? enabled : !policy.OnlySelected;
        }
        static Dictionary<string, string> rules = new Dictionary<string, string>(Comparer);
        static readonly Dictionary<string, string> Typos = MakeRules(new[] {
            "сегодян=сегодня", "севодня=сегодня", "првиет=привет", "пирвет=привет",
            "спаисбо=спасибо", "спасбио=спасибо", "пожалуста=пожалуйста", "пожалуйтса=пожалуйста",
            "пажалуйста=пожалуйста", "здавствуйте=здравствуйте", "здарвствуйте=здравствуйте",
            "опечакта=опечатка", "докумнет=документ", "клавитаура=клавиатура",
            "раскалдка=раскладка", "сожелению=сожалению",
            "teh=the", "recieve=receive", "recieved=received", "becuase=because", "definately=definitely",
            "adress=address", "hapen=happen", "wierd=weird", "langauge=language", "thnaks=thanks",
            "mesage=message", "tommorow=tomorrow", "seperate=separate", "enviroment=environment"
        });
        static readonly Dictionary<string, string> Yo = MakeRules(new[] {
            "елка=ёлка", "елку=ёлку", "елочка=ёлочка", "ежик=ёжик", "ежика=ёжика",
            "береза=берёза", "березы=берёзы", "березовый=берёзовый", "самолет=самолёт",
            "самолеты=самолёты", "вертолет=вертолёт", "ребенок=ребёнок", "ребенка=ребёнка",
            "съемка=съёмка", "съемки=съёмки", "съемку=съёмку", "объем=объём",
            "объема=объёма", "партнер=партнёр", "актер=актёр", "серьезный=серьёзный"
        });

        static CorrectionOptions() { Apply(new Preferences()); }

        static Dictionary<string, string> MakeRules(IEnumerable<string> lines)
        {
            var result = new Dictionary<string, string>(Comparer);
            foreach (string line in lines)
            {
                int split = line.IndexOf('=');
                if (split <= 0 || split == line.Length - 1)
                    throw new FormatException("Введите каждое правило в виде слово=замена.");
                string from = line.Substring(0, split).Trim();
                string to = line.Substring(split + 1).Trim();
                if (from.Length == 0 || to.Length == 0 || from.Any(char.IsWhiteSpace))
                    throw new FormatException("Слева от знака равенства укажите одно слово.");
                result[from] = to;
            }
            return result;
        }

        internal static void Apply(Preferences p)
        {
            var newRules = MakeRules(p.Rules);
            exceptions = new HashSet<string>(p.Words, Comparer);
            windowPolicy = new WindowPolicy(p);
            rules = newRules;
            Current = p;
        }

        internal static void Load()
        {
            Apply(Read(File.Exists(SettingsPath) ? XElement.Load(SettingsPath) : null));
        }

        internal static Preferences Read(XElement xml)
        {
            var p = new Preferences();
            if (xml == null) return p;
            p.Automatic = (bool?)xml.Attribute("automatic") ?? p.Automatic;
            p.Typos = (bool?)xml.Attribute("typos") ?? p.Typos;
            p.CapitalizeSentences = (bool?)xml.Attribute("capitalizeSentences") ?? p.CapitalizeSentences;
            p.DoubleSpacePeriod = (bool?)xml.Attribute("doubleSpacePeriod") ?? p.DoubleSpacePeriod;
            p.Grammar = (bool?)xml.Attribute("grammar") ?? p.Grammar;
            p.UseYo = (bool?)xml.Attribute("yo") ?? p.UseYo;
            p.Sound = (bool?)xml.Attribute("sound") ?? p.Sound;
            p.SingleShift = (bool?)xml.Attribute("singleShift") ?? p.SingleShift;
            p.DoubleShift = (bool?)xml.Attribute("doubleShift") ?? p.DoubleShift;
            p.BothShift = (bool?)xml.Attribute("bothShift") ?? p.BothShift;
            p.Words = xml.Elements("word").Select(x => x.Value).ToArray();
            p.OnlySelected = (bool?)xml.Attribute("onlySelected") ?? p.OnlySelected;
            var appRules = new Dictionary<string, AppRule>(Comparer);
            foreach (var legacy in xml.Elements("program"))
            {
                string exe = Path.GetFileName(legacy.Value.Trim());
                if (string.IsNullOrWhiteSpace(exe)) continue;
                if (!exe.EndsWith(".exe", StringComparison.OrdinalIgnoreCase)) exe += ".exe";
                string key = "exe:" + exe.ToLowerInvariant();
                appRules[key] = new AppRule(key, exe, false);
            }
            foreach (var app in xml.Elements("application"))
            {
                string key = (string)app.Attribute("key");
                bool enabled;
                if (string.IsNullOrWhiteSpace(key) || !bool.TryParse((string)app.Attribute("enabled"), out enabled)) continue;
                appRules[key] = new AppRule(key, (string)app.Attribute("name") ?? key, enabled);
            }
            p.AppRules = appRules.Values.OrderBy(r => r.Key, Comparer).ToArray();
            p.Rules = xml.Elements("rule").Select(x => x.Value).ToArray();
            return p;
        }

        internal static XElement Write(Preferences p)
        {
            return new XElement("settings", new XAttribute("automatic", p.Automatic),
                new XAttribute("typos", p.Typos), new XAttribute("yo", p.UseYo), new XAttribute("sound", p.Sound),
                new XAttribute("capitalizeSentences", p.CapitalizeSentences),
                new XAttribute("doubleSpacePeriod", p.DoubleSpacePeriod), new XAttribute("grammar", p.Grammar),
                new XAttribute("singleShift", p.SingleShift), new XAttribute("doubleShift", p.DoubleShift),
                new XAttribute("bothShift", p.BothShift),
                new XAttribute("onlySelected", p.OnlySelected),
                p.Words.Select(w => new XElement("word", w)),
                p.AppRules.OrderBy(a => a.Key, Comparer).Select(a => new XElement("application",
                    new XAttribute("key", a.Key), new XAttribute("name", a.Name), new XAttribute("enabled", a.Enabled))),
                p.Rules.Select(s => new XElement("rule", s)));
        }

        internal static void Save(Preferences p)
        {
            MakeRules(p.Rules);
            var xml = Write(p);
            Directory.CreateDirectory(Path.GetDirectoryName(SettingsPath));
            string tmp = SettingsPath + "." + Guid.NewGuid().ToString("N") + ".tmp";
            try
            {
                xml.Save(tmp);
                if (File.Exists(SettingsPath)) File.Replace(tmp, SettingsPath, null);
                else File.Move(tmp, SettingsPath);
                Apply(p);
            }
            finally { if (File.Exists(tmp)) File.Delete(tmp); }
        }

        static string MatchCase(string original, string value)
        {
            if (original.All(c => !char.IsLetter(c) || char.IsUpper(c))) return value.ToUpperInvariant();
            if (char.IsUpper(original[0])) return char.ToUpperInvariant(value[0]) + value.Substring(1);
            return value;
        }

        static bool TrySpelling(string original, out string replacement)
        {
            replacement = null;
            if (original.Length < 2 || original.Skip(1).Any(char.IsUpper)) return false;
            return (Current.Typos && Typos.TryGetValue(original, out replacement))
                || (Current.UseYo && Yo.TryGetValue(original, out replacement))
                || SpellingDictionary.TryFind(original, Current.Typos, Current.UseYo, out replacement);
        }

        public static string AutomaticReplacement(string original, bool toRussian, uint processId, out bool switchLayout)
        {
            return AutomaticReplacement(original, toRussian, false, out switchLayout);
        }

        internal static string AutomaticReplacement(string original, bool toRussian, bool layoutOnly, out bool switchLayout)
        {
            switchLayout = false;
            if (string.IsNullOrEmpty(original) || exceptions.Contains(original)) return null;
            string value;
            if (!layoutOnly && rules.TryGetValue(original, out value))
            {
                switchLayout = toRussian ? value.Any(IsRussian) : value.Any(IsEnglish);
                return MatchCase(original, value);
            }
            if (!layoutOnly && TrySpelling(original, out value)) return MatchCase(original, value);
            if (!LayoutEngine.ShouldConvert(original, toRussian)) return null;
            string converted = LayoutEngine.ConvertWord(original, toRussian);
            if (exceptions.Contains(converted)) return null;
            switchLayout = true;
            return !layoutOnly && TrySpelling(converted, out value) ? MatchCase(converted, value) : converted;
        }

        internal static bool HasWordOverride(string word)
        {
            return exceptions.Contains(word) || rules.ContainsKey(word);
        }

        static bool IsRussian(char c) { return (c >= 'А' && c <= 'я') || c == 'ё' || c == 'Ё'; }
        static bool IsEnglish(char c) { return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z'); }
        public static void NotifyCorrected() { if (Current.Sound) SystemSounds.Asterisk.Play(); }
    }
}
