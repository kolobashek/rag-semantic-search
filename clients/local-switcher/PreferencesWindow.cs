using System;
using System.Drawing;
using System.Linq;
using System.Windows.Forms;

namespace LocalSwitcher
{
    internal sealed class PreferencesWindow : Form
    {
        readonly CheckBox typos, yo, sound, capitalize, doubleSpace, grammar;
        readonly CheckBox singleShift, doubleShift, bothShift;
        readonly TextBox words, rules;

        internal PreferencesWindow()
        {
            Text = "Настройки переключателя";
            Font = SwitcherStyle.Typeface(10F, false);
            ForeColor = SwitcherStyle.Ink;
            BackColor = SwitcherStyle.Canvas;
            AutoScaleMode = AutoScaleMode.Dpi;
            StartPosition = FormStartPosition.CenterParent;
            ClientSize = new Size(686, 558);
            MinimumSize = new Size(570, 465);
            MinimizeBox = false;
            ShowInTaskbar = false;

            var body = new TableLayoutPanel { Dock = DockStyle.Fill, Padding = new Padding(20, 15, 20, 14),
                ColumnCount = 1, RowCount = 3, BackColor = BackColor };
            body.ColumnStyles.Add(new ColumnStyle(SizeType.Percent, 100F));
            body.RowStyles.Add(new RowStyle(SizeType.AutoSize));
            body.RowStyles.Add(new RowStyle(SizeType.Percent, 100F));
            body.RowStyles.Add(new RowStyle(SizeType.AutoSize));
            Controls.Add(body);
            body.Controls.Add(new Label { Text = "Настройки", Font = SwitcherStyle.Typeface(20F, true),
                AutoSize = true, Margin = new Padding(0, 0, 0, 10) }, 0, 0);
            var tabs = new TabControl { Dock = DockStyle.Fill, Margin = Padding.Empty, Padding = new Point(10, 5) };
            body.Controls.Add(tabs, 0, 1);

            Preferences p = CorrectionOptions.Current;
            var flags = OptionsPage(tabs, "Набор текста");
            Section(flags, "Исправления", 0);
            typos = AddFlag(flags, "Исправлять опечатки", p.Typos);
            yo = AddFlag(flags, "Заменять е на ё", p.UseYo);
            grammar = AddFlag(flags, "Исправлять типичные грамматические ошибки", p.Grammar);
            Note(flags, "Правила охватывают отдельные выражения на русском и английском языках.");
            sound = AddFlag(flags, "Воспроизводить звук при исправлении", p.Sound);
            Section(flags, "Оформление текста", 13);
            capitalize = AddFlag(flags, "Начинать предложение с заглавной буквы", p.CapitalizeSentences);
            doubleSpace = AddFlag(flags, "Двойной пробел — поставить точку и пробел", p.DoubleSpacePeriod);
            Note(flags, "В поиске оформление отключено. В полях пароля отключены все исправления и жесты смены раскладки.");

            var keys = OptionsPage(tabs, "Клавиши");
            Section(keys, "Переключение раскладки", 0);
            singleShift = AddFlag(keys, "Один Shift — сменить язык ввода", p.SingleShift);
            doubleShift = AddFlag(keys, "Двойной Shift — исправить слово или выделение", p.DoubleShift);
            bothShift = AddFlag(keys, "Оба Shift вместе — включить или выключить автоматику", p.BothShift);
            Note(keys, "Жесты Shift действуют, когда Caramba Switcher Pro закрыта.");
            Section(keys, "Отмена", 13);
            Note(keys, "Ctrl+Alt+Backspace отменяет последнюю замену.");

            words = ListPage(tabs, "Слова-исключения", "По одному слову на строку.", p.Words);
            rules = ListPage(tabs, "Свои замены", "По одному правилу на строку. Например, спс=спасибо.", p.Rules);
            var buttons = new FlowLayoutPanel { AutoSize = true, Dock = DockStyle.Fill, Margin = Padding.Empty,
                Padding = new Padding(0, 12, 0, 0), FlowDirection = FlowDirection.RightToLeft };
            var save = SwitcherStyle.Button("Сохранить", true);
            save.Margin = Padding.Empty;
            var cancel = SwitcherStyle.Button("Отмена", false);
            cancel.Margin = new Padding(0, 0, 8, 0);
            cancel.DialogResult = DialogResult.Cancel;
            save.Click += delegate
            {
                var next = CorrectionOptions.Current.Copy();
                next.Typos = typos.Checked;
                next.UseYo = yo.Checked;
                next.Sound = sound.Checked;
                next.CapitalizeSentences = capitalize.Checked;
                next.DoubleSpacePeriod = doubleSpace.Checked;
                next.Grammar = grammar.Checked;
                next.SingleShift = singleShift.Checked;
                next.DoubleShift = doubleShift.Checked;
                next.BothShift = bothShift.Checked;
                next.Words = Lines(words);
                next.Rules = Lines(rules);
                try { CorrectionOptions.Save(next); DialogResult = DialogResult.OK; }
                catch (Exception ex) { MessageBox.Show(this, ex.Message, Text, MessageBoxButtons.OK, MessageBoxIcon.Warning); }
            };
            buttons.Controls.Add(save);
            buttons.Controls.Add(cancel);
            body.Controls.Add(buttons, 0, 2);
            CancelButton = cancel;
        }

        static FlowLayoutPanel OptionsPage(TabControl tabs, string name)
        {
            var page = new TabPage(name) { BackColor = SwitcherStyle.Surface };
            var panel = new FlowLayoutPanel { Dock = DockStyle.Fill, Padding = new Padding(13, 9, 13, 9),
                FlowDirection = FlowDirection.TopDown, WrapContents = false, AutoScroll = true };
            page.Controls.Add(panel);
            tabs.TabPages.Add(page);
            return panel;
        }

        static void Note(Control parent, string text)
        {
            parent.Controls.Add(new Label { Text = text, AutoSize = true, ForeColor = SwitcherStyle.Muted,
                MaximumSize = new Size(435, 0), Margin = new Padding(0, 3, 0, 5) });
        }

        static void Section(Control parent, string title, int top)
        {
            parent.Controls.Add(new Label { Text = title, Font = SwitcherStyle.Typeface(12F, true),
                ForeColor = SwitcherStyle.Ink, AutoSize = true, Margin = new Padding(0, top, 0, 4) });
        }

        static CheckBox AddFlag(Control parent, string label, bool value)
        {
            var box = new CheckBox { Text = label, Checked = value, AutoSize = true,
                Margin = new Padding(0, 2, 0, 2) };
            parent.Controls.Add(box);
            return box;
        }

        static TextBox ListPage(TabControl tabs, string title, string instructions, string[] values)
        {
            var page = new TabPage(title) { BackColor = SwitcherStyle.Surface };
            var body = new TableLayoutPanel { Dock = DockStyle.Fill, Padding = new Padding(13), ColumnCount = 1, RowCount = 2 };
            body.RowStyles.Add(new RowStyle(SizeType.AutoSize));
            body.RowStyles.Add(new RowStyle(SizeType.Percent, 100F));
            var text = new TextBox { Multiline = true, AcceptsReturn = true, Dock = DockStyle.Fill, Lines = values,
                AccessibleName = title, Margin = Padding.Empty, ScrollBars = ScrollBars.Vertical };
            body.Controls.Add(new Label { Text = instructions, AutoSize = true, ForeColor = SwitcherStyle.Muted,
                Margin = new Padding(0, 0, 0, 8) }, 0, 0);
            body.Controls.Add(text, 0, 1);
            page.Controls.Add(body);
            tabs.TabPages.Add(page);
            return text;
        }

        static string[] Lines(TextBox text)
        {
            return text.Lines.Select(s => s.Trim()).Where(s => s.Length > 0).Distinct(StringComparer.OrdinalIgnoreCase).ToArray();
        }
    }
}
