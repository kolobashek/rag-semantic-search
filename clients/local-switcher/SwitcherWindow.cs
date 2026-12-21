using System;
using System.Diagnostics;
using System.Drawing;
using System.Linq;
using System.Windows.Forms;

namespace LocalSwitcher
{
    internal sealed class SwitcherWindow : Form
    {
        readonly InputController input;
        readonly NotifyIcon tray;
        readonly TrayLanguage trayLanguage;
        readonly Timer companionTimer = new Timer { Interval = 2000 };
        bool companionRunning;
        readonly ContextMenuStrip menu;
        readonly ToolStripMenuItem automaticMenu;
        readonly CheckBox automatic;
        readonly NavigationButton programLink, previewLink;
        readonly Label title, description, status;
        readonly Panel pages;
        readonly ApplicationPicker picker;
        readonly TableLayoutPanel preview, footer;
        readonly TextBox editor;
        readonly Button apply;
        readonly string settingsError;
        bool dirty, changing, exitRequested;

        static bool OriginalIsRunning()
        {
            using (Process own = Process.GetCurrentProcess())
            {
                bool found = false;
                foreach (Process item in Process.GetProcessesByName("CarambaSwitcherPro"))
                    using (item) { try { found |= item.SessionId == own.SessionId; } catch (InvalidOperationException) {} }
                return found;
            }
        }

        static Label Label(string value, float size, Color color, bool bold)
        {
            return new Label { Text = value, AutoSize = true, ForeColor = color, BackColor = Color.Transparent,
                Font = SwitcherStyle.Typeface(size, bold), Margin = Padding.Empty, TextAlign = ContentAlignment.MiddleLeft };
        }

        internal SwitcherWindow(string initialWarning)
        {
            settingsError = initialWarning;
            Text = "LocalSwitcher — переключатель раскладки";
            Font = SwitcherStyle.Typeface(10F, false);
            AutoScaleMode = AutoScaleMode.Dpi;
            BackColor = SwitcherStyle.Surface;
            MinimumSize = new Size(840, 585);
            ClientSize = new Size(995, 655);
            StartPosition = FormStartPosition.CenterScreen;
            Icon = Icon.ExtractAssociatedIcon(Application.ExecutablePath);

            var shell = new TableLayoutPanel { Dock = DockStyle.Fill, ColumnCount = 2, RowCount = 1, Margin = Padding.Empty };
            shell.ColumnStyles.Add(new ColumnStyle(SizeType.Absolute, 202));
            shell.ColumnStyles.Add(new ColumnStyle(SizeType.Percent, 100));
            shell.RowStyles.Add(new RowStyle(SizeType.Percent, 100));
            Controls.Add(shell);
            var rail = new TableLayoutPanel { Dock = DockStyle.Fill, ColumnCount = 1, RowCount = 8,
                Padding = new Padding(12, 14, 12, 12), Margin = Padding.Empty, BackColor = SwitcherStyle.Rail };
            rail.ColumnStyles.Add(new ColumnStyle(SizeType.Percent, 100));
            foreach (int height in new[] { 95, 46, 46, 46, 0, 25, 42, 48 })
                rail.RowStyles.Add(height == 0 ? new RowStyle(SizeType.Percent, 100) : new RowStyle(SizeType.Absolute, height));
            shell.Controls.Add(rail, 0, 0);

            var brand = new FlowLayoutPanel { Dock = DockStyle.Fill, WrapContents = false, Margin = Padding.Empty,
                Padding = new Padding(3, 5, 0, 0) };
            var logo = new PictureBox { Size = new Size(37, 37), Image = Icon.ToBitmap(), SizeMode = PictureBoxSizeMode.Zoom,
                Margin = new Padding(0, 1, 7, 0) };
            var brandText = new FlowLayoutPanel { AutoSize = true, FlowDirection = FlowDirection.TopDown, WrapContents = false, Margin = Padding.Empty };
            brandText.Controls.Add(Label("LocalSwitcher", 13F, Color.White, true));
            brandText.Controls.Add(Label("Русский / English", 8.5F, Color.FromArgb(177, 201, 219), false));
            brand.Controls.Add(logo);
            brand.Controls.Add(brandText);
            rail.Controls.Add(brand, 0, 0);
            programLink = new NavigationButton("Программы", NavigationIcon.Apps);
            previewLink = new NavigationButton("Проверка ввода", NavigationIcon.Keyboard);
            var settings = new NavigationButton("Настройки", NavigationIcon.Settings);
            rail.Controls.Add(programLink, 0, 1);
            rail.Controls.Add(previewLink, 0, 2);
            rail.Controls.Add(settings, 0, 3);
            var autoLabel = Label("Автоисправление", 9F, Color.FromArgb(193, 212, 227), false);
            autoLabel.Anchor = AnchorStyles.Left;
            autoLabel.Margin = new Padding(5, 0, 0, 0);
            rail.Controls.Add(autoLabel, 0, 5);
            automatic = new CheckBox { Appearance = Appearance.Button, AutoSize = false, Dock = DockStyle.Fill,
                FlatStyle = FlatStyle.Flat, Checked = CorrectionOptions.Current.Automatic, TextAlign = ContentAlignment.MiddleCenter,
                AccessibleName = "Автоисправление", Cursor = Cursors.Hand, UseVisualStyleBackColor = false,
                Margin = new Padding(2, 0, 2, 6), Font = SwitcherStyle.Typeface(9.5F, true) };
            automatic.FlatAppearance.BorderSize = 1;
            rail.Controls.Add(automatic, 0, 6);
            var hide = new NavigationButton("Свернуть в трей", NavigationIcon.Tray);
            rail.Controls.Add(hide, 0, 7);

            var main = new TableLayoutPanel { Dock = DockStyle.Fill, RowCount = 4, ColumnCount = 1, Margin = Padding.Empty,
                Padding = new Padding(24, 19, 24, 14), BackColor = SwitcherStyle.Surface };
            main.ColumnStyles.Add(new ColumnStyle(SizeType.Percent, 100));
            main.RowStyles.Add(new RowStyle(SizeType.AutoSize));
            main.RowStyles.Add(new RowStyle(SizeType.AutoSize));
            main.RowStyles.Add(new RowStyle(SizeType.Percent, 100));
            main.RowStyles.Add(new RowStyle(SizeType.AutoSize));
            shell.Controls.Add(main, 1, 0);
            title = Label("", 23F, SwitcherStyle.Ink, true);
            description = Label("", 10F, SwitcherStyle.Muted, false);
            description.Margin = new Padding(0, 3, 0, 20);
            main.Controls.Add(title, 0, 0);
            main.Controls.Add(description, 0, 1);
            pages = new Panel { Dock = DockStyle.Fill, Margin = Padding.Empty };
            main.Controls.Add(pages, 0, 2);

            picker = new ApplicationPicker(CorrectionOptions.Current) { Dock = DockStyle.Fill, Margin = Padding.Empty };
            pages.Controls.Add(picker);
            preview = new TableLayoutPanel { Dock = DockStyle.Fill, ColumnCount = 1, RowCount = 4, BackColor = SwitcherStyle.Canvas,
                Padding = new Padding(18), Margin = Padding.Empty, Visible = false };
            preview.ColumnStyles.Add(new ColumnStyle(SizeType.Percent, 100));
            preview.RowStyles.Add(new RowStyle(SizeType.AutoSize));
            preview.RowStyles.Add(new RowStyle(SizeType.Percent, 100));
            preview.RowStyles.Add(new RowStyle(SizeType.AutoSize));
            preview.RowStyles.Add(new RowStyle(SizeType.AutoSize));
            var sampleLabel = Label("Текст для проверки", 11F, SwitcherStyle.Ink, true);
            sampleLabel.Margin = new Padding(0, 0, 0, 8);
            preview.Controls.Add(sampleLabel, 0, 0);
            editor = new TextBox { Multiline = true, AcceptsReturn = true, Dock = DockStyle.Fill, Font = SwitcherStyle.Typeface(15F, false),
                AccessibleName = "Текст для проверки", ScrollBars = ScrollBars.Vertical, BorderStyle = BorderStyle.FixedSingle,
                BackColor = Color.White, ForeColor = SwitcherStyle.Ink, Margin = Padding.Empty };
            preview.Controls.Add(editor, 0, 1);
            var sample = Label("Наберите ghbdtn в английской раскладке. Приветствие появится по-русски ещё до пробела.",
                10F, SwitcherStyle.Ink, false);
            sample.Margin = new Padding(0, 12, 0, 3);
            sample.Dock = DockStyle.Fill;
            preview.Controls.Add(sample, 0, 2);
            var manualHint = Label("Ctrl+F12 меняет раскладку слова или выделения. Ctrl+Alt+Backspace отменяет последнюю замену.", 9.5F, SwitcherStyle.Muted, false);
            manualHint.Dock = DockStyle.Fill;
            preview.Controls.Add(manualHint, 0, 3);
            pages.Controls.Add(preview);

            footer = new TableLayoutPanel { Dock = DockStyle.Fill, ColumnCount = 2, RowCount = 1, Margin = new Padding(0, 10, 0, 0),
                AutoSize = true, AutoSizeMode = AutoSizeMode.GrowAndShrink };
            footer.ColumnStyles.Add(new ColumnStyle(SizeType.Percent, 100));
            footer.ColumnStyles.Add(new ColumnStyle(SizeType.AutoSize));
            status = Label("", 9F, SwitcherStyle.Muted, false);
            status.Anchor = AnchorStyles.Left;
            status.Margin = new Padding(0, 0, 10, 0);
            status.Dock = DockStyle.Fill;
            apply = SwitcherStyle.Button("Применить", true);
            apply.AccessibleName = "Применить правила программ";
            footer.Controls.Add(status, 0, 0);
            footer.Controls.Add(apply, 1, 0);
            main.Controls.Add(footer, 0, 3);

            CorrectionOptions.MainWindow = Handle;
            input = new InputController();
            input.Automatic = automatic.Checked;
            menu = new ContextMenuStrip();
            menu.Items.Add("Программы", null, delegate { OpenWindow(); SetPage(true); });
            automaticMenu = new ToolStripMenuItem("Автоисправление", null, delegate { automatic.Checked = !automatic.Checked; });
            menu.Items.Add(automaticMenu);
            menu.Items.Add("Настройки…", null, delegate { OpenSettings(); });
            menu.Items.Add(new ToolStripSeparator());
            menu.Items.Add("Выход", null, delegate { ExitFromTray(); });
            tray = new NotifyIcon { Text = "LocalSwitcher", Icon = Icon, ContextMenuStrip = menu, Visible = true };
            trayLanguage = new TrayLanguage(tray, menu);
            tray.DoubleClick += delegate { OpenWindow(); };
            programLink.Click += delegate { SetPage(true); };
            previewLink.Click += delegate { SetPage(false); };
            settings.Click += delegate { OpenSettings(); };
            hide.Click += delegate { Hide(); };
            apply.Click += delegate { SavePrograms(); };
            picker.Changed += delegate { dirty = IsDraftChanged(); UpdateStatus(); };
            input.AutomaticToggled += delegate(bool enabled) { automatic.Checked = enabled; };
            automatic.CheckedChanged += delegate { SaveAutomatic(); };
            SetPage(true);
            UpdateInputOptions();
            companionTimer.Tick += delegate
            {
                bool running = OriginalIsRunning();
                if (running != companionRunning) ApplyInputOptions(running);
            };
            companionTimer.Start();
            RefreshAutomaticControl();
            FormClosing += OnClosing;
        }

        bool IsDraftChanged()
        {
            Preferences p = CorrectionOptions.Current;
            if (picker.OnlySelected != p.OnlySelected || picker.AppRules.Length != p.AppRules.Length) return true;
            var saved = p.AppRules.ToDictionary(r => r.Key, r => r.Enabled, StringComparer.OrdinalIgnoreCase);
            return picker.AppRules.Any(r => !saved.ContainsKey(r.Key) || saved[r.Key] != r.Enabled);
        }

        void SetPage(bool programs)
        {
            CorrectionOptions.PreviewEditor = programs ? IntPtr.Zero : editor.Handle;
            picker.Visible = programs;
            preview.Visible = !programs;
            (programs ? (Control)picker : preview).BringToFront();
            programLink.Selected = programs;
            previewLink.Selected = !programs;
            programLink.BackColor = programs ? SwitcherStyle.ActiveRail : SwitcherStyle.Rail;
            previewLink.BackColor = programs ? SwitcherStyle.Rail : SwitcherStyle.ActiveRail;
            programLink.Invalidate();
            previewLink.Invalidate();
            title.Text = programs ? "Программы" : "Проверка ввода";
            UpdateDescription();
            footer.Visible = programs;
            if (!programs) editor.Focus();
            UpdateStatus();
        }

        void UpdateDescription()
        {
            if (companionRunning)
                description.Text = "Пока запущена Caramba, LocalSwitcher не обрабатывает Shift и Pause.";
            else
                description.Text = programLink.Selected ? "Правило для программы действует во всех её окнах." :
                    "Попробуйте автоматическое и ручное исправление текста.";
        }

        void UpdateStatus()
        {
            apply.Enabled = dirty;
            if (settingsError != null) { status.Text = settingsError; return; }
            if (dirty) { status.Text = "Есть изменения. Нажмите «Применить», чтобы включить новые правила."; return; }
            Preferences p = CorrectionOptions.Current;
            int enabled = p.AppRules.Count(r => r.Enabled), disabled = p.AppRules.Count(r => !r.Enabled);
            status.Text = p.OnlySelected ? (enabled == 0 ? "Пока действует только поле «Проверка ввода»." :
                "Программ с включённым переключением — " + enabled + ".") :
                (disabled == 0 ? "Переключатель действует во всех поддерживаемых приложениях." :
                "Переключатель включён. Программ в исключениях — " + disabled + ".");
        }

        bool SavePrograms()
        {
            var next = CorrectionOptions.Current.Copy();
            next.OnlySelected = picker.OnlySelected;
            next.AppRules = picker.AppRules;
            try { CorrectionOptions.Save(next); }
            catch (Exception ex) { MessageBox.Show(this, ex.Message, Text, MessageBoxButtons.OK, MessageBoxIcon.Error); return false; }
            dirty = false;
            input.RefreshApplicationRules();
            UpdateInputOptions();
            UpdateStatus();
            return true;
        }

        void UpdateInputOptions()
        {
            ApplyInputOptions(OriginalIsRunning());
        }

        void ApplyInputOptions(bool original)
        {
            companionRunning = original;
            UpdateDescription();
            input.SingleShift = !original && CorrectionOptions.Current.SingleShift;
            input.DoubleShift = !original && CorrectionOptions.Current.DoubleShift;
            input.BothShift = !original && CorrectionOptions.Current.BothShift;
            input.SetPauseHotKey(!original);
        }

        void SaveAutomatic()
        {
            if (changing) return;
            Preferences p = CorrectionOptions.Current.Copy();
            p.Automatic = automatic.Checked;
            try { CorrectionOptions.Save(p); }
            catch (Exception ex)
            {
                changing = true;
                automatic.Checked = CorrectionOptions.Current.Automatic;
                changing = false;
                MessageBox.Show(this, ex.Message, Text);
            }
            RefreshAutomaticControl();
        }

        void RefreshAutomaticControl()
        {
            bool on = automatic.Checked;
            automatic.Text = on ? "Включено" : "Выключено";
            automaticMenu.Checked = input.Automatic = on;
            automatic.ForeColor = on ? Color.FromArgb(164, 242, 222) : Color.White;
            automatic.FlatAppearance.BorderColor = on ? Color.FromArgb(66, 122, 118) : SwitcherStyle.ActiveRail;
            automatic.FlatAppearance.CheckedBackColor = Color.FromArgb(32, 75, 74);
            automatic.BackColor = on ? automatic.FlatAppearance.CheckedBackColor : SwitcherStyle.ActiveRail;
        }

        void OpenSettings()
        {
            OpenWindow();
            input.Suspended = true;
            try
            {
                using (var dialog = new PreferencesWindow())
                {
                    dialog.Icon = Icon;
                    dialog.ShowDialog(this);
                }
            }
            finally { input.Suspended = false; }
            UpdateInputOptions();
        }

        internal bool TryExternalExit()
        {
            if (exitRequested || input.Suspended) return false;
            if (dirty)
            {
                OpenWindow();
                SetPage(true);
                return false;
            }
            ExitFromTray();
            return IsDisposed;
        }

        void ExitFromTray()
        {
            if (exitRequested) return;
            exitRequested = true;
            try { Close(); }
            finally { exitRequested = false; }
        }

        void OnClosing(object sender, FormClosingEventArgs e)
        {
            if (e.CloseReason != CloseReason.UserClosing) return;
            if (!exitRequested)
            {
                e.Cancel = true;
                Hide();
                return;
            }
            if (!dirty) return;
            // Give the save prompt a visible owner when Exit is chosen with the main window hidden.
            OpenWindow();
            var choice = MessageBox.Show(this, "Сохранить изменения правил программ?", "LocalSwitcher",
                MessageBoxButtons.YesNoCancel, MessageBoxIcon.Question);
            e.Cancel = choice == DialogResult.Cancel || (choice == DialogResult.Yes && !SavePrograms());
        }

        internal void OpenWindow()
        {
            Show();
            if (WindowState == FormWindowState.Minimized) WindowState = FormWindowState.Normal;
            Activate();
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                companionTimer.Dispose();
                if (trayLanguage != null) trayLanguage.Dispose();
                CorrectionOptions.PreviewEditor = CorrectionOptions.MainWindow = IntPtr.Zero;
                if (input != null) input.Dispose();
                if (tray != null) { tray.Visible = false; tray.Dispose(); }
                if (menu != null) menu.Dispose();
            }
            base.Dispose(disposing);
        }
    }
}
