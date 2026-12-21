using System;
using System.Collections.Generic;
using System.Drawing;
using System.Linq;
using System.Runtime.InteropServices;
using System.Threading;
using System.Windows.Forms;

namespace LocalSwitcher
{
    internal sealed class ApplicationPicker : UserControl
    {
        static readonly StringComparer KeysComparer = StringComparer.OrdinalIgnoreCase;
        readonly Dictionary<string, AppRule> rules = new Dictionary<string, AppRule>(KeysComparer);
        readonly ComboBox mode;
        readonly TextBox search;
        readonly ListView list;
        readonly Label hint, status;
        readonly Button refresh, include, exclude, clear;
        readonly AppIcons icons;
        readonly System.Windows.Forms.Timer findTimer = new System.Windows.Forms.Timer { Interval = 140 };
        readonly System.Windows.Forms.Timer runningTimer = new System.Windows.Forms.Timer { Interval = 3500 };
        List<CatalogApp> catalog = new List<CatalogApp>(), rows = new List<CatalogApp>(), visible = new List<CatalogApp>();
        bool loading, fullScan, fullQueued, attempted;
        int selectedFilter;
        string loadError;
        internal event EventHandler Changed;
        internal bool OnlySelected { get { return mode.SelectedIndex == 1; } }
        internal AppRule[] AppRules
        {
            get { return rules.Values.OrderBy(r => r.Key, KeysComparer).ToArray(); }
        }

        internal ApplicationPicker(Preferences current)
        {
            Dock = DockStyle.Fill;
            BackColor = SwitcherStyle.Surface;
            ForeColor = SwitcherStyle.Ink;
            foreach (AppRule rule in current.AppRules)
                if (!String.IsNullOrEmpty(rule.Key)) rules[rule.Key] = rule;

            var body = new TableLayoutPanel { Dock = DockStyle.Fill, ColumnCount = 1, RowCount = 6,
                BackColor = BackColor, Margin = Padding.Empty, Padding = new Padding(12, 10, 12, 8) };
            body.ColumnStyles.Add(new ColumnStyle(SizeType.Percent, 100F));
            for (int i = 0; i < body.RowCount; i++)
                body.RowStyles.Add(i == 3 ? new RowStyle(SizeType.Percent, 100F) : new RowStyle(SizeType.AutoSize));
            Controls.Add(body);

            var modeRow = new FlowLayoutPanel { AutoSize = true, Dock = DockStyle.Fill, Margin = Padding.Empty };
            modeRow.Controls.Add(new Label { Text = "Где работает переключатель", ForeColor = SwitcherStyle.Ink,
                Font = SwitcherStyle.Typeface(10F, true), AutoSize = true, Margin = new Padding(0, 7, 12, 3) });
            mode = DropDown("Режим работы", "Все, кроме исключений", "Только выбранные программы");
            mode.Width = 278;
            mode.SelectedIndex = current.OnlySelected ? 1 : 0;
            modeRow.Controls.Add(mode);
            body.Controls.Add(modeRow, 0, 0);
            hint = new Label { ForeColor = SwitcherStyle.Muted, AutoSize = true, Dock = DockStyle.Fill,
                Margin = new Padding(0, 3, 0, 14) };
            body.Controls.Add(hint, 0, 1);

            var tools = new TableLayoutPanel { ColumnCount = 3, RowCount = 2,
                AutoSize = true, Dock = DockStyle.Fill, Margin = Padding.Empty };
            tools.ColumnStyles.Add(new ColumnStyle(SizeType.AutoSize));
            tools.ColumnStyles.Add(new ColumnStyle(SizeType.Percent, 100F));
            tools.ColumnStyles.Add(new ColumnStyle(SizeType.AutoSize));
            tools.Controls.Add(new Label { Text = "Поиск", AutoSize = true, ForeColor = SwitcherStyle.Muted,
                Margin = new Padding(0, 6, 9, 0) }, 0, 0);
            search = new TextBox { Dock = DockStyle.Fill, AccessibleName = "Поиск программ",
                Margin = new Padding(0, 3, 12, 8) };
            refresh = SwitcherStyle.Button("Обновить", false);
            refresh.Margin = new Padding(0, 0, 0, 5);
            tools.Controls.Add(search, 1, 0);
            tools.Controls.Add(refresh, 2, 0);
            var filters = new FlowLayoutPanel { AutoSize = true, WrapContents = false, Dock = DockStyle.Fill, Margin = new Padding(0, 2, 0, 7),
                AccessibleName = "Фильтры программ" };
            foreach (var choice in new[] { "Открытые", "Установленные", "Мои правила", "Все" })
            {
                int category = filters.Controls.Count;
                var button = new RadioButton { Text = choice, AccessibleName = choice, Appearance = Appearance.Button,
                    AutoSize = true, FlatStyle = FlatStyle.Flat, Margin = new Padding(0, 0, 5, 0),
                    Padding = new Padding(6, 2, 6, 2), Cursor = Cursors.Hand, UseVisualStyleBackColor = false };
                button.FlatAppearance.BorderColor = SwitcherStyle.Border;
                button.FlatAppearance.CheckedBackColor = SwitcherStyle.Accent;
                button.FlatAppearance.MouseOverBackColor = SwitcherStyle.Canvas;
                button.CheckedChanged += delegate {
                    PaintFilter(button);
                    if (button.Checked && selectedFilter != category) { selectedFilter = category; ApplyFilter(); }
                };
                button.Checked = selectedFilter == category;
                PaintFilter(button);
                filters.Controls.Add(button);
            }
            tools.Controls.Add(filters, 0, 1);
            tools.SetColumnSpan(filters, 3);
            body.Controls.Add(tools, 0, 2);

            list = new ListView { View = View.Details, VirtualMode = true, FullRowSelect = true, ShowItemToolTips = true,
                HideSelection = false, MultiSelect = false, Dock = DockStyle.Fill, Margin = Padding.Empty,
                AccessibleName = "Программы и правила", HeaderStyle = ColumnHeaderStyle.Nonclickable,
                BorderStyle = BorderStyle.FixedSingle, BackColor = SwitcherStyle.Surface, ForeColor = SwitcherStyle.Ink };
            list.Columns.Add("Программа");
            list.Columns.Add("Правило");
            list.Columns.Add("Состояние");
            icons = new AppIcons(list);
            list.RetrieveVirtualItem += RetrieveItem;
            list.Resize += delegate { SizeColumns(); };
            body.Controls.Add(list, 0, 3);

            status = new Label { AutoSize = true, Dock = DockStyle.Fill, ForeColor = SwitcherStyle.Muted,
                Margin = new Padding(0, 5, 0, 7) };
            body.Controls.Add(status, 0, 4);
            var actions = new FlowLayoutPanel { Dock = DockStyle.Fill, AutoSize = true, Margin = Padding.Empty };
            include = ActionButton(actions, "Включить", true);
            exclude = ActionButton(actions, "Исключить", false);
            clear = ActionButton(actions, "По умолчанию", null);
            body.Controls.Add(actions, 0, 5);

            list.SelectedIndexChanged += delegate { UpdateButtons(); };
            search.TextChanged += delegate { findTimer.Stop(); findTimer.Start(); };
            findTimer.Tick += delegate { findTimer.Stop(); ApplyFilter(); };
            mode.SelectedIndexChanged += delegate { UpdateHint(); list.Invalidate(); OnChanged(); };
            refresh.Click += delegate { StartLoading(true); };
            runningTimer.Tick += delegate {
                if (Visible && FindForm() == Form.ActiveForm && Form.ActiveForm != null) StartLoading(false);
            };
            VisibleChanged += delegate {
                runningTimer.Enabled = Visible && IsHandleCreated;
                if (runningTimer.Enabled) StartLoading(!attempted);
            };
            Load += delegate {
                runningTimer.Enabled = Visible;
                if (Visible && !attempted) StartLoading(true);
            };
            UpdateHint();
            MergeRules();
        }

        static void PaintFilter(RadioButton button)
        {
            button.ForeColor = button.Checked ? SystemColors.HighlightText : SwitcherStyle.Ink;
            button.BackColor = button.Checked ? SwitcherStyle.Accent : SwitcherStyle.Surface;
            button.FlatAppearance.MouseOverBackColor = button.Checked ? SwitcherStyle.Accent : SwitcherStyle.Canvas;
        }

        static ComboBox DropDown(string name, params string[] choices)
        {
            var box = new ComboBox { DropDownStyle = ComboBoxStyle.DropDownList, AccessibleName = name,
                IntegralHeight = true, Margin = Padding.Empty };
            box.Items.AddRange(choices);
            return box;
        }

        Button ActionButton(Control parent, string title, bool? enabled)
        {
            Button button = SwitcherStyle.Button(title, false);
            button.Margin = new Padding(0, 0, 8, 0);
            button.Click += delegate { SetRule(enabled); };
            parent.Controls.Add(button);
            return button;
        }

        void UpdateHint()
        {
            hint.Text = OnlySelected
                ? "В этом режиме выберите программу и нажмите «Включить», затем «Применить»."
                : "Все программы включены по умолчанию. Для отключения нажмите «Исключить» → «Применить».";
        }

        void StartLoading(bool full)
        {
            if (IsDisposed || Disposing) return;
            if (loading)
            {
                if (full && !fullScan) fullQueued = true;
                return;
            }
            attempted = loading = true;
            fullScan = full;
            if (full)
            {
                loadError = null;
                refresh.Enabled = false;
                UpdateStatus();
            }
            List<CatalogApp> existing = catalog;
            var worker = new Thread(delegate()
            {
                List<CatalogApp> result = null;
                string error = null;
                try
                {
                    result = full ? ApplicationCatalog.Load() : ApplicationCatalog.RefreshRunning(existing);
                }
                catch (Exception ex) { error = ex.Message; }
                try
                {
                    BeginInvoke(new Action(delegate {
                        if (IsDisposed || Disposing) return;
                        loading = fullScan = false;
                        refresh.Enabled = true;
                        if (full || error != null) loadError = error;
                        if (result != null && !SameCatalog(result))
                        {
                            catalog = result;
                            MergeRules();
                        }
                        else if (full || error != null) UpdateStatus();
                        if (fullQueued) { fullQueued = false; StartLoading(true); }
                    }));
                }
                catch (InvalidOperationException) { /* The dialog closed during catalog discovery. */ }
            });
            worker.IsBackground = true;
            worker.SetApartmentState(ApartmentState.STA);
            worker.Start();
        }

        bool SameCatalog(List<CatalogApp> result)
        {
            if (result.Count != catalog.Count) return false;
            for (int i = 0; i < catalog.Count; i++)
            {
                CatalogApp a = catalog[i], b = result[i];
                if (!KeysComparer.Equals(a.Key, b.Key) || a.Running != b.Running || a.Installed != b.Installed
                    || a.Name != b.Name || a.Detail != b.Detail) return false;
            }
            return true;
        }

        void MergeRules()
        {
            var all = new Dictionary<string, CatalogApp>(KeysComparer);
            foreach (CatalogApp item in catalog) all[item.Key] = item;
            foreach (AppRule rule in rules.Values)
                if (!all.ContainsKey(rule.Key))
                    all[rule.Key] = new CatalogApp { Key = rule.Key, Name = rule.Name, Detail = rule.Key };
            rows = all.Values.OrderByDescending(row => row.Running)
                .ThenBy(row => row.Name, StringComparer.CurrentCultureIgnoreCase)
                .ThenBy(row => row.Key, KeysComparer).ToList();
            ApplyFilter();
        }

        static bool Contains(string value, string term)
        {
            return !String.IsNullOrEmpty(value) && value.IndexOf(term, StringComparison.OrdinalIgnoreCase) >= 0;
        }

        void ApplyFilter()
        {
            CatalogApp previous = Selected;
            string term = search.Text.Trim();
            int category = selectedFilter;
            var next = rows.Where(r => (category != 0 || r.Running) && (category != 1 || r.Installed)
                && (category != 2 || rules.ContainsKey(r.Key))
                && (term.Length == 0 || Contains(r.Name, term) || Contains(r.Detail, term) || Contains(r.Key, term))).ToList();
            list.BeginUpdate();
            try
            {
                list.SelectedIndices.Clear();
                visible = next;
                list.VirtualListSize = next.Count;
                if (previous != null)
                {
                    int i = next.FindIndex(row => KeysComparer.Equals(row.Key, previous.Key));
                    if (i >= 0) { list.Items[i].Selected = true; list.Items[i].Focused = true; }
                }
                list.Invalidate();
            }
            finally { list.EndUpdate(); }
            UpdateStatus();
            UpdateButtons();
        }

        CatalogApp Selected
        {
            get {
                if (list.SelectedIndices.Count == 0) return null;
                int index = list.SelectedIndices[0];
                return index >= 0 && index < visible.Count ? visible[index] : null;
            }
        }

        void UpdateStatus()
        {
            if (fullScan) status.Text = "Загружаем список программ…";
            else if (loadError != null) status.Text = "Не удалось обновить список. " + loadError;
            else if (visible.Count == 0) status.Text = "Программ с такими условиями нет.";
            else status.Text = "Найдено программ — " + visible.Count;
        }

        void RetrieveItem(object sender, RetrieveVirtualItemEventArgs e)
        {
            if (e.ItemIndex < 0 || e.ItemIndex >= visible.Count) { e.Item = new ListViewItem(""); return; }
            CatalogApp row = visible[e.ItemIndex];
            AppRule rule;
            bool explicitRule = rules.TryGetValue(row.Key, out rule);
            string state = explicitRule ? (rule.Enabled ? "Включена" : "Исключена")
                                        : (OnlySelected ? "Выкл. по умолчанию" : "Вкл. по умолчанию");
            string availability = row.Running ? "Открыта" : row.Installed ? "Установлена" : "Сохранено правило";
            var item = new ListViewItem(new[] { String.IsNullOrEmpty(row.Name) ? row.Key : row.Name,
                state, availability })
                { UseItemStyleForSubItems = false, ToolTipText = String.IsNullOrEmpty(row.Detail) ? row.Key : row.Detail };
            item.ImageIndex = icons.GetIndex(row);
            item.SubItems[1].ForeColor = explicitRule ? SwitcherStyle.Accent : SwitcherStyle.Muted;
            item.SubItems[2].ForeColor = SwitcherStyle.Muted;
            e.Item = item;
        }

        void SizeColumns()
        {
            int width = Math.Max(340, list.ClientSize.Width - SystemInformation.VerticalScrollBarWidth - 3);
            int state = TextRenderer.MeasureText("Выкл. по умолчанию    ", list.Font).Width;
            int availability = TextRenderer.MeasureText("Сохранено правило    ", list.Font).Width;
            int name = Math.Max(90, width - state - availability);
            list.Columns[0].Width = name;
            list.Columns[1].Width = state;
            list.Columns[2].Width = availability;
        }

        void UpdateButtons()
        {
            CatalogApp row = Selected;
            AppRule rule = null;
            bool explicitRule = row != null && rules.TryGetValue(row.Key, out rule);
            include.Enabled = row != null && (!explicitRule || !rule.Enabled);
            exclude.Enabled = row != null && (!explicitRule || rule.Enabled);
            clear.Enabled = explicitRule;
        }

        void SetRule(bool? enabled)
        {
            CatalogApp row = Selected;
            if (row == null) return;
            if (enabled.HasValue) rules[row.Key] = new AppRule(row.Key, row.Name, enabled.Value);
            else rules.Remove(row.Key);
            MergeRules();
            if (list.CanFocus) list.Focus();
            OnChanged();
        }

        void OnChanged()
        {
            EventHandler handler = Changed;
            if (handler != null) handler(this, EventArgs.Empty);
        }

        // Shell icon resolution can touch disk and call COM. Only the displayed virtual
        // rows request icons. Cache misses use the generic icon until a batch is ready.
        sealed class AppIcons : IDisposable
        {
            [StructLayout(LayoutKind.Sequential, CharSet = CharSet.Unicode)]
            struct ShellInfo
            {
                public IntPtr Icon;
                public int Index;
                public uint Attributes;
                [MarshalAs(UnmanagedType.ByValTStr, SizeConst = 260)] public string Name;
                [MarshalAs(UnmanagedType.ByValTStr, SizeConst = 80)] public string Type;
            }

            [DllImport("shell32", CharSet = CharSet.Unicode)]
            static extern int SHParseDisplayName(string name, IntPtr bind, out IntPtr pidl, uint flags, IntPtr attributes);
            [DllImport("shell32", CharSet = CharSet.Unicode)]
            static extern UIntPtr SHGetFileInfo(IntPtr pidl, uint attrs, out ShellInfo info, uint size, uint flags);
            [DllImport("user32")] static extern bool DestroyIcon(IntPtr icon);
            [DllImport("ole32")] static extern int OleInitialize(IntPtr reserved);
            [DllImport("ole32")] static extern void OleUninitialize();

            readonly ListView view;
            readonly ImageList images;
            readonly Queue<string> pending = new Queue<string>();
            readonly Dictionary<string, int> indices = new Dictionary<string, int>(KeysComparer);
            bool busy;
            volatile bool disposed;

            internal AppIcons(ListView list)
            {
                view = list;
                int size = Math.Max(20, SystemInformation.SmallIconSize.Width * 5 / 4);
                images = new ImageList { ImageSize = new Size(size, size), ColorDepth = ColorDepth.Depth32Bit };
                images.Images.Add(SystemIcons.Application);
                view.SmallImageList = images;
            }

            internal int GetIndex(CatalogApp row)
            {
                if (disposed || !view.IsHandleCreated || (!row.Running && !row.Installed)) return 0;
                string path = row.Detail;
                if (row.Key.StartsWith("app:", StringComparison.OrdinalIgnoreCase))
                    path = @"shell:AppsFolder\" + row.Key.Substring(4);
                else if (String.IsNullOrEmpty(path) || path.Length < 3 || path[1] != ':') return 0;
                int index;
                if (indices.TryGetValue(path, out index)) return index;
                if (pending.Count >= 96) return 0;
                indices[path] = 0;
                pending.Enqueue(path);
                if (!busy)
                {
                    busy = true;
                    view.BeginInvoke(new MethodInvoker(LoadBatch));
                }
                return 0;
            }

            void LoadBatch()
            {
                if (disposed) return;
                var batch = new List<string>();
                while (pending.Count > 0 && batch.Count < 20) batch.Add(pending.Dequeue());
                var worker = new Thread(delegate()
                {
                    var completed = new Dictionary<string, Bitmap>(KeysComparer);
                    int initialized = OleInitialize(IntPtr.Zero);
                    try
                    {
                        if (initialized >= 0)
                            foreach (string path in batch)
                            {
                                if (disposed) break;
                                Bitmap icon = ReadIcon(path);
                                if (icon != null) completed.Add(path, icon);
                            }
                        if (!disposed)
                            view.Invoke(new MethodInvoker(delegate {
                                if (disposed) return;
                                // Materialize the native image list before releasing source bitmaps.
                                GC.KeepAlive(images.Handle);
                                foreach (var pair in completed)
                                {
                                    int index = images.Images.Count;
                                    images.Images.Add(pair.Value);
                                    indices[pair.Key] = index;
                                }
                                if (completed.Count != 0) view.Invalidate();
                                if (pending.Count != 0) view.BeginInvoke(new MethodInvoker(LoadBatch));
                                else busy = false;
                            }));
                    }
                    catch (InvalidOperationException) { /* The list closed before the icons were delivered. */ }
                    finally
                    {
                        foreach (Bitmap icon in completed.Values) icon.Dispose();
                        if (initialized >= 0) OleUninitialize();
                    }
                });
                worker.IsBackground = true;
                worker.SetApartmentState(ApartmentState.STA);
                worker.Start();
            }

            static Bitmap ReadIcon(string path)
            {
                IntPtr pidl;
                if (SHParseDisplayName(path, IntPtr.Zero, out pidl, 0, IntPtr.Zero) < 0 || pidl == IntPtr.Zero) return null;
                try
                {
                    ShellInfo info;
                    if (SHGetFileInfo(pidl, 0, out info, (uint)Marshal.SizeOf(typeof(ShellInfo)), 0x108) == UIntPtr.Zero
                        || info.Icon == IntPtr.Zero) return null;
                    try { using (var icon = Icon.FromHandle(info.Icon)) return icon.ToBitmap(); }
                    catch (ArgumentException) { return null; }
                    catch (ExternalException) { return null; }
                    finally { DestroyIcon(info.Icon); }
                }
                finally { Marshal.FreeCoTaskMem(pidl); }
            }

            public void Dispose()
            {
                if (disposed) return;
                disposed = true;
                view.SmallImageList = null;
                images.Dispose();
            }
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing) { runningTimer.Dispose(); findTimer.Dispose(); if (icons != null) icons.Dispose(); }
            base.Dispose(disposing);
        }
    }
}
