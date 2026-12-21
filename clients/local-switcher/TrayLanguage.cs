using System;
using System.Drawing;
using System.Drawing.Imaging;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Windows.Forms;

namespace LocalSwitcher
{
    internal sealed class TrayLanguage : IDisposable
    {
        readonly NotifyIcon tray;
        readonly ContextMenuStrip menu;
        readonly Timer timer = new Timer { Interval = 250 };
        readonly Icon english, russian, other, original;
        readonly string originalText;
        int language = -1;
        Point anchor;
        bool disposed;
        IntPtr lastForeground;
        bool shellSurface;

        [StructLayout(LayoutKind.Sequential)]
        struct NativeRect { public int Left, Top, Right, Bottom; }
        [DllImport("user32", CharSet = CharSet.Unicode)]
        static extern IntPtr FindWindowEx(IntPtr parent, IntPtr previous, string className, string title);
        [DllImport("user32")] static extern bool GetWindowRect(IntPtr window, out NativeRect rect);
        [DllImport("user32")] static extern bool IsWindowVisible(IntPtr window);
        [DllImport("user32")] static extern bool DestroyIcon(IntPtr icon);

        internal TrayLanguage(NotifyIcon tray, ContextMenuStrip menu)
        {
            this.tray = tray;
            this.menu = menu;
            original = tray.Icon;
            originalText = tray.Text;
            int size = Math.Max(16, SystemInformation.SmallIconSize.Width);
            english = CreateBadge("EN", size);
            russian = CreateBadge("RU", size);
            other = CreateBadge("", size);
            menu.Opening += Opening;
            menu.Opened += Opened;
            timer.Tick += Tick;
            Tick(this, EventArgs.Empty);
            timer.Start();
        }

        void Tick(object sender, EventArgs args)
        {
            if (disposed || menu.Visible) return;
            IntPtr foreground = InputNative.GetForegroundWindow();
            if (foreground != lastForeground)
            {
                lastForeground = foreground;
                string name = foreground == IntPtr.Zero ? "" : InputNative.ClassName(foreground);
                shellSurface = name == "Shell_TrayWnd" || name == "Shell_SecondaryTrayWnd"
                    || name == "NotifyIconOverflowWindow" || name == "TopLevelWindowForOverflowXamlIsland";
            }
            // Hovering over the tray should continue to describe the editor behind it.
            if (shellSurface && language >= 0) return;
            IntPtr focus;
            uint thread, process;
            int next = InputNative.TryGetFocusedInput(foreground, out focus, out thread, out process)
                ? (int)(InputNative.GetKeyboardLayout(thread).ToInt64() & 65535) : 0;
            if (next == language) return;
            language = next;
            int primary = next & 0x3ff;
            Icon icon = primary == 0x19 ? russian : primary == 0x09 ? english : other;
            if (tray.Icon != icon) tray.Icon = icon;
            string detail;
            if (primary == 0x19) detail = "RU · Русская раскладка";
            else if (primary == 0x09) detail = "EN · Английская раскладка";
            else if (next == 0) detail = "Нет активного поля ввода";
            else
            {
                try { detail = CultureInfo.GetCultureInfo(next).NativeName; }
                catch (CultureNotFoundException) { detail = "Другая раскладка"; }
            }
            string text = "LocalSwitcher · " + detail;
            tray.Text = text.Length <= 63 ? text : text.Substring(0, 62) + "…";
        }

        // These five-column glyphs have a full-pixel stroke at the tray's smallest size.
        internal static Icon CreateBadge(string letters, int size)
        {
            bool ru = letters == "RU", en = letters == "EN";
            int[] first = ru ? new[] { 30, 17, 17, 17, 30, 20, 18, 17, 17 }
                             : new[] { 31, 16, 16, 16, 30, 16, 16, 16, 31 };
            int[] second = ru ? new[] { 17, 17, 17, 17, 17, 17, 17, 17, 14 }
                              : new[] { 17, 25, 25, 21, 21, 21, 19, 19, 17 };
            Color background = ru ? Color.FromArgb(21, 96, 93) : en ? Color.FromArgb(36, 76, 144) : Color.FromArgb(76, 87, 100);
            using (var bitmap = new Bitmap(size, size, PixelFormat.Format32bppArgb))
            {
                for (int y = 0; y < size; y++)
                for (int x = 0; x < size; x++)
                {
                    int px = x * 16 / size, py = y * 16 / size;
                    if ((px == 0 || px == 15) && (py == 0 || py == 15)) continue;
                    bool ink = false;
                    if ((ru || en) && py >= 3 && py < 12)
                    {
                        if (px >= 2 && px < 7) ink = (first[py - 3] & (16 >> (px - 2))) != 0;
                        if (px >= 9 && px < 14) ink = (second[py - 3] & (16 >> (px - 9))) != 0;
                    }
                    else if (!ru && !en)
                        ink = (py == 5 || py == 7) && (px == 3 || px == 6 || px == 9 || px == 12)
                              || (py == 10 && px >= 4 && px <= 11);
                    bitmap.SetPixel(x, y, ink ? Color.White : background);
                }
                IntPtr handle = bitmap.GetHicon();
                try { using (var icon = Icon.FromHandle(handle)) return (Icon)icon.Clone(); }
                finally { DestroyIcon(handle); }
            }
        }

        void Opening(object sender, System.ComponentModel.CancelEventArgs args)
        {
            anchor = Cursor.Position;
            var screen = Screen.FromPoint(anchor);
            menu.MaximumSize = AvailableArea(screen).Size;
        }

        void Opened(object sender, EventArgs args)
        {
            // NotifyIcon calls SetForegroundWindow and ShowInTaskbar. WinForms already
            // raises its dropdown. Its built-in placement uses Screen.Bounds, including the taskbar.
            Rectangle available = AvailableArea(Screen.FromPoint(anchor));
            Point location = Fit(menu.Bounds, available);
            if (menu.Location != location) menu.Location = location;
        }

        internal static Point Fit(Rectangle popup, Rectangle area)
        {
            return new Point(Math.Max(area.Left, Math.Min(popup.X, area.Right - popup.Width)),
                             Math.Max(area.Top, Math.Min(popup.Y, area.Bottom - popup.Height)));
        }

        static Rectangle AvailableArea(Screen screen)
        {
            var area = screen.WorkingArea;
            // Auto-hide can report the entire monitor as working area even while its bar is extended.
            foreach (string cls in new[] { "Shell_TrayWnd", "Shell_SecondaryTrayWnd" })
            {
                IntPtr bar = IntPtr.Zero;
                while ((bar = FindWindowEx(IntPtr.Zero, bar, cls, null)) != IntPtr.Zero)
                {
                    NativeRect rect;
                    if (IsWindowVisible(bar) && GetWindowRect(bar, out rect))
                        area = ExcludeBar(screen.Bounds, area, Rectangle.FromLTRB(rect.Left, rect.Top, rect.Right, rect.Bottom));
                }
            }
            return area;
        }

        internal static Rectangle ExcludeBar(Rectangle screen, Rectangle area, Rectangle bar)
        {
            bar = Rectangle.Intersect(screen, bar);
            if (bar.Width <= 0 || bar.Height <= 0) return area;
            int left = area.Left, right = area.Right, top = area.Top, bottom = area.Bottom;
            if (bar.Width >= screen.Width / 2 && bar.Height < screen.Height / 2)
            {
                if (bar.Top == screen.Top) top = Math.Max(top, bar.Bottom);
                else if (bar.Bottom == screen.Bottom) bottom = Math.Min(bottom, bar.Top);
            }
            else if (bar.Height >= screen.Height / 2 && bar.Width < screen.Width / 2)
            {
                if (bar.Left == screen.Left) left = Math.Max(left, bar.Right);
                else if (bar.Right == screen.Right) right = Math.Min(right, bar.Left);
            }
            return right > left && bottom > top ? Rectangle.FromLTRB(left, top, right, bottom) : area;
        }

        public void Dispose()
        {
            if (disposed) return;
            disposed = true;
            timer.Stop();
            timer.Dispose();
            menu.Opening -= Opening;
            menu.Opened -= Opened;
            tray.Icon = original;
            tray.Text = originalText;
            russian.Dispose();
            english.Dispose();
            other.Dispose();
        }
    }
}