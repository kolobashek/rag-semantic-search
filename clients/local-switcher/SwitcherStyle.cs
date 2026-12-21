using System.Drawing;
using System.Drawing.Drawing2D;
using System.Windows.Forms;

namespace LocalSwitcher
{
    internal static class SwitcherStyle
    {
        internal static readonly Color Ink = Color.FromArgb(25, 45, 70);
        internal static readonly Color Muted = Color.FromArgb(76, 96, 116);
        internal static readonly Color Accent = Color.FromArgb(32, 90, 163);
        internal static readonly Color Canvas = Color.FromArgb(245, 248, 251);
        internal static readonly Color Surface = Color.White;
        internal static readonly Color Border = Color.FromArgb(210, 221, 231);
        internal static readonly Color Rail = Color.FromArgb(22, 43, 65);
        internal static readonly Color ActiveRail = Color.FromArgb(44, 75, 105);

        internal static Font Typeface(float size, bool bold)
        {
            return new Font("Segoe UI", size, bold ? FontStyle.Bold : FontStyle.Regular, GraphicsUnit.Point);
        }

        internal static Button Button(string text, bool primary)
        {
            var button = new Button { Text = text, AutoSize = true, AutoSizeMode = AutoSizeMode.GrowAndShrink,
                MinimumSize = new Size(0, 34), FlatStyle = FlatStyle.Flat, Cursor = Cursors.Hand,
                BackColor = primary ? Accent : Surface, ForeColor = primary ? Color.White : Ink,
                Padding = new Padding(12, 3, 12, 3), UseVisualStyleBackColor = false };
            button.FlatAppearance.BorderSize = primary ? 0 : 1;
            button.FlatAppearance.BorderColor = Border;
            button.FlatAppearance.MouseOverBackColor = primary ? Color.FromArgb(26, 77, 142) : Canvas;
            button.EnabledChanged += delegate
            {
                button.BackColor = button.Enabled ? (primary ? Accent : Surface) : Color.FromArgb(238, 242, 246);
                button.Cursor = button.Enabled ? Cursors.Hand : Cursors.Default;
            };
            return button;
        }
    }

    internal enum NavigationIcon { Apps, Keyboard, Settings, Tray }

    internal sealed class NavigationButton : Button
    {
        readonly NavigationIcon symbol;
        internal bool Selected { get; set; }

        internal NavigationButton(string text, NavigationIcon icon)
        {
            symbol = icon;
            Text = text;
            AccessibleName = text;
            FlatStyle = FlatStyle.Flat;
            FlatAppearance.BorderSize = 0;
            FlatAppearance.MouseDownBackColor = SwitcherStyle.ActiveRail;
            FlatAppearance.MouseOverBackColor = Color.FromArgb(34, 60, 85);
            BackColor = SwitcherStyle.Rail;
            ForeColor = Color.White;
            TextAlign = ContentAlignment.MiddleLeft;
            Padding = new Padding(40, 0, 0, 0);
            Margin = new Padding(0, 2, 0, 2);
            Dock = DockStyle.Fill;
            Cursor = Cursors.Hand;
        }

        protected override void OnPaint(PaintEventArgs e)
        {
            base.OnPaint(e);
            float scale = e.Graphics.DpiX / 96f;
            var g = e.Graphics;
            var state = g.Save();
            g.TranslateTransform(11f * scale, Height / 2f - 9 * scale);
            g.ScaleTransform(scale, scale);
            g.SmoothingMode = SmoothingMode.AntiAlias;
            using (var pen = new Pen(Selected ? Color.FromArgb(154, 227, 221) : Color.FromArgb(191, 212, 226), 1.5f))
            {
                if (symbol == NavigationIcon.Apps)
                {
                    for (int i = 0; i < 4; i++) g.DrawRectangle(pen, 1 + i % 2 * 9, 1 + i / 2 * 9, 6, 6);
                }
                else if (symbol == NavigationIcon.Keyboard)
                {
                    g.DrawRectangle(pen, 0, 3, 17, 12);
                    for (int i = 0; i < 4; i++) g.DrawLine(pen, 3 + i * 3.5f, 7, 4 + i * 3.5f, 7);
                    g.DrawLine(pen, 5, 11, 12, 11);
                }
                else if (symbol == NavigationIcon.Settings)
                {
                    for (int i = 0; i < 3; i++)
                    {
                        int y = 3 + i * 6, x = i == 1 ? 12 : 5;
                        g.DrawLine(pen, 0, y, x - 2, y);
                        g.DrawEllipse(pen, x - 2, y - 2, 4, 4);
                        g.DrawLine(pen, x + 2, y, 17, y);
                    }
                }
                else
                {
                    g.DrawLine(pen, 8, 1, 8, 11);
                    g.DrawLines(pen, new[] { new Point(4, 7), new Point(8, 11), new Point(12, 7) });
                    g.DrawLines(pen, new[] { new Point(1, 12), new Point(1, 16), new Point(16, 16), new Point(16, 12) });
                }
            }
            g.Restore(state);
            if (Selected)
                using (var brush = new SolidBrush(Color.FromArgb(116, 210, 201)))
                    g.FillRectangle(brush, 0, Height / 4, 3 * scale, Height / 2);
        }
    }
}
