using System;
using System.ComponentModel;
using System.Diagnostics;
using System.IO;
using System.Drawing;
using System.Windows.Automation;

namespace LocalSwitcher
{
    public sealed partial class InputController
    {
        static bool InstalledMax(uint pid)
        {
            try
            {
                using (var app = Process.GetProcessById((int)pid))
                {
                    string image = app.MainModule.FileName;
                    foreach (var folder in new[] { Environment.SpecialFolder.ProgramFiles,
                        Environment.SpecialFolder.ProgramFilesX86, Environment.SpecialFolder.LocalApplicationData })
                    {
                        string path = Environment.GetFolderPath(folder);
                        if (path.Length > 0 && String.Equals(image, Path.Combine(path, @"MAX\max.exe"),
                            StringComparison.OrdinalIgnoreCase)) return true;
                    }
                }
            }
            catch (Win32Exception) { }
            catch (InvalidOperationException) { }
            catch (ArgumentException) { }
            return false;
        }

        static readonly Condition maxChatBlockers = new OrCondition(
            new PropertyCondition(AutomationElement.IsPasswordProperty, true),
            new PropertyCondition(AutomationElement.ControlTypeProperty, ControlType.Window),
            new AndCondition(new PropertyCondition(AutomationElement.HasKeyboardFocusProperty, true),
                new NotCondition(new PropertyCondition(AutomationElement.ControlTypeProperty, ControlType.Pane)),
                new NotCondition(new PropertyCondition(AutomationElement.ControlTypeProperty, ControlType.MenuBar))));

        static bool MaxControl(AutomationElement element, string prefix)
        {
            return element != null && element.Current.ClassName.StartsWith(prefix + "_QMLTYPE_", StringComparison.Ordinal) &&
                element.Current.IsEnabled && !element.Current.IsOffscreen && !element.Current.IsPassword;
        }

        static bool MaxChatLayout(Target target, AutomationElement root)
        {
            return MaxPanel(target, root, null, null) != null;
        }

        static AutomationElement MaxPanel(Target target, AutomationElement root, Point? click, AutomationElement expected)
        {
            // MAX's Qt Quick editor reports focus on its top-level window. Confirm the
            // active conversation and its send panel. The window's ValuePattern
            // is never a substitute for an accessible text field.
            if (target.Focus != target.Window || root == null || root.Current.ControlType != ControlType.Window ||
                root.Current.FrameworkId != "Qt" || new IntPtr(root.Current.NativeWindowHandle) != target.Window ||
                root.Current.ProcessId != (int)target.Process || !root.Current.HasKeyboardFocus ||
                !MaxControl(root, "MeWindow") || !InstalledMax(target.Process) || !target.IsCurrent() ||
                root.FindFirst(TreeScope.Descendants, maxChatBlockers) != null) return null;
            // Windows can expose its non-client MenuBar as focused at the same
            // time as the Qt window. Reject an actual menu loop or modal action.
            var gui = new InputNative.GuiThreadInfo { Size = System.Runtime.InteropServices.Marshal.SizeOf(typeof(InputNative.GuiThreadInfo)) };
            if (!InputNative.GetGUIThreadInfo(target.Thread, ref gui) || gui.Focus != target.Window ||
                gui.MenuOwner != IntPtr.Zero || (gui.Flags & 0x1E) != 0) return null;
            var walker = TreeWalker.RawViewWalker;
            var focused = root.FindAll(TreeScope.Descendants,
                new PropertyCondition(AutomationElement.HasKeyboardFocusProperty, true));
            foreach (AutomationElement panel in focused)
            {
                if (!MaxControl(panel, "StackView") || panel.Current.ControlType != ControlType.Pane ||
                    !MaxControl(walker.GetParent(panel), "SingleChatView")) continue;
                if (expected != null && !Automation.Compare(panel, expected)) continue;
                System.Windows.Rect emoji = System.Windows.Rect.Empty;
                System.Windows.Rect left = System.Windows.Rect.Empty;
                foreach (AutomationElement button in panel.FindAll(TreeScope.Children,
                    new PropertyCondition(AutomationElement.ControlTypeProperty, ControlType.Button)))
                {
                    if (MaxControl(button, "EmojiStickerButton")) emoji = button.Current.BoundingRectangle;
                    if (MaxControl(button, "SendPanelButton") && (left.IsEmpty || button.Current.BoundingRectangle.X < left.X))
                        left = button.Current.BoundingRectangle;
                }
                if (emoji.IsEmpty || left.IsEmpty || emoji.Left <= left.Right) continue;
                if (click.HasValue)
                {
                    // The initial click must be between the attachment and emoji
                    // controls, on their row, inside the active conversation.
                    Point p = click.Value;
                    if (p.X <= left.Right || p.X >= emoji.Left || p.Y <= Math.Max(left.Top, emoji.Top) ||
                        p.Y >= Math.Min(left.Bottom, emoji.Bottom)) continue;
                    var hit = AutomationElement.FromPoint(new System.Windows.Point(p.X, p.Y));
                    if (!MaxControl(hit, "HistoryListView") || hit.Current.ProcessId != (int)target.Process ||
                        !Automation.Compare(walker.GetParent(hit), panel)) continue;
                }
                if (panel.Current.HasKeyboardFocus && root.Current.HasKeyboardFocus &&
                    target.IsCurrent() && Automation.Compare(root, AutomationElement.FocusedElement)) return panel;
            }
            return null;
        }
    }
}
