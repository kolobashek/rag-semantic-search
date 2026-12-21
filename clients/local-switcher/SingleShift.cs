using System;
using System.Threading;
using System.Windows.Automation;

namespace LocalSwitcher
{
    public sealed partial class InputController
    {
        private static bool NavigationRole(ControlType type)
        {
            return type == ControlType.Button || type == ControlType.Hyperlink || type == ControlType.TabItem ||
                type == ControlType.MenuItem || type == ControlType.ListItem || type == ControlType.TreeItem;
        }

        private static bool PublicNavigation(Target target, AutomationElement field)
        {
            if (field == null || !NavigationRole(field.Current.ControlType) || !IsChromeField(field) ||
                !(IsPackagedChat(target) || IsSupportedBrowser(target))) return false;
            var info = field.GetUpdatedCache(publicFieldProperties);
            object password = info.GetCachedPropertyValue(AutomationElement.IsPasswordProperty, true);
            if (!(password is bool) || (bool)password || !info.Cached.IsEnabled || !info.Cached.HasKeyboardFocus ||
                info.Cached.ProcessId != (int)target.Process) return false;
            var owner = protectionWalker.GetParent(field, protectionProperties);
            return owner != null && !owner.Cached.IsPassword && owner.Cached.ControlType == ControlType.Window &&
                new IntPtr(owner.Current.NativeWindowHandle) == target.Window && target.IsCurrent() &&
                Automation.Compare(field, AutomationElement.FocusedElement);
        }

        private static Target SingleShiftTarget(Target source)
        {
            Target current = Target.Find();
            if (!SameShiftTarget(source, current)) return null;
            var anchor = Volatile.Read(ref source.FirstShiftField);
            current.AutomationField = anchor;
            if (StillPublic(current)) return current;
            var focus = AutomationElement.FocusedElement;
            if (anchor != null && (focus == null || !Automation.Compare(anchor, focus))) return null;
            return PublicNavigation(current, focus) || MaxChatLayout(current, focus) ? current : null;
        }

        private void ApplySingleShift(Target source)
        {
            if (!SingleShift || source.CancelFirstShift) return;
            Target current = SingleShiftTarget(source);
            if (current == null || source.CancelFirstShift || !SingleShift || !InScope(current.Window)) return;
            long language = InputNative.GetKeyboardLayout(current.Thread).ToInt64() & 65535;
            if (language != 0x409 && language != 0x419) return;
            IntPtr layout = InputNative.FindLayout(language == 0x409);
            if (layout == IntPtr.Zero || !current.IsCurrent() || source.CancelFirstShift) return;
            // The system itself posts WM_INPUTLANGCHANGEREQUEST to the focused native window.
            lock (source)
            {
                if (source.CancelFirstShift || !InputNative.PostMessage(current.Focus, 0x0050, IntPtr.Zero, layout)) return;
                source.SingleLayoutPosted = true;
            }
            // Serialize consecutive taps until this request is reflected by the input thread.
            // This wait runs outside the keyboard hook.
            for (int i = 0; i < 12 && !source.CancelFirstShift; i++)
            {
                if (InputNative.GetKeyboardLayout(current.Thread) == layout) return;
                if (!current.IsCurrent())
                {
                    // The focused renderer HWND can disappear while the original editor still owns keyboard focus.
                    // Re-address one request to its new, independently verified host.
                    if (Volatile.Read(ref source.FirstShiftField) == null) return;
                    var refreshed = SingleShiftTarget(source);
                    if (refreshed == null || refreshed.Focus == current.Focus || !SingleShift || source.CancelFirstShift ||
                        !InScope(refreshed.Window)) return;
                    InputNative.PostMessage(refreshed.Focus, 0x0050, IntPtr.Zero, layout);
                    return;
                }
                Thread.Sleep(5);
            }
        }

        private bool RestoreSkippedDoubleShift(Target target)
        {
            // A second tap can resolve to an intentionally preserved token (e.g. SQL). If the
            // first tap already changed HKL, restore its starting layout in that same public field.
            if (!target.ToggleIfEmpty || target.FirstOfDoubleShift == null || !target.FirstOfDoubleShift.SingleLayoutPosted ||
                target.ShiftStartLayout == IntPtr.Zero || !Eligible(target, false) || !StillPublic(target)) return false;
            return InputNative.PostMessage(target.Focus, 0x0050, IntPtr.Zero, target.ShiftStartLayout);
        }
    }
}
