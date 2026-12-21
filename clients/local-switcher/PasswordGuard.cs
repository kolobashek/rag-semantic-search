using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Threading;
using System.Windows.Automation;
using System.Windows.Forms;

namespace LocalSwitcher
{
    public sealed partial class InputController
    {
        readonly SynchronizationContext gestureUi = new WindowsFormsSynchronizationContext();
        readonly GestureQueue guardedGestures = new GestureQueue();
        static readonly uint ThisProcess = (uint)Process.GetCurrentProcess().Id;

        static bool NativeEditor(string name)
        {
            if (name.StartsWith("WindowsForms10.", StringComparison.OrdinalIgnoreCase))
            {
                int end = name.IndexOf('.', "WindowsForms10.".Length);
                if (end < 0) return false;
                name = name.Substring("WindowsForms10.".Length, end - "WindowsForms10.".Length);
            }
            switch (name.ToUpperInvariant())
            {
                case "EDIT": case "RICHEDIT": case "RICHEDIT20A": case "RICHEDIT20W":
                case "RICHEDIT50W": case "RICHEDIT60W": case "RICHEDITD2D": case "RICHEDITD2DPT":
                    return true;
                default: return false;
            }
        }

        static bool NativeTextIsPublic(IntPtr hwnd)
        {
            int mask;
            return (InputNative.GetWindowLong(hwnd, -16) & (0x20 | 0x800)) == 0 &&
                InputNative.Send(hwnd, 0x00D2, IntPtr.Zero, IntPtr.Zero, out mask) && mask == 0;
        }

        // Inspect only protection metadata, before requesting a text/value pattern, range or character.
        // A XAML window or browser can host a password box and a normal editor under the same HWND.
        static bool PublicAutomationField(Target target, AutomationElement field)
        {
            return field != null && PublicFieldSnapshot(target, field.GetUpdatedCache(publicFieldProperties));
        }

        static bool PublicFieldSnapshot(Target target, AutomationElement field)
        {
            if (field == null || field.Cached.ProcessId != (int)target.Process || !field.Cached.HasKeyboardFocus ||
                !field.Cached.IsEnabled) return false;
            object password = field.GetCachedPropertyValue(AutomationElement.IsPasswordProperty, true);
            if (!(password is bool) || (bool)password) return false;
            ControlType type = field.Cached.ControlType;
            if (type != ControlType.Edit && type != ControlType.Document && type != ControlType.ComboBox) return false;
            return PublicParents(target, field);
        }

        static bool PublicParents(Target target, AutomationElement field)
        {
            // Ask UIA for the nearest protected ancestor or window in one navigation call.
            // Chromium can have many nested Groups between the editor and its window.
            AutomationElement boundary = protectionWalker.GetParent(field, protectionProperties);
            return boundary != null && !boundary.Cached.IsPassword && boundary.Cached.ControlType == ControlType.Window;
        }

        static readonly TreeWalker protectionWalker = new TreeWalker(new OrCondition(
            new PropertyCondition(AutomationElement.IsPasswordProperty, true),
            new PropertyCondition(AutomationElement.ControlTypeProperty, ControlType.Window)));
        static readonly CacheRequest protectionProperties = MakeProtectionProperties();
        static readonly CacheRequest publicFieldProperties = MakePublicFieldProperties();

        static CacheRequest MakePublicFieldProperties()
        {
            var request = MakeProtectionProperties();
            request.Add(AutomationElement.ProcessIdProperty);
            request.Add(AutomationElement.HasKeyboardFocusProperty);
            request.Add(AutomationElement.IsEnabledProperty);
            return request;
        }

        static CacheRequest MakeProtectionProperties()
        {
            var request = new CacheRequest();
            request.Add(AutomationElement.IsPasswordProperty);
            request.Add(AutomationElement.ControlTypeProperty);
            return request;
        }

        static bool StillPublic(Target target)
        {
            if (!target.IsCurrent()) return false;
            try
            {
                if (NativeEditor(InputNative.ClassName(target.Focus)))
                {
                    if (!NativeTextIsPublic(target.Focus)) return false;
                    // The preview and test editors are our own stock controls. Their password mask
                    // is authoritative and can be queried without re-entering our own UIA provider.
                    if (target.Process == ThisProcess)
                    {
                        Control own = Control.FromHandle(target.Focus);
                        if (own != null && (own.GetType() == typeof(TextBox) || own.GetType() == typeof(RichTextBox)))
                            return target.IsCurrent() && NativeTextIsPublic(target.Focus);
                    }
                    if (target.NativeField == null)
                    {
                        target.NativeField = AutomationElement.FromHandle(target.Focus);
                        if (target.NativeField == null || target.NativeField.Current.IsPassword ||
                            !PublicParents(target, target.NativeField)) { target.NativeField = null; return false; }
                    }
                    return !target.NativeField.Current.IsPassword && target.IsCurrent() && NativeTextIsPublic(target.Focus);
                }
                // Refresh all protection and focus flags in one provider round trip.
                // Each call gets a new snapshot, including when a sibling field shares the HWND.
                AutomationElement current;
                using (publicFieldProperties.Activate()) current = AutomationElement.FocusedElement;
                return (target.AutomationField == null || (current != null && Automation.Compare(target.AutomationField, current))) &&
                    PublicFieldSnapshot(target, current) && target.IsCurrent() &&
                    Automation.Compare(current, AutomationElement.FocusedElement);
            }
            catch (Exception ex)
            {
                if (ex is ElementNotAvailableException || ex is InvalidOperationException || ex is NotSupportedException ||
                    ex is COMException || ex is UnauthorizedAccessException || ex is TimeoutException ||
                    ex is ArgumentException || ex is NotImplementedException) return false;
                throw;
            }
        }

        void GuardGesture(Target target, bool toggleAutomatic)
        {
            // A second gesture can arrive while a UIA provider is still answering the first.
            // Serialize small requests containing only the application/field identity.
            guardedGestures.Add(delegate
            {
                if (disposed || !InScope(target.Window)) return;
                if (!toggleAutomatic)
                {
                    ApplySingleShift(target);
                    return;
                }
                if (!BothShift || !StillPublic(target)) return;
                bool enabled = !automatic;
                automatic = enabled;
                gestureUi.Post(delegate(object unused) {
                    if (disposed || automatic != enabled) return;
                    if (!enabled && !manualPending) Cancel();
                    var handler = AutomaticToggled;
                    if (handler != null) handler(enabled);
                }, null);
            });
        }

        private sealed class GestureQueue
        {
            private sealed class Entry { public int At; public Action Execute; }
            private readonly Queue<Entry> pendingGestures = new Queue<Entry>();
            private bool running;

            private bool Expired(Entry entry) { return unchecked((uint)(Environment.TickCount - entry.At)) > 1500; }

            public void Add(Action action)
            {
                lock (pendingGestures)
                {
                    while (pendingGestures.Count > 0 && Expired(pendingGestures.Peek())) pendingGestures.Dequeue();
                    pendingGestures.Enqueue(new Entry { At = Environment.TickCount, Execute = action });
                    if (running) return;
                    running = true;
                }
                ThreadPool.QueueUserWorkItem(Drain);
            }

            private void Drain(object unused)
            {
                while (true)
                {
                    Entry next;
                    lock (pendingGestures)
                    {
                        if (pendingGestures.Count == 0) { running = false; return; }
                        next = pendingGestures.Dequeue();
                    }
                    try { if (!Expired(next)) next.Execute(); }
                    catch (Exception ex)
                    {
                        if (!(ex is ElementNotAvailableException || ex is InvalidOperationException || ex is NotSupportedException ||
                            ex is COMException || ex is UnauthorizedAccessException || ex is TimeoutException ||
                            ex is ArgumentException || ex is NotImplementedException)) throw;
                    }
                }
            }
        }
    }
}
