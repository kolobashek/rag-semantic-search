using System;
using System.Threading;
using System.Windows.Automation;

namespace LocalSwitcher
{
    public sealed partial class InputController
    {
        internal static void TestSingleShiftScheduling()
        {
            // Hold the first metadata check open while another tap arrives. Both actions must execute in order.
            var queue = new GestureQueue();
            int calls = 0;
            using (var started = new ManualResetEventSlim())
            using (var release = new ManualResetEventSlim())
            using (var done = new ManualResetEventSlim())
            {
                queue.Add(delegate
                {
                    Interlocked.Exchange(ref calls, 1);
                    started.Set();
                    release.Wait(1200);
                });
                bool firstReady = started.Wait(1500);
                queue.Add(delegate { Interlocked.CompareExchange(ref calls, 2, 1); done.Set(); });
                release.Set();
                if (!done.Wait(2000) || !firstReady || Volatile.Read(ref calls) != 2)
                    throw new InvalidOperationException("Overlapping Shift protection checks dropped a tap.");
            }
            if (!NavigationRole(ControlType.Button) || !NavigationRole(ControlType.TabItem) || !NavigationRole(ControlType.Hyperlink) ||
                NavigationRole(ControlType.Custom) || NavigationRole(ControlType.Edit) || NavigationRole(ControlType.Pane))
                throw new InvalidOperationException("Unexpected roles for a navigation-only layout change.");
        }
    }
}
