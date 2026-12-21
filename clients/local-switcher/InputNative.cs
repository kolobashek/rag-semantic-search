using System;
using System.Runtime.InteropServices;
using System.Text;

namespace LocalSwitcher
{
    internal static class InputNative
    {
        internal delegate IntPtr KeyboardCallback(int code, IntPtr msg, IntPtr data);

        [StructLayout(LayoutKind.Sequential)]
        internal struct GuiThreadInfo
        {
            public int Size, Flags;
            public IntPtr Active, Focus, Capture, MenuOwner, MoveSize, Caret;
            public int Left, Top, Right, Bottom;
        }

        [StructLayout(LayoutKind.Sequential)]
        internal struct KeyboardEvent
        {
            public uint Key, Scan, Flags, Time;
            public UIntPtr Extra;
        }

        [DllImport("kernel32", CharSet = CharSet.Unicode)]
        internal static extern IntPtr GetModuleHandle(string name);
        [DllImport("user32", SetLastError = true)]
        internal static extern IntPtr SetWindowsHookEx(int type, KeyboardCallback callback, IntPtr module, uint thread);
        [DllImport("user32")] internal static extern bool UnhookWindowsHookEx(IntPtr hook);
        [DllImport("user32")] internal static extern IntPtr CallNextHookEx(IntPtr hook, int code, IntPtr msg, IntPtr data);
        [DllImport("user32")] internal static extern IntPtr GetForegroundWindow();
        [DllImport("user32")] internal static extern uint GetWindowThreadProcessId(IntPtr window, out uint process);
        [DllImport("user32")] internal static extern bool GetGUIThreadInfo(uint thread, ref GuiThreadInfo info);
        [DllImport("user32")] private static extern bool IsChild(IntPtr parent, IntPtr window);
        [DllImport("user32")] internal static extern short GetAsyncKeyState(int key);
        [DllImport("user32")] internal static extern uint GetDoubleClickTime();
        [DllImport("user32")] internal static extern bool RegisterHotKey(IntPtr window, int id, uint modifiers, uint key);
        [DllImport("user32")] internal static extern bool UnregisterHotKey(IntPtr window, int id);
        [DllImport("user32", CharSet = CharSet.Unicode)]
        internal static extern bool PostMessage(IntPtr window, int message, IntPtr wparam, IntPtr lparam);
        [DllImport("user32", CharSet = CharSet.Unicode)]
        private static extern int GetClassName(IntPtr window, StringBuilder name, int size);
        [DllImport("user32", CharSet = CharSet.Unicode, EntryPoint = "GetWindowLongW")]
        internal static extern int GetWindowLong(IntPtr window, int index);
        [DllImport("user32", CharSet = CharSet.Unicode)]
        private static extern IntPtr SendMessageTimeout(IntPtr window, int message, IntPtr wparam, IntPtr lparam,
                                                       uint flags, uint timeout, out IntPtr result);
        [DllImport("user32")] private static extern int GetKeyboardLayoutList(int count, [Out] IntPtr[] layouts);
        [DllImport("user32")] internal static extern IntPtr GetKeyboardLayout(uint thread);

        internal static bool TryGetFocusedInput(IntPtr topWindow, out IntPtr focus, out uint thread, out uint process)
        {
            focus = IntPtr.Zero;
            thread = process = 0;
            if (topWindow == IntPtr.Zero) return false;
            uint owner;
            uint frameThread = GetWindowThreadProcessId(topWindow, out owner);
            var gui = new GuiThreadInfo { Size = Marshal.SizeOf(typeof(GuiThreadInfo)) };
            if (frameThread == 0 || !GetGUIThreadInfo(frameThread, ref gui) || gui.Focus == IntPtr.Zero ||
                (gui.Focus != topWindow && !IsChild(topWindow, gui.Focus))) return false;
            thread = GetWindowThreadProcessId(gui.Focus, out process);
            if (thread == 0 || process == 0) return false;
            focus = gui.Focus;
            return true;
        }

        internal static string ClassName(IntPtr window)
        {
            StringBuilder buffer = new StringBuilder(256);
            return GetClassName(window, buffer, buffer.Capacity) != 0 ? buffer.ToString() : "";
        }

        internal static bool Send(IntPtr window, int message, IntPtr wparam, IntPtr lparam, out int result)
        {
            IntPtr reply;
            bool ok = SendMessageTimeout(window, message, wparam, lparam, 2, 150, out reply) != IntPtr.Zero;
            result = unchecked((int)reply.ToInt64());
            return ok;
        }

        internal static bool ReplaceSelection(IntPtr window, string text)
        {
            // EM_REPLACESEL lies below WM_USER and Windows marshals the UTF-16 text across processes.
            IntPtr buffer = Marshal.StringToHGlobalUni(text);
            try
            {
                int unused;
                return Send(window, 0x00C2, new IntPtr(1), buffer, out unused);
            }
            finally { Marshal.FreeHGlobal(buffer); }
        }

        internal static void RequestExactLayout(IntPtr window, IntPtr layout)
        {
            int ignored;
            Send(window, 0x0050, IntPtr.Zero, layout, out ignored);
        }

        internal static IntPtr FindLayout(bool toRussian)
        {
            int count = GetKeyboardLayoutList(0, null);
            if (count < 1) return IntPtr.Zero;
            IntPtr[] layouts = new IntPtr[count];
            count = GetKeyboardLayoutList(count, layouts);
            int expected = toRussian ? 0x419 : 0x409;
            for (int i = 0; i < count; i++)
                if ((layouts[i].ToInt64() & 0xFFFF) == expected)
                    return layouts[i];
            return IntPtr.Zero;
        }

        internal static void RequestLayout(IntPtr window, bool toRussian)
        {
            IntPtr layout = FindLayout(toRussian);
            if (layout != IntPtr.Zero) RequestExactLayout(window, layout);
        }
    }
}
