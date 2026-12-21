using System;
using System.ComponentModel;
using System.Diagnostics;
using System.IO;
using System.Runtime.InteropServices;
using System.Threading;
using System.Windows.Automation;
using System.Windows.Automation.Text;

namespace LocalSwitcher
{
    public sealed partial class InputController
    {
        static bool IsChromeField(AutomationElement field)
        {
            return String.Equals(field.Current.FrameworkId, "Chrome", StringComparison.OrdinalIgnoreCase);
        }

        static bool IsChromiumFrame(IntPtr window)
        {
            string name = InputNative.ClassName(window);
            return name.StartsWith("Chrome_WidgetWin_", StringComparison.Ordinal) ||
                   name.StartsWith("Chrome_Yandex_WidgetWin_", StringComparison.Ordinal);
        }

        static bool IsProseMirror(AutomationElement field)
        {
            string value = field.Current.ClassName ?? "";
            return Array.IndexOf(value.Split(' '), "ProseMirror") >= 0;
        }

        static readonly TreeWalker chatDocumentWalker = new TreeWalker(new OrCondition(
            new PropertyCondition(AutomationElement.ControlTypeProperty, ControlType.Document),
            new PropertyCondition(AutomationElement.ControlTypeProperty, ControlType.Window)));

        static bool InstalledYandexBrowser(uint processId)
        {
            try
            {
                using (var process = Process.GetProcessById((int)processId))
                {
                    string image = process.MainModule.FileName;
                    foreach (var location in new[] { Environment.SpecialFolder.ProgramFiles, Environment.SpecialFolder.ProgramFilesX86,
                        Environment.SpecialFolder.LocalApplicationData })
                    {
                        string root = Environment.GetFolderPath(location);
                        if (root.Length != 0 && String.Equals(image, Path.Combine(root, @"Yandex\YandexBrowser\Application\browser.exe"),
                            StringComparison.OrdinalIgnoreCase)) return true;
                    }
                }
            }
            catch (Win32Exception) { }
            catch (InvalidOperationException) { }
            catch (ArgumentException) { }
            return false;
        }

        static bool IsPackagedChat(Target target)
        {
            return String.Equals(ApplicationCatalog.ExecutableKeyForWindow(target.Window), "exe:chatgpt.exe", StringComparison.OrdinalIgnoreCase) &&
                String.Equals(ApplicationCatalog.KeyForWindow(target.Window), "app:OpenAI.Codex_2p2nqsd0c76g0!App", StringComparison.OrdinalIgnoreCase);
        }

        static bool IsSupportedBrowser(Target target)
        {
            string executable = ApplicationCatalog.ExecutableKeyForWindow(target.Window);
            return String.Equals(executable, "exe:msedge.exe", StringComparison.OrdinalIgnoreCase) ||
                String.Equals(executable, "exe:chrome.exe", StringComparison.OrdinalIgnoreCase) ||
                (String.Equals(executable, "exe:browser.exe", StringComparison.OrdinalIgnoreCase) && InstalledYandexBrowser(target.Process));
        }

        static bool IsYandexSearchBar(Target target, AutomationElement field)
        {
            if (field.Current.ClassName != "SmartboxEditField" || !IsChromeField(field) ||
                !InstalledYandexBrowser(target.Process)) return false;
            // A web page can use the same CSS class. The browser's own toolbar is outside
            // every web document and belongs directly to the focused top-level window.
            var parent = chatDocumentWalker.GetParent(field);
            return parent != null && parent.Current.ControlType == ControlType.Window &&
                new IntPtr(parent.Current.NativeWindowHandle) == target.Window && target.IsCurrent();
        }

        static bool KnownParagraphEditor(Target target, AutomationElement field)
        {
            if (!IsProseMirror(field)) return false;
            bool packaged = IsPackagedChat(target);
            if (!packaged && !IsSupportedBrowser(target)) return false;
            return TrustedWebEditor(target, field, packaged, false);
        }

        static bool GridEditor(AutomationElement field)
        {
            string css = field.Current.ClassName ?? "";
            return Array.IndexOf(css.Split(' '), "cell-input") >= 0 && IsChromeField(field);
        }

        static bool GridFormula(string value)
        {
            if (value == null) return true;
            int i = 0;
            while (i < value.Length && (Char.IsWhiteSpace(value[i]) || value[i] == '\u200B')) i++;
            return i < value.Length && "=+@-".IndexOf(value[i]) >= 0;
        }

        static bool TrustedWebEditor(Target target, AutomationElement field, bool packaged, bool grid)
        {
            // Chromium provides the document URL as RootWebArea's read-only value. Read only the
            // origin of the verified focused editor's own outer document, never browser history,
            // the omnibox, page text or a document role nested inside untrusted page content.
            var doc = chatDocumentWalker.GetParent(field);
            if (doc == null || doc.Current.ControlType != ControlType.Document || doc.Current.AutomationId != "RootWebArea" ||
                doc.Current.FrameworkId != "Chrome" || doc.Current.ProcessId != (int)target.Process) return false;
            var owner = chatDocumentWalker.GetParent(doc);
            if (owner == null || owner.Current.ControlType != ControlType.Window ||
                new IntPtr(owner.Current.NativeWindowHandle) != target.Window || !target.IsCurrent()) return false;
            if (packaged) return true;
            object pattern;
            if (!doc.TryGetCurrentPattern(ValuePattern.Pattern, out pattern)) return false;
            var location = (ValuePattern)pattern;
            Uri uri;
            if (!location.Current.IsReadOnly || !Uri.TryCreate(location.Current.Value, UriKind.Absolute, out uri) ||
                uri.Scheme != Uri.UriSchemeHttps || !uri.IsDefaultPort || uri.UserInfo.Length != 0) return false;
            if (grid) return String.Equals(uri.Host, "docs.google.com", StringComparison.OrdinalIgnoreCase) &&
                uri.AbsolutePath.StartsWith("/spreadsheets/", StringComparison.Ordinal);
            return String.Equals(uri.Host, "chatgpt.com", StringComparison.OrdinalIgnoreCase);
        }

        static bool SingleChild(AutomationElement parent, ControlType type, out AutomationElement child)
        {
            var walker = TreeWalker.RawViewWalker;
            child = walker.GetFirstChild(parent, chatNodeProperties);
            return child != null && child.Cached.ControlType == type && String.IsNullOrEmpty(child.Cached.ClassName) &&
                walker.GetNextSibling(child) == null;
        }

        static readonly CacheRequest chatNodeProperties = ChatNodeProperties();

        static CacheRequest ChatNodeProperties()
        {
            var request = new CacheRequest();
            request.Add(AutomationElement.ControlTypeProperty);
            request.Add(AutomationElement.ClassNameProperty);
            return request;
        }

        static bool NormalDecoration(TextPatternRange range, AutomationTextAttribute attribute)
        {
            object value = range.GetAttributeValue(attribute);
            // Both the tested Chromium providers expose these attributes. Unknown and mixed
            // values cannot establish that the text is unformatted.
            if (value is TextDecorationLineStyle) return (TextDecorationLineStyle)value == TextDecorationLineStyle.None;
            return value is int && (int)value == 0;
        }

        enum ChromeShape { Unsupported, Atomic, BareText, Paragraph }
        static readonly char[] chatBreaks = { '\r', '\n', '\u2028', '\u2029', '\u200B' };
        static readonly AutomationTextAttribute[] chatUniformAttributes = { TextPattern.FontNameAttribute,
            TextPattern.FontSizeAttribute, TextPattern.ForegroundColorAttribute, TextPattern.BackgroundColorAttribute };

        static ChromeShape EditorShape(Target target, AutomationElement field)
        {
            var walker = TreeWalker.RawViewWalker;
            if (walker.GetFirstChild(field) == null) return IsProseMirror(field) ? ChromeShape.Unsupported : ChromeShape.Atomic;
            AutomationElement leaf;
            if (SingleChild(field, ControlType.Text, out leaf) && walker.GetFirstChild(leaf) == null)
                return ChromeShape.BareText;
            // A plain editable can expose several adjacent text leaves. The same
            // uniform style and no-embedded-object checks still apply to the full range.
            if (!IsProseMirror(field) && PlainChatLeaves(field)) return ChromeShape.BareText;
            AutomationElement paragraph;
            if (SingleChild(field, ControlType.Group, out paragraph) && SingleChild(paragraph, ControlType.Text, out leaf) &&
                walker.GetFirstChild(leaf) == null && KnownParagraphEditor(target, field)) return ChromeShape.Paragraph;
            return ChromeShape.Unsupported;
        }

        static bool PlainChromeContent(TextPattern provider, string value, ChromeShape shape)
        {
            if (shape == ChromeShape.Unsupported) return false;
            if (shape == ChromeShape.Atomic) return true;
            // Chromium's SetValue replaces the entire contenteditable DOM. Only a bare text node
            // or our proven, single-paragraph ProseMirror editor can be written this way.
            if (String.IsNullOrEmpty(value) || value.IndexOfAny(chatBreaks) >= 0)
                return false;
            var range = provider.DocumentRange;
            if (range.GetChildren().Length != 0) return false;
            object italic = range.GetAttributeValue(TextPattern.IsItalicAttribute);
            object weight = range.GetAttributeValue(TextPattern.FontWeightAttribute);
            if (!(italic is bool) || (bool)italic || !(weight is int) || (int)weight < 350 || (int)weight > 500) return false;
            object sub = range.GetAttributeValue(TextPattern.IsSubscriptAttribute);
            object super = range.GetAttributeValue(TextPattern.IsSuperscriptAttribute);
            if (!(sub is bool) || (bool)sub || !(super is bool) || (bool)super) return false;
            foreach (var attribute in chatUniformAttributes)
            {
                if (range.GetAttributeValue(attribute) == TextPattern.MixedAttributeValue) return false;
            }
            return NormalDecoration(range, TextPattern.UnderlineStyleAttribute) &&
                NormalDecoration(range, TextPattern.StrikethroughStyleAttribute);
        }

        [StructLayout(LayoutKind.Sequential)]
        struct ChatLastInput { public uint Size, Tick; }

        [DllImport("user32.dll")]
        static extern bool GetLastInputInfo(ref ChatLastInput input);

        static bool ChatInputTick(out uint tick)
        {
            var data = new ChatLastInput { Size = 8 };
            bool ok = GetLastInputInfo(ref data);
            tick = data.Tick;
            return ok;
        }

        static bool SameChatInput(uint tick)
        {
            uint current;
            return ChatInputTick(out current) && current == tick;
        }

        static bool CanWaitForChatFocus(Target target, AutomationElement field)
        {
            // Metadata only. Electron may briefly give focus to its pane/window while rebuilding
            // a paragraph. A different input control, password, process or foreground is final.
            if (InputNative.GetForegroundWindow() != target.Window) return false;
            IntPtr focus; uint thread, process;
            if (InputNative.TryGetFocusedInput(target.Window, out focus, out thread, out process) &&
                (process != target.Process || (focus != target.Focus && NativeEditor(InputNative.ClassName(focus))))) return false;
            try
            {
                var now = AutomationElement.FocusedElement;
                if (now == null) return true;
                if (now.Current.ProcessId != (int)target.Process || now.Current.IsPassword) return false;
                var boundary = protectionWalker.GetParent(now, protectionProperties);
                if (boundary != null && boundary.Cached.IsPassword) return false;
                if (Automation.Compare(now, field)) return true;
                var type = now.Current.ControlType;
                return type == ControlType.Window || type == ControlType.Pane || type == ControlType.Group ||
                    (type == ControlType.Document && now.Current.AutomationId == "RootWebArea");
            }
            catch (ElementNotAvailableException) { return true; }
            catch (COMException) { return true; }
        }

        static bool SamePublicChatEditor(Target target, AutomationElement field)
        {
            var current = AutomationElement.FocusedElement;
            if (current == null || !Automation.Compare(target.AutomationField, field) || !Automation.Compare(field, current) ||
                (current.Current.ControlType != ControlType.Edit && !IsBrowserComboBox(current)) ||
                !PublicAutomationField(target, current)) return false;
            var boundary = protectionWalker.GetParent(current, protectionProperties);
            return boundary != null && !boundary.Cached.IsPassword && boundary.Cached.ControlType == ControlType.Window &&
                new IntPtr(boundary.Current.NativeWindowHandle) == target.Window;
        }

        bool CanRestoreChatSelection(Target target, AutomationElement field, bool auto, uint tick)
        {
            if (CanAccessBoundField(target, field, auto)) return true;
            if (!SameChatInput(tick) || !Eligible(target, auto) || target.AutomationField == null) return false;
            // SetValue can move Chromium's Win32 keyboard focus from Chrome_RenderWidgetHostHWND to
            // Chrome_WidgetWin_1 while DOM focus stays on exactly the same checked editor. Target.Find
            // accepts the top HWND only if GUITHREADINFO explicitly reports it, or a genuine child.
            var first = Target.Find();
            if (first == null || first.Window != target.Window || first.Process != target.Process || first.Focus == target.Focus)
                return false;
            string widget = InputNative.ClassName(first.Focus);
            if (widget != "Chrome_RenderWidgetHostHWND" && !IsChromiumFrame(first.Focus))
                return false;
            if (!SamePublicChatEditor(target, field)) return false;
            var second = Target.Find();
            if (second == null || second.Window != first.Window || second.Focus != first.Focus ||
                second.Thread != first.Thread || second.Process != first.Process ||
                !SamePublicChatEditor(target, field) || !second.IsCurrent() ||
                !SameChatInput(tick) || !Eligible(target, auto)) return false;
            target.Focus = second.Focus;
            target.Thread = second.Thread;
            return CanAccessBoundField(target, field, auto);
        }

        TextPatternRange ChatTextNode(Target target, AutomationElement field, TextPattern provider, ChromeShape shape,
            string value, bool auto)
        {
            if (shape == ChromeShape.Atomic) return null;
            var walker = TreeWalker.RawViewWalker;
            var leaf = walker.GetFirstChild(field);
            if (leaf != null && shape == ChromeShape.Paragraph) leaf = walker.GetFirstChild(leaf);
            if (leaf == null || leaf.Current.ControlType != ControlType.Text) return null;
            try
            {
                var span = provider.RangeFromChild(leaf);
                return span != null && CanAccessBoundField(target, field, auto) &&
                    span.GetText(MaxBoundValue + 1) == value ? span : null;
            }
            catch (ArgumentException) { return null; }
            catch (InvalidOperationException) { return null; }
            catch (NotSupportedException) { return null; }
            catch (NotImplementedException) { return null; }
            catch (COMException) { return null; }
        }

        bool RestoreChatCaret(Target target, AutomationElement field, TextPattern provider, ValuePattern value,
            string updated, int offset, bool auto, ChromeShape shape, uint tick, TextPatternRange searchCaret, string previous)
        {
            // ProseMirror sometimes publishes the new string before replacing the native text node.
            // A selection on that detached node may briefly succeed, then return to zero. Rebind
            // only the caret, never the text. A keyboard/mouse event cancels the transaction.
            bool pendingSearch = searchCaret != null;
            uint timeout = pendingSearch ? 1800u : 450u;
            int attempts = pendingSearch ? 80 : 24;
            int started = Environment.TickCount;
            for (int attempt = 0; attempt < attempts && unchecked((uint)(Environment.TickCount - started)) <= timeout; attempt++)
            {
                if (!SameChatInput(tick)) return false;
                if (!Eligible(target, auto) || InputNative.GetForegroundWindow() != target.Window) return false;
                try
                {
                    if (!CanRestoreChatSelection(target, field, auto, tick))
                    {
                        if (!CanWaitForChatFocus(target, field)) return false;
                    }
                    else if (searchCaret != null && value.Current.Value == previous &&
                        provider.DocumentRange.GetText(MaxBoundValue + 1) == previous &&
                        EditorShape(target, field) == shape && CanAccessBoundField(target, field, auto) && SameChatInput(tick))
                    {
                        // On first use the DOM may already have the new text while UIA
                        // still reports the old query. Post the unchanged boundary once,
                        // then verify it against the refreshed value on the next pass.
                        var point = searchCaret;
                        searchCaret = null;
                        point.Select();
                    }
                    else if (value.Current.Value == updated && provider.DocumentRange.GetText(MaxBoundValue + 1) == updated &&
                        EditorShape(target, field) == shape && SameChatInput(tick) &&
                        ((pendingSearch && BoundCaretMatches(target, field, offset, auto)) ||
                         SelectBoundCaret(target, field, provider, updated, offset, auto,
                            ChatTextNode(target, field, provider, shape, updated, auto), tick)))
                    {
                        Thread.Sleep(16);
                        if (!SameChatInput(tick)) return false;
                        if (!Eligible(target, auto) || InputNative.GetForegroundWindow() != target.Window) return false;
                        if (CanRestoreChatSelection(target, field, auto, tick))
                        {
                            if (value.Current.Value == updated && BoundCaretMatches(target, field, offset, auto)) return true;
                        }
                        else if (!CanWaitForChatFocus(target, field)) return false;
                    }
                }
                catch (ElementNotAvailableException) { }
                catch (COMException) { if (!pendingSearch) return false; }
                catch (InvalidOperationException) { if (!pendingSearch) return false; }
                if (attempt + 1 < attempts) Thread.Sleep(pendingSearch && attempt >= 5 ? 24 : 8);
            }
            return false;
        }
    }
}
