using System.IO;
using System.Windows.Forms;

namespace LocalSwitcher
{
    internal static partial class IntegrationTest
    {
        static int CheckNativePasswords(StreamWriter report, Form form, TextBox password, TextBox publicEdit, InputController controller)
        {
            const int en = 0x409, ru = 0x419;
            bool phone = controller.PhoneTyping;
            int failed = 0, wait = (int)InputNative.GetDoubleClickTime() + 120;
            controller.PhoneTyping = true;
            controller.Automatic = controller.SingleShift = controller.DoubleShift = controller.BothShift = true;
            TestInput left = Gesture(Keys.LShiftKey, false), up = Gesture(Keys.LShiftKey, true);
            try
            {
                EndOfText(form, password, "ghbdtn", en);
                Type(form, password, left, up);
                Pump(wait);
                if (!Verify(report, "Masked EDIT single Shift keeps HKL", form, password, "ghbdtn", en)) failed++;
                Type(form, password, left, up, left, up);
                Pump(wait);
                if (!Verify(report, "Masked EDIT double Shift leaves text and HKL untouched", form, password, "ghbdtn", en)) failed++;
                for (int i = 0; i < 2; i++)
                {
                    bool enabled = i == 0;
                    controller.Automatic = enabled;
                    Type(form, password, left, Gesture(Keys.RShiftKey, false), Gesture(Keys.RShiftKey, true), up);
                    Pump(wait);
                    failed += ReportPolicy(report, controller.Automatic == enabled, "Masked EDIT both Shifts keep automatic " + enabled);
                }
                controller.Automatic = true;
                EndOfText(form, password, "", ru);
                PressLetter(form, password, Keys.G);
                if (!Verify(report, "Masked EDIT retains lowercase", form, password, "п", ru)) failed++;
                EndOfText(form, password, "сегодян", ru);
                TwoSpaces(form, password);
                if (!Verify(report, "Masked EDIT skips spelling and double-space period", form, password, "сегодян  ", ru)) failed++;
                EndOfText(form, password, "в течении дня", ru);
                Space(form, password);
                if (!Verify(report, "Masked EDIT skips grammar", form, password, "в течении дня ", ru)) failed++;
                EndOfText(form, publicEdit, "ghbdtn", en);
                Space(form, publicEdit);
                if (!Verify(report, "Public control still switches before password focus", form, publicEdit, "Привет ", ru)) failed++;
                EndOfText(form, password, "Привет ", ru);
                UndoCorrection(form, password);
                // An editor may itself implement Ctrl+Alt+Backspace. This fixture leaves it unchanged.
                if (!Verify(report, "Undo cannot repeat the previous field's replacement in masked EDIT", form, password, "Привет ", ru)) failed++;
                password.UseSystemPasswordChar = false;
                password.PasswordChar = '\u2022';
                EndOfText(form, password, "ghbdtn", en);
                Space(form, password);
                if (!Verify(report, "Custom password mask keeps input and language", form, password, "ghbdtn ", en)) failed++;
            }
            finally
            {
                password.UseSystemPasswordChar = true;
                controller.PhoneTyping = phone;
                controller.Automatic = true;
                controller.SingleShift = controller.DoubleShift = controller.BothShift = false;
            }
            return failed;
        }
    }
}
