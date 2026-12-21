namespace LocalSwitcher
{
    public sealed partial class InputController
    {
        private static Change PlanLiveWord(string text, bool selection, bool truncated)
        {
            if (selection) return null;
            string before;
            bool toRussian;
            Preferences preferences = CorrectionOptions.Current;
            string after = LayoutEngine.LiveReplacement(text, truncated, preferences.Words, preferences.Rules, out before, out toRussian);
            return after == null ? null : new Change { Before = before, After = after, ToRussian = toRussian, SwitchLayout = true };
        }
    }
}
