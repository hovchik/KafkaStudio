using System.Collections.ObjectModel;

namespace KafkaStudio.App.ViewModels.Shared;

public static class CollectionSync
{
    /// <summary>
    /// Makes <paramref name="target"/> contain exactly <paramref name="source"/> (sorted), mutating it in
    /// place. Unlike Clear()+Add, items that stay keep their identity - so a ComboBox bound to the
    /// collection doesn't lose its selection (and push null into the ViewModel) every time an unrelated
    /// connection is added or removed.
    /// </summary>
    public static void SyncSorted(ObservableCollection<string> target, IEnumerable<string> source)
    {
        var desired = source.Distinct(StringComparer.Ordinal).OrderBy(s => s, StringComparer.OrdinalIgnoreCase).ToList();
        var desiredSet = new HashSet<string>(desired, StringComparer.Ordinal);

        for (var i = target.Count - 1; i >= 0; i--)
        {
            if (!desiredSet.Contains(target[i])) target.RemoveAt(i);
        }

        for (var i = 0; i < desired.Count; i++)
        {
            if (i < target.Count && target[i] == desired[i]) continue;
            var existing = target.IndexOf(desired[i]);
            if (existing >= 0) target.Move(existing, i);
            else target.Insert(i, desired[i]);
        }
    }

    /// <summary>Updates a screen's connection list and returns the selection it should have now:
    /// <paramref name="selected"/> while it still exists, else the only connection (or, with
    /// <paramref name="pickFirst"/>, the first one), else null.</summary>
    public static string? SyncConnections(ObservableCollection<string> names, AppState state, string? selected, bool pickFirst = false)
    {
        SyncSorted(names, state.Connections.Keys);
        if (selected is not null && names.Contains(selected)) return selected;
        return names.Count == 1 || pickFirst ? names.FirstOrDefault() : null;
    }
}
