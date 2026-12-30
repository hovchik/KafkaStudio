using Avalonia;
using Avalonia.Media;
using Avalonia.Styling;

namespace KafkaStudio.App.Converters;

/// <summary>
/// Looks brushes up from the design tokens (Styles/Tokens.axaml) for the current theme variant, so
/// converters that hand brushes to the UI follow a Dark/Light switch instead of baking in colors.
/// Falls back to a neutral brush when a key is missing so a typo can never crash a template.
/// </summary>
internal static class ThemeBrushes
{
    private static readonly IBrush Fallback = new SolidColorBrush(Color.Parse("#808A94A8"));

    // One live brush per key: a converter only runs when its binding changes, so brushes already handed
    // out are recolored in place when the theme switches. UI thread only.
    private static readonly Dictionary<string, SolidColorBrush> Live = new();

    public static IBrush Get(string key)
    {
        if (Live.TryGetValue(key, out var live)) return live;
        if (Application.Current is not { } app || Lookup(app, key) is not { } color) return Fallback;

        if (Live.Count == 0) app.ActualThemeVariantChanged += (_, _) => Recolor(app);
        return Live[key] = new SolidColorBrush(color);
    }

    private static void Recolor(Application app)
    {
        foreach (var (key, brush) in Live)
        {
            if (Lookup(app, key) is { } color) brush.Color = color;
        }
    }

    private static Color? Lookup(Application app, string key) =>
        app.TryGetResource(key, app.ActualThemeVariant ?? ThemeVariant.Dark, out var value) && value is ISolidColorBrush brush
            ? brush.Color
            : null;
}
