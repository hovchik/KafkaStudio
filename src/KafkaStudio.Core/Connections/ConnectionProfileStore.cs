using KafkaStudio.Core.Persistence;

namespace KafkaStudio.Core.Connections;

/// <summary>
/// Encrypts/decrypts secrets (SASL passwords) before they are written to disk. The hosting app plugs
/// in a platform implementation (Windows DPAPI in KafkaStudio.App); without one, secrets are stored
/// as-is, exactly like before.
/// </summary>
public interface ISecretProtector
{
    /// <summary>Short scheme tag written in front of protected values, e.g. "dpapi".</summary>
    string Scheme { get; }

    string Protect(string plaintext);

    string Unprotect(string protectedValue);
}

/// <summary>
/// Persists <see cref="ConnectionProfile"/>s to a small JSON file under the user's local app data
/// folder, so connections added on the Connections screen survive an app restart.
/// </summary>
public static class ConnectionProfileStore
{
    private const string FileName = "connections.json";

    /// <summary>Optional secret protector; see <see cref="ISecretProtector"/>.</summary>
    public static ISecretProtector? Protector { get; set; }

    public static IReadOnlyList<ConnectionProfile> Load() =>
        JsonFileStore.Load<List<ConnectionProfile>>(FileName, new List<ConnectionProfile>())
            .Where(p => !string.IsNullOrWhiteSpace(p.Name) && p.BootstrapServers is not null)
            .Select(p => p with
            {
                SaslPassword = Reveal(p.SaslPassword),
                SchemaRegistryPassword = Reveal(p.SchemaRegistryPassword),
                AdvancedProperties = MapSecretProperties(p.AdvancedProperties, Reveal)
            })
            .ToList();

    /// <summary>Returns an error message on failure, or null on success.</summary>
    public static string? Save(IEnumerable<ConnectionProfile> profiles)
    {
        List<ConnectionProfile> hidden;
        try
        {
            hidden = profiles.Select(p => p with
            {
                SaslPassword = Hide(p.SaslPassword),
                SchemaRegistryPassword = Hide(p.SchemaRegistryPassword),
                AdvancedProperties = MapSecretProperties(p.AdvancedProperties, Hide)
            }).ToList();
        }
        catch (Exception ex)
        {
            // Never fall back to writing the secret in plain text; keep the file as it was.
            return $"Connections were not saved: a password couldn't be encrypted ({ex.Message}).";
        }
        return JsonFileStore.TrySave(FileName, hidden);
    }

    /// <summary>True for advanced (librdkafka) properties that hold a secret, e.g. ssl.key.password,
    /// sasl.jaas.config, sasl.oauthbearer.client.secret or ssl.key.pem.</summary>
    public static bool IsSecretProperty(string key) =>
        key.Contains("password", StringComparison.OrdinalIgnoreCase) ||
        key.Contains("secret", StringComparison.OrdinalIgnoreCase) ||
        key.Contains("jaas", StringComparison.OrdinalIgnoreCase) ||
        key.Contains("key.pem", StringComparison.OrdinalIgnoreCase);

    private static IReadOnlyDictionary<string, string> MapSecretProperties(IReadOnlyDictionary<string, string>? properties, Func<string?, string?> map) =>
        (properties ?? new Dictionary<string, string>())
            .Select(kv => (kv.Key, Value: IsSecretProperty(kv.Key) ? map(kv.Value) : kv.Value))
            .Where(kv => kv.Value is not null) // a secret that can't be decrypted here is dropped, like the passwords
            .ToDictionary(kv => kv.Key, kv => kv.Value!, StringComparer.Ordinal);

    private static string? Hide(string? secret)
    {
        if (string.IsNullOrEmpty(secret) || Protector is not { } protector) return secret;
        return $"{protector.Scheme}:{protector.Protect(secret)}";
    }

    private static string? Reveal(string? stored)
    {
        if (string.IsNullOrEmpty(stored) || Protector is not { } protector) return stored;
        var prefix = protector.Scheme + ":";
        if (!stored.StartsWith(prefix, StringComparison.Ordinal)) return stored; // legacy plaintext value
        try
        {
            return protector.Unprotect(stored[prefix.Length..]);
        }
        catch
        {
            // Encrypted for another user/machine: better to ask for the password again than to send
            // ciphertext to the broker as if it were the password.
            return null;
        }
    }
}
