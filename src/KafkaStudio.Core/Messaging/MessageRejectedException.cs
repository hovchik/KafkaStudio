namespace KafkaStudio.Core.Messaging;

/// <summary>The cluster will never accept this message (e.g. it is too large), so sending it again can't help.</summary>
public sealed class MessageRejectedException(string message, Exception? inner = null) : Exception(message, inner);
