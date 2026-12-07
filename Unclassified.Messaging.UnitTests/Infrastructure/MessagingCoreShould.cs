using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Unclassified.Messaging.Abstractions;
using Unclassified.Messaging.Implementations;
using Unclassified.Messaging.Infrastructure;
using Unclassified.Messaging.Rmp;
using Unclassified.Messaging.Rmp.Internal;
using static Unclassified.Messaging.UnitTests.TestSupport.TestTiming;

namespace Unclassified.Messaging.UnitTests.Infrastructure;

/// <summary>
/// Tests how the core runs a server connection: its handshake, its limits, and the messages that
/// it receives and sends.
/// </summary>
/// <remarks>
/// The tests drive the core through scripted connections and handshake serializers, without a
/// client on the other side.
/// </remarks>
[TestClass]
public sealed partial class MessagingCoreShould
{
	public TestContext TestContext { get; set; }

	private static MessagingCore CreateCore(
		ISerializerFactory serializerFactory,
		ConnectionHandler? connectionHandler = null,
		MessagingOptions? options = null) =>
		new(
			new ClientContextFactory(),
			serializerFactory,
			requestHandler: (_, _) => Task.FromResult<IMessage?>(null),
			connectionHandler: connectionHandler,
			options: options);

	/// <summary>
	/// Creates the message serializer of the RMP messages.
	/// </summary>
	private static JsonMessageSerializer<RmpMessage> CreateJsonSerializer(
		JsonMessageFraming framing = JsonMessageFraming.Plain) =>
		new(SourceGenerationContext.Default.RmpMessage, framing);

	/// <summary>
	/// The members that the scripted handshakes share.
	/// </summary>
	private abstract class ScriptedHandshakeSerializer : IHandshakeSerializer
	{
		public const string SerializationType = "scripted";

		public abstract bool SendFirst { get; }

		public abstract bool IsHandshakeComplete { get; }

		public virtual TimeSpan Timeout => WaitLimit;

		public string? MessageSerializationType => SerializationType;

		public abstract byte[] Serialize();

		public abstract void Deserialize(ReadOnlySpan<byte> bytes, IConnection connection);

		public Task<bool> ValidateReceivedHandshake(ClientContext clientContext) =>
			Task.FromResult(true);

		public int GetHandshakeLength(IList<byte> bytes) => bytes.Count > 0 ? 1 : -1;

		public void Log(bool sending, ReadOnlySpan<byte> bytes, ILogger logger)
		{
		}
	}

	/// <summary>
	/// A handshake that is complete from the start, so that no handshake step has set the message
	/// serializer when a message is sent or received.
	/// </summary>
	private sealed class CompletedHandshakeSerializer : ScriptedHandshakeSerializer
	{
		public override bool SendFirst => false;

		public override bool IsHandshakeComplete => true;

		public override byte[] Serialize() => throw new NotSupportedException();

		public override void Deserialize(ReadOnlySpan<byte> bytes, IConnection connection) =>
			throw new NotSupportedException();
	}

	/// <summary>
	/// A serializer factory that records the requested message serialization types.
	/// </summary>
	/// <param name="handshakeSerializer">The handshake of each connection, or null.</param>
	/// <param name="messageSerializer">The message serializer to return for any type, or null for
	///   an <see cref="EmptyMessageSerializer"/>.</param>
	private sealed class RecordingSerializerFactory(
		IHandshakeSerializer? handshakeSerializer,
		IMessageSerializer? messageSerializer = null)
		: ISerializerFactory
	{
		public ConcurrentQueue<string?> RequestedTypes { get; } = new();

		public IHandshakeSerializer? CreateHandshakeSerializer(ClientContext clientContext) =>
			handshakeSerializer;

		public IMessageSerializer CreateMessageSerializer(string? type)
		{
			RequestedTypes.Enqueue(type);
			return messageSerializer ?? new EmptyMessageSerializer();
		}
	}

	/// <summary>
	/// A message serializer for a connection on which no message arrives, and a message that is
	/// sent has no content.
	/// </summary>
	private sealed class EmptyMessageSerializer : IMessageSerializer
	{
		public IMessage CreateMessage() => throw new NotSupportedException();

		public byte[] Serialize(IMessage message) => [];

		public IMessage Deserialize(ReadOnlySpan<byte> bytes, ILogger? logger) =>
			throw new NotSupportedException();

		public int GetMessageLength(IList<byte> bytes, ILogger? logger) => -1;

		public void Log(bool sending, IMessage message, ReadOnlySpan<byte> bytes, ILogger logger)
		{
		}
	}
}
