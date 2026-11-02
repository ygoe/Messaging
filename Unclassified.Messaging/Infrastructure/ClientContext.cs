using System.Diagnostics;
using Unclassified.Messaging.Abstractions;

namespace Unclassified.Messaging.Infrastructure;

/// <summary>
/// Contains information about a messaging connection.
/// </summary>
[DebuggerDisplay($"{{{nameof(Connection)}}}")]
public class ClientContext
{
	private long lastMessageId;
	private readonly object lastMessageIdLocker = new();

	/// <summary>
	/// The messaging instance that is using this connection.
	/// </summary>
	protected readonly MessagingCore messagingCore;

	private TaskCompletionSource handshakeContinueTcs = new();
	private readonly TaskCompletionSource handshakeCompleteTcs = new();

	/// <summary>
	/// Initializes a new instance of the <see cref="ClientContext"/> class.
	/// </summary>
	/// <param name="connection">The connection.</param>
	/// <param name="messagingCore">The messaging instance.</param>
	protected internal ClientContext(IConnection connection, MessagingCore messagingCore)
	{
		Connection = connection;
		this.messagingCore = messagingCore;
	}

	/// <summary>
	/// Gets the connection.
	/// </summary>
	public IConnection Connection { get; }

	/// <summary>
	/// Gets the handshake serializer that is used for the connection.
	/// If null, no handshake is used for the connection.
	/// </summary>
	public IHandshakeSerializer? HandshakeSerializer { get; set; }

	internal Task WhenHandshakeContinue => handshakeContinueTcs.Task;

	/// <summary>
	/// Called when the handshake should continue with the next step.
	/// </summary>
	internal void HandshakeContinue()
	{
		Interlocked.Exchange(ref handshakeContinueTcs, new()).TrySetResult();
	}

	/// <summary>
	/// Gets a Task that completes when the handshake for the connection is complete. This is only
	/// valid if a <see cref="HandshakeSerializer"/> is set.
	/// </summary>
	public Task WhenHandshakeComplete => handshakeCompleteTcs.Task;

	/// <summary>
	/// Called when the handshake is complete.
	/// </summary>
	internal void HandshakeComplete()
	{
		handshakeCompleteTcs.TrySetResult();
	}

	/// <summary>
	/// Gets the message serializer that is used for the connection. This may only be set after the
	/// handshake is complete.
	/// </summary>
	public IMessageSerializer? MessageSerializer { get; set; }

	/// <summary>
	/// The awaited responses for sent request messages.
	/// </summary>
	internal Dictionary<long, TaskCompletionSource<IMessage>> AwaitedResponses { get; } = [];

	/// <summary>
	/// Gets the next request message ID for the connection.
	/// </summary>
	/// <returns>The next message ID.</returns>
	public long GetNextMessageId()
	{
		lock (lastMessageIdLocker)
		{
			lastMessageId = (lastMessageId + 1) % (1 << 31);
			return lastMessageId;
		}
	}

	/// <summary>
	/// Gets the time in UTC of the last observed network traffic (sent or received).
	/// </summary>
	public DateTime? LastTrafficTime { get; internal set; }

	/// <summary>
	/// Gets the time in UTC of the last sent network traffic.
	/// </summary>
	public DateTime? LastSentTime { get; internal set; }

	/// <summary>
	/// Gets the time in UTC of the last received network traffic.
	/// </summary>
	public DateTime? LastReceivedTime { get; internal set; }
}
