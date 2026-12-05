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

	private readonly SemaphoreSlim handshakeReceivedSignal = new(0);
	private readonly TaskCompletionSource handshakeCompleteTcs = new();
	private int isHandshakeCompletionStarted;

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

	/// <summary>
	/// Waits until a handshake message has been received and validated.
	/// </summary>
	/// <param name="timeout">The time to wait.</param>
	/// <returns>true if a message was received, false if the time has run out.</returns>
	internal Task<bool> WaitForHandshakeReceived(TimeSpan timeout)
	{
		return handshakeReceivedSignal.WaitAsync(timeout);
	}

	/// <summary>
	/// Called when a handshake message has been received and validated.
	/// </summary>
	/// <remarks>
	/// The messages are received on another thread than the one that runs the handshake steps, and
	/// a message can arrive before that thread starts waiting for it. So the signal is counted and
	/// stays until it is waited for. On a loopback connection, a lost signal would never recover
	/// because the connection cannot be reopened after the handshake timeout.
	/// </remarks>
	internal void HandshakeReceived()
	{
		handshakeReceivedSignal.Release();
	}

	/// <summary>
	/// Gets a Task that completes when the handshake for the connection is complete. This is only
	/// valid if a <see cref="HandshakeSerializer"/> is set.
	/// </summary>
	public Task WhenHandshakeComplete => handshakeCompleteTcs.Task;

	/// <summary>
	/// Determines whether the caller is the first to complete the handshake of this connection.
	/// </summary>
	/// <returns>true for the first call; otherwise, false.</returns>
	/// <remarks>
	/// The thread that sends the handshake and the thread that receives it both check for the
	/// completed handshake after their step, and both can see it when the final message is
	/// processed while the other thread is still finishing its step. Only one of them may run the
	/// completion.
	/// </remarks>
	internal bool TryStartHandshakeCompletion()
	{
		return Interlocked.Exchange(ref isHandshakeCompletionStarted, 1) == 0;
	}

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
	/// Indicates whether the connection is closed and no responses can arrive anymore. Only
	/// accessed while <see cref="AwaitedResponses"/> is locked.
	/// </summary>
	internal bool AreResponsesClosed { get; set; }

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
