using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Unclassified.Messaging.Abstractions;
using Unclassified.Messaging.Infrastructure;
using Unclassified.Messaging.Rmp;

namespace Unclassified.Messaging.UnitTests.Infrastructure;

/// <summary>
/// Tests the end of a connection handshake, which two threads see: the handshake thread after
/// sending its message, and the read thread after receiving one.
/// </summary>
[TestClass]
public sealed class MessagingCoreShould
{
	private static readonly TimeSpan testTimeout = TimeSpan.FromSeconds(10);

	[TestMethod]
	public async Task RunHandshakeCompleteHandlerOnceWhenBothThreadsSeeTheCompletedHandshake()
	{
		var connection = new ScriptedConnection(incomingMessageCount: 2);
		var handshakeSerializer = new ReceiveFirstHandshakeSerializer(connection);
		int handlerRunCount = 0;
		var core = CreateCore(
			new RecordingSerializerFactory(handshakeSerializer),
			(state, _) =>
			{
				if (state == ConnectionState.HandshakeComplete)
				{
					Interlocked.Increment(ref handlerRunCount);
				}
				return Task.CompletedTask;
			});

		var connectionTask = core.RunServerConnection(connection);
		await handshakeSerializer.HandshakeThreadFinished.WaitAsync(testTimeout);
		connection.Close();
		await connectionTask.WaitAsync(testTimeout);

		Assert.AreEqual(1, handlerRunCount);
	}

	[TestMethod]
	public async Task UseNegotiatedSerializerWhileLastHandshakeMessageIsBeingSent()
	{
		var connection = new ScriptedConnection(incomingMessageCount: 1);
		var serializerFactory = new RecordingSerializerFactory(new SendFirstHandshakeSerializer());
		var core = CreateCore(serializerFactory, (_, _) => Task.CompletedTask);

		var connectionTask = core.RunServerConnection(connection);
		await connection.AllMessagesProcessed.WaitAsync(testTimeout);
		connection.Close();
		await connectionTask.WaitAsync(testTimeout);

		Assert.IsFalse(serializerFactory.RequestedTypes.Contains(null));
	}

	[TestMethod]
	[DataRow(false)]
	[DataRow(true)]
	public async Task UseNegotiatedSerializerForMessageSentBeforeHandshakeStepSetsIt(
		bool isResponseAwaited)
	{
		var connection = new ScriptedConnection(incomingMessageCount: 0);
		var serializerFactory = new RecordingSerializerFactory(new CompletedHandshakeSerializer());
		var core = CreateCore(serializerFactory, (_, _) => Task.CompletedTask);
		var connectionTask = core.RunServerConnection(connection);
		var clientConnection = core.ServerClients.Keys.Single();
		using var responseCts = new CancellationTokenSource();

		var sendTask = isResponseAwaited ?
			core.SendWithResponse(new RmpMessage(), clientConnection, responseCts.Token) :
			core.SendWithoutResponse(new RmpMessage(), clientConnection);
		responseCts.Cancel();
		await Task.WhenAny(sendTask).WaitAsync(testTimeout);
		connection.Close();
		await connectionTask.WaitAsync(testTimeout);

		CollectionAssert.AreEqual(
			new[] { ScriptedHandshakeSerializer.SerializationType },
			serializerFactory.RequestedTypes.ToArray());
	}

	private static MessagingCore CreateCore(
		ISerializerFactory serializerFactory,
		ConnectionHandler connectionHandler) =>
		new(
			new ClientContextFactory(),
			serializerFactory,
			requestHandler: (_, _) => Task.FromResult<IMessage?>(null),
			connectionHandler: connectionHandler);

	/// <summary>
	/// A connection for a handshake of one byte messages. It delivers the first message at once and
	/// a second one when this side's last message is being sent, which it holds until the read
	/// thread has processed all messages.
	/// </summary>
	private sealed class ScriptedConnection(int incomingMessageCount) : IConnection
	{
		public const byte OtherMessage = 1;
		public const byte LastMessage = 2;

		private readonly TaskCompletionSource lastMessageSending =
			new(TaskCreationOptions.RunContinuationsAsynchronously);

		private readonly TaskCompletionSource allMessagesProcessed =
			new(TaskCreationOptions.RunContinuationsAsynchronously);

		private readonly TaskCompletionSource closed =
			new(TaskCreationOptions.RunContinuationsAsynchronously);

		private int readCount;

		/// <summary>
		/// Completes when the read thread asks for more data after the last incoming message. It
		/// then stays in <see cref="Read"/> and no longer touches the handshake serializer.
		/// </summary>
		public Task AllMessagesProcessed => allMessagesProcessed.Task;

		public string? Address => "scripted";

		public bool BypassLimits => true;

		public void Close() => closed.TrySetResult();

		public async Task SendHandshake(
			ReadOnlyMemory<byte> bytes,
			CancellationToken cancellationToken)
		{
			if (bytes.Span[0] == LastMessage)
			{
				lastMessageSending.TrySetResult();
				await allMessagesProcessed.Task;
			}
		}

		public Task SendMessage(
			ReadOnlyMemory<byte> bytes,
			CancellationToken cancellationToken) =>
			Task.CompletedTask;

		public Task Flush(CancellationToken cancellationToken) => Task.CompletedTask;

		public async Task<int> Read(Memory<byte> buffer, CancellationToken cancellationToken)
		{
			readCount++;
			if (readCount == 2 && incomingMessageCount >= 2)
			{
				await lastMessageSending.Task;
			}
			if (readCount <= incomingMessageCount)
			{
				buffer.Span[0] = OtherMessage;
				return 1;
			}
			allMessagesProcessed.TrySetResult();
			await closed.Task;
			return 0;
		}
	}

	/// <summary>
	/// The members that the scripted handshakes share.
	/// </summary>
	private abstract class ScriptedHandshakeSerializer : IHandshakeSerializer
	{
		public const string SerializationType = "scripted";

		public abstract bool SendFirst { get; }

		public abstract bool IsHandshakeComplete { get; }

		public TimeSpan Timeout => testTimeout;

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
	/// A handshake that receives a message, replies to it and receives the final message, which
	/// completes it, like a client of the RMP handshake.
	/// </summary>
	private sealed class ReceiveFirstHandshakeSerializer(ScriptedConnection scriptedConnection)
		: ScriptedHandshakeSerializer
	{
		private readonly TaskCompletionSource handshakeThreadFinished =
			new(TaskCreationOptions.RunContinuationsAsynchronously);

		private int receivedCount;
		private int completedReadCount;
		private volatile bool isHandshakeComplete;

		/// <summary>
		/// Completes when the handshake thread has passed its loop condition after its last step.
		/// </summary>
		/// <remarks>
		/// Only that thread reads <see cref="IsHandshakeComplete"/> after the read thread has
		/// processed the final message: once at the start of its step and once as its loop
		/// condition, so the second read means that the step has ended. This relies on the order of
		/// these calls in <see cref="MessagingCore"/>; if that changes, the test times out instead
		/// of passing wrongly.
		/// </remarks>
		public Task HandshakeThreadFinished => handshakeThreadFinished.Task;

		public override bool SendFirst => false;

		public override bool IsHandshakeComplete
		{
			get
			{
				if (scriptedConnection.AllMessagesProcessed.IsCompleted &&
					Interlocked.Increment(ref completedReadCount) == 2)
				{
					handshakeThreadFinished.TrySetResult();
				}
				return isHandshakeComplete;
			}
		}

		public override byte[] Serialize() => [ScriptedConnection.LastMessage];

		public override void Deserialize(ReadOnlySpan<byte> bytes, IConnection connection)
		{
			receivedCount++;
			isHandshakeComplete = receivedCount == 2;
		}
	}

	/// <summary>
	/// A handshake that sends a message, receives the reply and sends the final message, which
	/// completes it as soon as it is serialized, like the router of the RMP handshake.
	/// </summary>
	/// <remarks>
	/// It lets the read thread find the handshake incomplete in its step and complete in its next
	/// check, while the handshake thread sends the last message and has not taken its step yet. The
	/// read thread runs from the deserialization to these checks without yielding, as nothing on
	/// its way really waits, so its thread ID tells its checks from those of the handshake thread.
	/// </remarks>
	private sealed class SendFirstHandshakeSerializer : ScriptedHandshakeSerializer
	{
		private readonly ManualResetEventSlim readThreadStepChecked = new();
		private readonly ManualResetEventSlim handshakeMarkedComplete = new();

		private int sentCount;
		private int readThreadCheckCount;
		private volatile int readThreadId = -1;
		private volatile bool isHandshakeComplete;

		public override bool SendFirst => true;

		public override bool IsHandshakeComplete
		{
			get
			{
				if (Environment.CurrentManagedThreadId == readThreadId)
				{
					readThreadCheckCount++;
					if (readThreadCheckCount == 1)
					{
						bool isCompleteInStep = isHandshakeComplete;
						readThreadStepChecked.Set();
						return isCompleteInStep;
					}
					if (readThreadCheckCount == 2)
					{
						handshakeMarkedComplete.Wait(testTimeout);
					}
				}
				return isHandshakeComplete;
			}
		}

		public override byte[] Serialize()
		{
			sentCount++;
			if (sentCount == 1)
			{
				return [ScriptedConnection.OtherMessage];
			}
			readThreadStepChecked.Wait(testTimeout);
			isHandshakeComplete = true;
			handshakeMarkedComplete.Set();
			return [ScriptedConnection.LastMessage];
		}

		public override void Deserialize(ReadOnlySpan<byte> bytes, IConnection connection)
		{
			readThreadId = Environment.CurrentManagedThreadId;
		}
	}

	/// <summary>
	/// A handshake that is complete from the start, so that no handshake step has set the message
	/// serializer when a message is sent.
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
	private sealed class RecordingSerializerFactory(IHandshakeSerializer handshakeSerializer)
		: ISerializerFactory
	{
		public ConcurrentQueue<string?> RequestedTypes { get; } = new();

		public IHandshakeSerializer? CreateHandshakeSerializer(ClientContext clientContext) =>
			handshakeSerializer;

		public IMessageSerializer CreateMessageSerializer(string? type)
		{
			RequestedTypes.Enqueue(type);
			return new EmptyMessageSerializer();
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
