using System.Text;
using System.Threading.Channels;
using Unclassified.Messaging.Abstractions;

namespace Unclassified.Messaging.UnitTests.TestSupport;

/// <summary>
/// A connection that delivers the data that a test passes to it and records the data that is sent
/// on it.
/// </summary>
internal sealed class TestConnection(string address = "test", bool bypassLimits = false)
	: IConnection
{
	private readonly Channel<byte[]> incoming = Channel.CreateUnbounded<byte[]>();
	private readonly Channel<byte[]> sent = Channel.CreateUnbounded<byte[]>();

	private readonly TaskCompletionSource closed =
		new(TaskCreationOptions.RunContinuationsAsynchronously);

	private volatile TaskCompletionSource waitingForData =
		new(TaskCreationOptions.RunContinuationsAsynchronously);

	private ReadOnlyMemory<byte> pendingData;

	public string? Address => address;

	public bool BypassLimits => bypassLimits;

	/// <summary>
	/// Gets a task that completes when the connection is closed.
	/// </summary>
	public Task Closed => closed.Task;

	/// <summary>
	/// Gets a task that completes when the reader asks for more data after it has read all the
	/// delivered data, so that it has processed that data.
	/// </summary>
	public Task WaitingForData => waitingForData.Task;

	/// <summary>
	/// Delivers data to the reader of the connection.
	/// </summary>
	/// <returns>A task that completes when the reader asks for more data after this data.</returns>
	public Task Deliver(byte[] data)
	{
		var nextWaitingForData = new TaskCompletionSource(
			TaskCreationOptions.RunContinuationsAsynchronously);
		// Replaced before the data is written, so that the reader completes it only after the data
		waitingForData = nextWaitingForData;
		incoming.Writer.TryWrite(data);
		return nextWaitingForData.Task;
	}

	/// <summary>
	/// Delivers text to the reader of the connection, encoded as UTF-8.
	/// </summary>
	/// <returns>A task that completes when the reader asks for more data after this text.</returns>
	public Task Deliver(string text) => Deliver(Encoding.UTF8.GetBytes(text));

	/// <summary>
	/// Returns the sent data of each send call that has completed so far.
	/// </summary>
	public List<string> TakeSentTexts()
	{
		var texts = new List<string>();
		while (sent.Reader.TryRead(out byte[]? bytes))
		{
			texts.Add(Encoding.UTF8.GetString(bytes));
		}
		return texts;
	}

	/// <summary>
	/// Waits for the data of the next send call.
	/// </summary>
	public async Task<string> ReadSentText()
	{
		byte[] bytes = await sent.Reader.ReadAsync().AsTask().WaitAsync(TestTiming.WaitLimit);
		return Encoding.UTF8.GetString(bytes);
	}

	public void Close()
	{
		incoming.Writer.TryComplete();
		closed.TrySetResult();
	}

	public Task SendHandshake(ReadOnlyMemory<byte> bytes, CancellationToken cancellationToken) =>
		SendMessage(bytes, cancellationToken);

	public Task SendMessage(ReadOnlyMemory<byte> bytes, CancellationToken cancellationToken)
	{
		sent.Writer.TryWrite(bytes.ToArray());
		return Task.CompletedTask;
	}

	public Task Flush(CancellationToken cancellationToken) => Task.CompletedTask;

	public async Task<int> Read(Memory<byte> buffer, CancellationToken cancellationToken)
	{
		if (pendingData.IsEmpty)
		{
			// Taken before looking for data, so that data delivered after this look completes only
			// the signal that belongs to it
			var waiting = waitingForData;
			if (!incoming.Reader.TryRead(out byte[]? data))
			{
				waiting.TrySetResult();
				try
				{
					data = await incoming.Reader.ReadAsync(cancellationToken);
				}
				catch (ChannelClosedException)
				{
					return 0;
				}
			}
			pendingData = data;
		}
		int length = Math.Min(buffer.Length, pendingData.Length);
		pendingData[..length].CopyTo(buffer);
		pendingData = pendingData[length..];
		return length;
	}
}
