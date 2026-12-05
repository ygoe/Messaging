using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Unclassified.Messaging.Abstractions;
using Unclassified.Messaging.Infrastructure;
using Unclassified.Messaging.Util;

namespace Unclassified.Messaging.Implementations;

[DebuggerDisplay($"Buffered: {{{nameof(baseConnection)}}}")]
internal class BufferedConnection : IConnection
{
	private readonly IConnection baseConnection;
	private readonly ILogger? logger;
	private readonly List<byte> sendBuffer = [];
	private readonly Timer sendTimer;
	private readonly SemaphoreSlim bufferMutex = new(1, 1);
	private readonly Stopwatch stopwatch = new();

	private readonly int waitMs = 20;
	private readonly int maxWaitMs = 500;
	private readonly int maxSize = 10_000;

	private bool isClosed;

	public BufferedConnection(IConnection baseConnection, MessagingOptions? options, ILogger? logger)
	{
		this.baseConnection = baseConnection;
		this.logger = logger;
		sendTimer = new Timer(OnTimer);

		if (options != null)
		{
			waitMs = options.SendBufferWaitMs;
			maxWaitMs = options.SendBufferMaxWaitMs;
			maxSize = options.SendBufferMaxSize;
		}
	}

	public async Task SendMessage(ReadOnlyMemory<byte> bytes, CancellationToken cancellationToken)
	{
		await bufferMutex.WaitAsync(cancellationToken).ConfigureAwait(false);
		try
		{
			if (sendBuffer.Count + bytes.Length > maxSize)
			{
				// New data would exceed the buffer size: send buffer now
				sendTimer.Change(Timeout.Infinite, Timeout.Infinite);
				await SendBuffer(cancellationToken).ConfigureAwait(false);
			}
			if (bytes.Length > maxSize)
			{
				// New data would never fit in the buffer size (also implies previous condition):
				// send message immediately
				await baseConnection.SendMessage(bytes, cancellationToken).ConfigureAwait(false);
			}
			else
			{
				// Add to buffer and reschedule sending
				sendBuffer.AddRange(bytes.Span);
				Reschedule();
				stopwatch.Start();
			}
		}
		finally
		{
			bufferMutex.Release();
		}
	}

	public async Task Flush(CancellationToken cancellationToken)
	{
		await bufferMutex.WaitAsync(cancellationToken).ConfigureAwait(false);
		try
		{
			sendTimer.Change(Timeout.Infinite, Timeout.Infinite);
			await SendBuffer(cancellationToken).ConfigureAwait(false);
		}
		finally
		{
			bufferMutex.Release();
		}
	}

	private void Reschedule()
	{
		int delayTime = Math.Min(waitMs, maxWaitMs - (int)stopwatch.ElapsedMilliseconds);
		if (delayTime < 0)
			delayTime = 0;
		sendTimer.Change(delayTime, Timeout.Infinite);
	}

	private void OnTimer(object? unusedState)
	{
		SendBufferedData().Forget(logger);
	}

	private async Task SendBufferedData()
	{
		await bufferMutex.WaitAsync().ConfigureAwait(false);
		try
		{
			await SendBuffer(CancellationToken.None).ConfigureAwait(false);
		}
		catch (Exception ex)
		{
			logger?.LogError(ex, "Failed to send data over connection: {Message}", ex.Message);
		}
		finally
		{
			bufferMutex.Release();
		}
	}

	// Must be called while holding the mutex lock
	private async Task SendBuffer(CancellationToken cancellationToken)
	{
		if (sendBuffer.Count > 0 && !isClosed)
		{
			await baseConnection.SendMessage(sendBuffer.ToArray(), cancellationToken).ConfigureAwait(false);
			sendBuffer.Clear();
			stopwatch.Reset();
		}
	}

	public void Close()
	{
		sendTimer.Change(Timeout.Infinite, Timeout.Infinite);
		isClosed = true;
		baseConnection.Close();
	}

	#region Passed-through members

	public string? Address => baseConnection.Address;

	public bool BypassLimits => baseConnection.BypassLimits;

	public Task<int> Read(Memory<byte> buffer, CancellationToken cancellationToken) =>
		baseConnection.Read(buffer, cancellationToken);

	public Task SendHandshake(ReadOnlyMemory<byte> bytes, CancellationToken cancellationToken) =>
		baseConnection.SendHandshake(bytes, cancellationToken);

	#endregion Passed-through members
}
