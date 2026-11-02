using Unclassified.Messaging.Abstractions;
using Unclassified.Messaging.Rmp.Util;

namespace Unclassified.Messaging.Rmp.Internal;

/// <summary>
/// Implements a loop connection.
/// </summary>
public class LoopbackConnection : IConnection
{
	#region Private data

	/// <summary>
	/// Protects the <see cref="dataFreeEvent"/> event from multiple concurrent waiting threads.
	/// </summary>
	private readonly SemaphoreSlim sendMutex = new(1, 1);

	/// <summary>
	/// Signals when data is available to be received. Reset after all data has been received.
	/// </summary>
	private readonly AsyncAutoResetEventSingle dataAvailableEvent = new();

	/// <summary>
	/// Signals when all data has been received and new data can be sent. Reset after data has been
	/// sent.
	/// </summary>
	private readonly AsyncAutoResetEventSingle dataFreeEvent = new(true);

	/// <summary>
	/// Cancels when the connection is closed.
	/// </summary>
	private readonly CancellationTokenSource closeCts = new();

	/// <summary>
	/// The data that has been sent. It must be received first before new data can be sent.
	/// </summary>
	private ReadOnlyMemory<byte>? data;

	#endregion Private data

	#region Constructors

	/// <summary>
	/// Initializes a new instance of the <see cref="LoopbackConnection"/> class.
	/// </summary>
	/// <remarks>
	/// This constructor should normally be used through the <see cref="LoopbackConnectionFactory"/>
	/// class.
	/// </remarks>
	internal LoopbackConnection()
	{
		// This is the client, it is connected to the router
		Address = "loop-router";
		OtherEnd = new(this);
	}

	private LoopbackConnection(LoopbackConnection otherEnd)
	{
		// This is the router, it is connected to the client
		Address = "loop-client";
		OtherEnd = otherEnd;
	}

	#endregion Constructors

	/// <summary>
	/// Gets the other end of the loop connection.
	/// </summary>
	public LoopbackConnection OtherEnd { get; private init; }

	/// <inheritdoc/>
	public string? Address { get; }

	/// <inheritdoc/>
	public bool BypassLimits => true;

	/// <inheritdoc/>
	public void Close()
	{
		closeCts.Cancel();
		OtherEnd.closeCts.Cancel();
	}

	/// <inheritdoc/>
	public Task SendHandshake(ReadOnlyMemory<byte> bytes, CancellationToken cancellationToken) =>
		Send(bytes, cancellationToken);

	/// <inheritdoc/>
	public Task SendMessage(ReadOnlyMemory<byte> bytes, CancellationToken cancellationToken) =>
		Send(bytes, cancellationToken);

	private async Task Send(ReadOnlyMemory<byte> bytes, CancellationToken cancellationToken)
	{
		using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, closeCts.Token);
		try
		{
			await sendMutex.WaitAsync(cts.Token).ConfigureAwait(false);
			try
			{
				await dataFreeEvent.WaitAsync(cts.Token).ConfigureAwait(false);
				OtherEnd.data = bytes;
				OtherEnd.dataAvailableEvent.Set();
			}
			finally
			{
				sendMutex.Release();
			}
		}
		catch (OperationCanceledException) when (closeCts.IsCancellationRequested)
		{
			throw new InvalidOperationException("The connection has been closed.");
		}
	}

	/// <inheritdoc/>
	public Task Flush(CancellationToken cancellationToken)
	{
		return Task.CompletedTask;
	}

	/// <inheritdoc/>
	public async Task<int> Read(Memory<byte> buffer, CancellationToken cancellationToken)
	{
		using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, closeCts.Token);
		try
		{
			await dataAvailableEvent.WaitAsync(cts.Token).ConfigureAwait(false);
			if (data == null)
				throw new Exception("Invalid state reached.");
			if (buffer.Length >= data.Value.Length)
			{
				// Destination buffer can hold all available data
				data.Value.CopyTo(buffer);
				int length = data.Value.Length;
				data = null;
				OtherEnd.dataFreeEvent.Set();
				return length;
			}
			else
			{
				// Only read a part of the available data, keep the rest for later
				data.Value[..buffer.Length].CopyTo(buffer);
				data = data.Value[buffer.Length..];
				dataAvailableEvent.Set();
				return buffer.Length;
			}
		}
		catch (OperationCanceledException) when (closeCts.IsCancellationRequested)
		{
			return 0;
		}
	}
}
