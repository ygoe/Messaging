using System.Diagnostics;
using System.Net.WebSockets;
using Unclassified.Messaging.Abstractions;

namespace Unclassified.Messaging.Implementations;

/// <summary>
/// Implements a connection using web sockets.
/// </summary>
[DebuggerDisplay($"WebSocket: {{{nameof(Address)}}}")]
public class WebSocketConnection : IConnection
{
	private readonly WebSocket webSocket;
	private readonly SemaphoreSlim sendMutex = new(1, 1);

	/// <summary>
	/// Initializes a new instance of the <see cref="WebSocketConnection"/> class.
	/// </summary>
	/// <param name="webSocket">The web socket.</param>
	/// <param name="ipAddress">The remote IP address.</param>
	public WebSocketConnection(WebSocket webSocket, string? ipAddress)
	{
		this.webSocket = webSocket;
		Address = ipAddress;
	}

	/// <inheritdoc/>
	public string? Address { get; }

	/// <inheritdoc/>
	public bool BypassLimits => false;

	/// <inheritdoc/>
	public void Close()
	{
		if (webSocket.State != WebSocketState.Closed &&
			webSocket.State != WebSocketState.CloseSent &&
			webSocket.State != WebSocketState.Aborted)
		{
			webSocket.CloseAsync(WebSocketCloseStatus.NormalClosure, null, CancellationToken.None);
		}
	}

	/// <inheritdoc/>
	public async Task SendHandshake(ReadOnlyMemory<byte> bytes, CancellationToken cancellationToken)
	{
		await sendMutex.WaitAsync(cancellationToken).ConfigureAwait(false);
		try
		{
			await webSocket.SendAsync(bytes, WebSocketMessageType.Binary, true, cancellationToken).ConfigureAwait(false);
		}
		finally
		{
			sendMutex.Release();
		}
	}

	/// <inheritdoc/>
	public async Task SendMessage(ReadOnlyMemory<byte> bytes, CancellationToken cancellationToken)
	{
		await sendMutex.WaitAsync(cancellationToken).ConfigureAwait(false);
		try
		{
			// Sending binary messages is usually okay, no need to bother with the text type. On the
			// wire, both are the same anyway. The only difference is that web browsers will provide
			// received text messages as string and binary messages as byte array. But it can be
			// easily decoded with UTF-8 again. We always receive data as bytes here, so it doesn't
			// matter what type the remote sender uses.
			await webSocket.SendAsync(bytes, WebSocketMessageType.Binary, true, cancellationToken).ConfigureAwait(false);
		}
		finally
		{
			sendMutex.Release();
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
		var result = await webSocket.ReceiveAsync(buffer, cancellationToken).ConfigureAwait(false);
		return result.Count;
		// NOTE: We ignore the EndOfMessage flag because we'll separate JSON objects in the byte
		// stream anyway. But assuming that WebSocket protocol implementations require one object
		// per message, they must be sent separately and with the end-of-message flag set.
	}
}
