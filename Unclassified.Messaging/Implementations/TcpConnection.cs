using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Unclassified.Messaging.Abstractions;

namespace Unclassified.Messaging.Implementations;

/// <summary>
/// Implements a connection using TCP/IP sockets.
/// </summary>
[DebuggerDisplay($"TCP: {{{nameof(Address)}}}")]
public class TcpConnection : IConnection
{
	private readonly NetworkStream stream;
	private readonly SemaphoreSlim sendMutex = new(1, 1);

	/// <summary>
	/// Initializes a new instance of the <see cref="TcpConnection"/> class.
	/// </summary>
	/// <param name="stream">The stream of a <see cref="TcpClient"/> instance.</param>
	/// <remarks>
	/// This constructor should normally be used through the <see cref="TcpConnectionFactory"/> or
	/// <see cref="TcpConnectionListener"/> classes.
	/// </remarks>
	internal TcpConnection(NetworkStream stream)
	{
		this.stream = stream;
		if (stream.Socket.RemoteEndPoint is IPEndPoint ipEndPoint)
			Address = ipEndPoint.Address.ToString();
		else
			Address = stream.Socket.RemoteEndPoint?.ToString();
	}

	/// <inheritdoc/>
	public string? Address { get; }

	/// <inheritdoc/>
	public bool BypassLimits => false;

	/// <inheritdoc/>
	public void Close()
	{
		stream.Close();
	}

	/// <inheritdoc/>
	public async Task SendHandshake(ReadOnlyMemory<byte> bytes, CancellationToken cancellationToken)
	{
		await sendMutex.WaitAsync(cancellationToken).ConfigureAwait(false);
		try
		{
			await stream.WriteAsync(bytes, cancellationToken).ConfigureAwait(false);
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
			await stream.WriteAsync(bytes, cancellationToken).ConfigureAwait(false);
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
		return await stream.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
	}

	/// <summary>
	/// Formats an IPv4 or IPv6 socket address to a string.
	/// </summary>
	public static string FormatSocketAddress(string hostname, int port)
	{
		if (hostname.Contains(':'))
		{
			// IPv6 address, contains ":", separate the port specification
			return $"[{hostname}]:{port}";
		}
		return $"{hostname}:{port}";
	}
}
