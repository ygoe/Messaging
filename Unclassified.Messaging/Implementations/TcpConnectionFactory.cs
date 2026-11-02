using System.Diagnostics;
using System.Net.Sockets;
using Unclassified.Messaging.Abstractions;

namespace Unclassified.Messaging.Implementations;

/// <summary>
/// Creates TCP connections for a client to a server.
/// </summary>
[DebuggerDisplay($"TCP factory: {{{nameof(Target)}}}")]
public class TcpConnectionFactory : IConnectionFactory
{
	/// <summary>
	/// Creates a TCP client connection and connects to the server.
	/// </summary>
	/// <param name="host">The address of the server to connect to.</param>
	/// <param name="port">The TCP port of the server to connect to.</param>
	public TcpConnectionFactory(string host, int port)
	{
		Host = host;
		Port = port;
	}

	/// <summary>
	/// Gets the address of the server to connect to.
	/// </summary>
	public string Host { get; }

	/// <summary>
	/// Gets the TCP port of the server to connect to.
	/// </summary>
	public int Port { get; }

	/// <inheritdoc/>
	public string Target => TcpConnection.FormatSocketAddress(Host, Port);

	/// <summary>
	/// Gets or sets the time to wait for a connection to be established.
	/// </summary>
	public TimeSpan ConnectTimeout { get; set; } = TimeSpan.FromSeconds(30);

	/// <inheritdoc/>
	public async Task<IConnection> CreateConnection(CancellationToken cancellationToken)
	{
		// TODO: Here would be a place to set a local (outgoing) IP address (and port?)
		var client = new TcpClient();

		using (var timeoutCts = new CancellationTokenSource(ConnectTimeout))
		using (var anyCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token))
		{
			try
			{
				await client.ConnectAsync(Host, Port, anyCts.Token).ConfigureAwait(false);
			}
			catch (OperationCanceledException)
			when (timeoutCts.IsCancellationRequested)
			{
				throw new SocketException((int)SocketError.TimedOut);
			}
			catch (SocketException ex)
			{
				// Make stack trace shorter, we know where it came from
				throw new SocketException(ex.ErrorCode, ex.Message);
			}
		}

		return new TcpConnection(client.GetStream());
	}
}
