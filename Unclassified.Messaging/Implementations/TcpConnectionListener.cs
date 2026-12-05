using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Unclassified.Messaging.Abstractions;

namespace Unclassified.Messaging.Implementations;

/// <summary>
/// Implements a TCP connection listener waiting for incoming client connections.
/// </summary>
[DebuggerDisplay($"TCP listener: {{{nameof(LocalAddress)}}}")]
public class TcpConnectionListener : IConnectionListener
{
	private readonly string ipAddress;
	private readonly int port;
	private readonly bool ipV6DualMode;
	private TcpListener? tcpListener;

	/// <summary>
	/// Creates and starts a TCP server.
	/// </summary>
	/// <param name="ipAddress">The address to listen on.</param>
	/// <param name="port">The TCP port to listen on.</param>
	/// <param name="ipV6DualMode">Activate dual mode for IPv6 listen addresses.</param>
	public TcpConnectionListener(string ipAddress, int port, bool ipV6DualMode = true)
	{
		this.ipAddress = ipAddress;
		this.port = port;
		this.ipV6DualMode = ipV6DualMode;
	}

	/// <inheritdoc/>
	public string LocalAddress => TcpConnection.FormatSocketAddress(ipAddress, Port);

	/// <summary>
	/// Gets the TCP port to listen on. While the listener is started, this is the port that it is
	/// bound to, which the system assigns if the port 0 was specified.
	/// </summary>
	public int Port => (tcpListener?.LocalEndpoint as IPEndPoint)?.Port ?? port;

	/// <inheritdoc/>
	public void Start()
	{
		var address = IPAddress.Parse(ipAddress);
		tcpListener = new TcpListener(address, port);
		if (ipV6DualMode && address.AddressFamily == AddressFamily.InterNetworkV6)
			tcpListener.Server.DualMode = true;
		tcpListener.Start();
	}

	/// <inheritdoc/>
	public async Task<IConnection> AcceptConnection(CancellationToken cancellationToken)
	{
		if (tcpListener == null)
			throw new InvalidOperationException("Listener not started.");

		var tcpClient = await tcpListener.AcceptTcpClientAsync(cancellationToken).ConfigureAwait(false);
		var connection = new TcpConnection(tcpClient.GetStream());
		return connection;
	}

	/// <inheritdoc/>
	public void Stop()
	{
		if (tcpListener == null)
			throw new InvalidOperationException("Listener not started.");

		tcpListener.Stop();
	}
}
