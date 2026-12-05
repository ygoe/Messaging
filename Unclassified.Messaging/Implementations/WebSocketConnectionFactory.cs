using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using Unclassified.Messaging.Abstractions;

namespace Unclassified.Messaging.Implementations;

/// <summary>
/// Creates web socket connections for a client to a server.
/// </summary>
[DebuggerDisplay($"WebSocket factory: {{{nameof(Target)}}}")]
public class WebSocketConnectionFactory : IConnectionFactory
{
	private readonly string uri;

	/// <summary>
	/// Creates a WebSocket client connection and connects to the server.
	/// </summary>
	/// <param name="uri">The URI of the server to connect to.</param>
	public WebSocketConnectionFactory(string uri)
	{
		this.uri = uri;
	}

	/// <summary>
	/// Gets the URI of the server to connect to.
	/// </summary>
	public string Uri => uri;

	/// <inheritdoc/>
	public string Target => uri;

	/// <summary>
	/// Gets or sets the time to wait for a connection to be established.
	/// </summary>
	public TimeSpan ConnectTimeout { get; set; } = TimeSpan.FromSeconds(30);

	/// <summary>
	/// Gets or sets the cookies to send with the connection request, e.g. a session cookie from a
	/// preceding login.
	/// </summary>
	public CookieContainer? Cookies { get; set; }

	/// <inheritdoc/>
	public async Task<IConnection> CreateConnection(CancellationToken cancellationToken)
	{
		var webSocket = new ClientWebSocket();
		webSocket.Options.AddSubProtocol("rmp");
		webSocket.Options.Cookies = Cookies;

		using (var timeoutCts = new CancellationTokenSource(ConnectTimeout))
		using (var anyCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token))
		{
			try
			{
				await webSocket.ConnectAsync(new Uri(uri), anyCts.Token).ConfigureAwait(false);
			}
			catch (WebSocketException ex)
			when (ex.InnerException is HttpRequestException &&
				ex.InnerException.InnerException is OperationCanceledException &&
				timeoutCts.IsCancellationRequested)
			{
				throw new SocketException((int)SocketError.TimedOut);
			}
			catch (OperationCanceledException)
			when (timeoutCts.IsCancellationRequested)
			{
				throw new SocketException((int)SocketError.TimedOut);
			}
		}

		return new WebSocketConnection(webSocket, uri);
	}
}
