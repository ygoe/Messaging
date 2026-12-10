using System.Net;
using Unclassified.Messaging.Rmp;

namespace Unclassified.Messaging.UnitTests.TestSupport;

/// <summary>
/// Connects RMP clients to a router over TCP on the loopback interface.
/// </summary>
/// <remarks>
/// A test needs this where the in-process client of <see cref="RmpRouter.GetClient"/> does not
/// suffice: for a reconnect, for more than one client, or for the hooks that the router does not
/// ask for its in-process client.
/// </remarks>
internal static class LoopbackTcp
{
	/// <summary>
	/// Starts the TCP server of the router on a free port.
	/// </summary>
	/// <returns>The port of the server.</returns>
	public static int StartLoopbackServer(RmpRouter router) =>
		router.StartServer(IPAddress.Loopback.ToString(), 0);

	/// <summary>
	/// Connects a client to the server on the port and waits until its handshake is complete.
	/// </summary>
	/// <returns>The connected <paramref name="client"/>.</returns>
	public static async Task<TClient> ConnectLoopbackClient<TClient>(
		TClient client,
		int port,
		CancellationToken cancellationToken)
		where TClient : RmpClient
	{
		client.ConnectTcp(IPAddress.Loopback.ToString(), port);
		await client.ConnectedTask.WaitAsync(TestTiming.WaitLimit, cancellationToken);
		return client;
	}
}
