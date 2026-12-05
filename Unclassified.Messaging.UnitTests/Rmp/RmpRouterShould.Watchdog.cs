using System.Text.Json.Nodes;
using Unclassified.Messaging.Rmp;
using static Unclassified.Messaging.UnitTests.TestSupport.LoopbackTcp;

namespace Unclassified.Messaging.UnitTests.Rmp;

public sealed partial class RmpRouterShould
{
	/// <summary>
	/// Checks that the router reports a watchdog error and closes the connection of a client that
	/// sends nothing within the watchdog interval it has set.
	/// </summary>
	/// <remarks>
	/// The client sends over a raw connection, which stays silent after the watchdog request,
	/// unlike <see cref="RmpClient"/>.
	/// </remarks>
	[TestMethod]
	public async Task CloseConnectionThatStaysSilentForWatchdogInterval()
	{
		await using var router = new RmpRouter();
		int port = StartLoopbackServer(router);
		using var connection = await RawRmpConnection.Connect(port, TestContext.CancellationToken);
		using var receiveCts = CancellationTokenSource.CreateLinkedTokenSource(
			TestContext.CancellationToken);
		receiveCts.CancelAfter(TestTiming.WaitLimit);
		var request = new JsonObject
		{
			["id"] = 1,
			["action"] = RmpMessage.Actions.Watchdog,
			["interval"] = 1
		};

		await connection.Send(request, TestContext.CancellationToken);
		var errors = new List<string?>();
		while (await connection.Receive(receiveCts.Token) is JsonObject message)
		{
			if (message["error"] != null)
				errors.Add((string?)message["error"]);
		}

		Assert.AreSequenceEqual(["watchdog"], errors);
	}
}
