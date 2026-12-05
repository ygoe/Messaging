using Unclassified.Messaging.Rmp;

namespace Unclassified.Messaging.UnitTests.Rmp;

/// <summary>
/// Tests how the client ends its requests when its connection to the router ends.
/// </summary>
[TestClass]
public sealed class RmpClientShould
{
	private readonly TestContext testContext;

	public RmpClientShould(TestContext testContext)
	{
		this.testContext = testContext;
	}

	/// <remarks>
	/// The router only answers a confirmed post when every observer has answered or the timeout has
	/// elapsed. Once the client is gone, that answer can no longer arrive, so the wait must end with
	/// the connection.
	/// </remarks>
	[TestMethod]
	public async Task FailPendingConfirmedPostWhenDisposed()
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();
		var handlerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
		await client.Observe(
			"test.1",
			handler: async _ =>
			{
				handlerEntered.TrySetResult();
				await Task.Delay(Timeout.Infinite, testContext.CancellationTokenSource.Token);
				return null;
			},
			cancellationToken: testContext.CancellationTokenSource.Token);
		var post = client.Post(
			"test.1",
			data: 1,
			self: true,
			single: true,
			confirm: true,
			timeout: TimeSpan.FromSeconds(30),
			cancellationToken: testContext.CancellationTokenSource.Token);
		await handlerEntered.Task.WaitAsync(TimeSpan.FromSeconds(10), testContext.CancellationTokenSource.Token);

		await client.DisposeAsync();

		await Assert.ThrowsExactlyAsync<InvalidOperationException>(
			() => post.WaitAsync(TimeSpan.FromSeconds(5), testContext.CancellationTokenSource.Token));
	}
}
