using System.Collections.Concurrent;
using System.Security.Principal;
using System.Text.Json.Nodes;
using Unclassified.Messaging.Infrastructure;
using Unclassified.Messaging.Rmp;
using static Unclassified.Messaging.UnitTests.TestSupport.LoopbackTcp;
using static Unclassified.Messaging.UnitTests.TestSupport.TestTiming;

namespace Unclassified.Messaging.UnitTests.Rmp;

public sealed partial class RmpRouterShould
{
	/// <summary>
	/// Checks that a post for a single observer goes to the observer with the highest priority,
	/// and among those to the one that observed last.
	/// </summary>
	/// <remarks>
	/// The clients A, B and C observe the topic in this order, one request after the other, so that
	/// their observations have distinct times.
	/// </remarks>
	[TestMethod]
	[DataRow(1, 2, 2, "C")]
	[DataRow(3, 2, 2, "A")]
	[DataRow(0, 0, 0, "C")]
	[DataRow(1, 2, 1, "B")]
	public async Task DispatchSinglePostToObserverWithHighestPriorityAndLatestTime(
		int priorityA,
		int priorityB,
		int priorityC,
		string expectedName)
	{
		await using var router = new RmpRouter();
		int port = StartLoopbackServer(router);
		await using var clientA = await ConnectTcpClient(port);
		await using var clientB = await ConnectTcpClient(port);
		await using var clientC = await ConnectTcpClient(port);
		await ObserveWithName(clientA, "A", priorityA);
		await ObserveWithName(clientB, "B", priorityB);
		await ObserveWithName(clientC, "C", priorityC);

		var response = await router.Post(
			"test.1",
			single: true,
			confirm: true,
			timeout: TimeSpan.FromSeconds(5),
			cancellationToken: TestContext.CancellationToken);

		Assert.AreEqual(expectedName, FormatResultNames(response));
	}

	/// <summary>
	/// Checks that a post to a user goes only to the observers of that user name.
	/// </summary>
	/// <remarks>
	/// The internal client has the user name "router", the TCP client has none.
	/// </remarks>
	[TestMethod]
	[DataRow("router", "internal")]
	[DataRow("nobody", "")]
	public async Task DispatchPostOnlyToObserversOfUser(string user, string expectedNames)
	{
		await using var router = new RmpRouter();
		int port = StartLoopbackServer(router);
		await using var tcpClient = await ConnectTcpClient(port);
		await ObserveWithName(router.GetClient(), "internal");
		await ObserveWithName(tcpClient, "tcp");

		var response = await router.Post(
			"test.1",
			user: user,
			confirm: true,
			timeout: TimeSpan.FromSeconds(5),
			cancellationToken: TestContext.CancellationToken);

		Assert.AreEqual(expectedNames, FormatResultNames(response));
	}

	/// <summary>
	/// Checks that the user name of the sender is forwarded to the observer, unless the post is
	/// anonymous.
	/// </summary>
	[TestMethod]
	[DataRow(false, "alice")]
	[DataRow(true, null)]
	public async Task ForwardSenderUserNameUnlessAnonymous(bool isAnonymous, string? expectedUser)
	{
		await using var router = new RmpRouter();
		int port = StartLoopbackServer(router);
		await using var client = await ConnectLoopbackClient(
			new UserRecordingClient(),
			port,
			TestContext.CancellationToken);
		await client.Observe("test.1", cancellationToken: TestContext.CancellationToken);

		await router.Post(
			"test.1",
			anonymous: isAnonymous,
			confirm: true,
			timeout: TimeSpan.FromSeconds(5),
			identity: new GenericIdentity("alice"),
			cancellationToken: TestContext.CancellationToken);

		Assert.AreSequenceEqual([expectedUser], client.ReceivedUsers);
	}

	/// <summary>
	/// Checks that a post reaches its sender as an observer only if it requests so.
	/// </summary>
	[TestMethod]
	[DataRow(false, 0)]
	[DataRow(true, 1)]
	public async Task DispatchPostToSenderOnlyWithSelf(bool isSelf, int expectedCount)
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();
		await ObserveWithName(client, "self");

		var response = await client.Post(
			"test.1",
			self: isSelf,
			confirm: true,
			timeout: TimeSpan.FromSeconds(5),
			cancellationToken: TestContext.CancellationToken);

		Assert.HasCount(expectedCount, response.Data!.AsArray());
	}

	/// <summary>
	/// Checks that an unobserved topic no longer reaches the client.
	/// </summary>
	[TestMethod]
	public async Task DispatchNoPostAfterUnobserve()
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();
		await ObserveWithName(client, "self");

		await client.Unobserve("test.1", TestContext.CancellationToken);
		var response = await PostConfirmed(client, "test.1");

		Assert.IsEmpty(response.Data!.AsArray());
	}

	/// <summary>
	/// Checks that an observer that requires an authorization receives only the posts of senders
	/// that have it.
	/// </summary>
	[TestMethod]
	[DataRow("boss", 1)]
	[DataRow("other", 0)]
	[DataRow(null, 0)]
	public async Task DispatchPostToAuthObserverOnlyWithAuthorization(
		string? senderName,
		int expectedCount)
	{
		await using var router = new AuthorizingRouter();
		var client = router.GetClient();
		await client.Observe(
			"test.1",
			auth: "admin",
			handler: CreateNamedHandler("admin"),
			cancellationToken: TestContext.CancellationToken);

		var response = await router.Post(
			"test.1",
			confirm: true,
			timeout: TimeSpan.FromSeconds(5),
			identity: senderName != null ? new GenericIdentity(senderName) : null,
			cancellationToken: TestContext.CancellationToken);

		Assert.HasCount(expectedCount, response!.Data!.AsArray());
	}

	/// <summary>
	/// Checks that a client that may not observe a topic receives none of its posts.
	/// </summary>
	[TestMethod]
	public async Task DispatchNoPostToObserverWithoutPermission()
	{
		await using var router = new AuthorizingRouter();
		int port = StartLoopbackServer(router);
		await using var client = await ConnectTcpClient(port);
		var receivedTopics = new ConcurrentQueue<string?>();
		client.PostHandler = context =>
		{
			receivedTopics.Enqueue(context.PostItem.Topic);
			return Task.FromResult<JsonNode?>(null);
		};
		await client.Observe("secret.1", cancellationToken: TestContext.CancellationToken);

		var response = await router.Post(
			"secret.1",
			confirm: true,
			timeout: TimeSpan.FromSeconds(5),
			cancellationToken: TestContext.CancellationToken);

		Assert.IsEmpty(response!.Data!.AsArray());
		Assert.IsEmpty(receivedTopics);
	}

	/// <summary>
	/// Checks that the confirmation of a post has an error entry for an observer that has not
	/// answered in time, and keeps the results of the other observers.
	/// </summary>
	[TestMethod]
	public async Task ReportTimeoutForObserverThatAnswersLate()
	{
		await using var router = new RmpRouter();
		int port = StartLoopbackServer(router);
		await using var tcpClient = await ConnectTcpClient(port);
		await ObserveWithName(router.GetClient(), "fast");
		await tcpClient.Observe(
			"test.1",
			handler: async context =>
			{
				await Task.Delay(WaitLimit, context.CancellationToken);
				return "late";
			},
			cancellationToken: TestContext.CancellationToken);

		var response = await router.Post(
			"test.1",
			confirm: true,
			timeout: TimeSpan.FromSeconds(1),
			cancellationToken: TestContext.CancellationToken);

		var outcomes = response!.Data!.AsArray()
			.Select(result => (string?)result!["data"] ?? (string?)result!["error"])
			.Order();
		Assert.AreSequenceEqual(["fast", "timeout"], outcomes);
	}

	/// <summary>
	/// Checks that an observer that has not answered a confirmed post in time is told to abort.
	/// </summary>
	[TestMethod]
	public async Task AbortObserverThatAnswersLate()
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();
		var aborted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
		await client.Observe(
			"test.1",
			handler: async context =>
			{
				try
				{
					await Task.Delay(WaitLimit, context.CancellationToken);
				}
				catch (OperationCanceledException)
				{
					aborted.TrySetResult();
					throw;
				}
				return null;
			},
			cancellationToken: TestContext.CancellationToken);

		await router.Post(
			"test.1",
			confirm: true,
			timeout: TimeSpan.FromSeconds(1),
			cancellationToken: TestContext.CancellationToken);

		await aborted.Task.WaitAsync(WaitLimit, TestContext.CancellationToken);
	}

	/// <summary>
	/// Checks that an observer that has not answered a confirmed post in time is told to abort,
	/// also when the caller of the post has stopped waiting before.
	/// </summary>
	[TestMethod]
	public async Task AbortObserverThatAnswersLateAfterWaitIsCancelled()
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();
		var handlerEntered = new TaskCompletionSource(
			TaskCreationOptions.RunContinuationsAsynchronously);
		var aborted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
		await client.Observe(
			"test.1",
			handler: async context =>
			{
				handlerEntered.TrySetResult();
				try
				{
					await Task.Delay(WaitLimit, context.CancellationToken);
				}
				catch (OperationCanceledException)
				{
					aborted.TrySetResult();
					throw;
				}
				return null;
			},
			cancellationToken: TestContext.CancellationToken);
		using var postCts = CancellationTokenSource.CreateLinkedTokenSource(
			TestContext.CancellationToken);
		var post = router.Post(
			"test.1",
			confirm: true,
			timeout: TimeSpan.FromSeconds(1),
			cancellationToken: postCts.Token);
		await handlerEntered.Task.WaitAsync(WaitLimit, TestContext.CancellationToken);

		postCts.Cancel();
		await Task.WhenAny(post).WaitAsync(WaitLimit, TestContext.CancellationToken);

		await aborted.Task.WaitAsync(WaitLimit, TestContext.CancellationToken);
	}

	/// <summary>
	/// Checks that a confirmed post whose abort token is cancelled before it starts ignores the
	/// abort and is dispatched and confirmed as usual.
	/// </summary>
	[TestMethod]
	public async Task IgnoreAbortOfConfirmedPostBeforeItStarts()
	{
		await using var router = new RmpRouter();
		await ObserveWithName(router.GetClient(), "observer");
		using var abortCts = new CancellationTokenSource();
		abortCts.Cancel();

		var response = await router.Post(
			"test.1",
			confirm: true,
			timeout: TimeSpan.FromSeconds(5),
			abortCancellationToken: abortCts.Token,
			cancellationToken: TestContext.CancellationToken);

		Assert.AreEqual("observer", FormatResultNames(response));
	}

	/// <summary>
	/// Checks that the progress that an observer reports reaches the progress handler of a post,
	/// with the instance of the observer.
	/// </summary>
	[TestMethod]
	public async Task ForwardObserverProgressToPostProgress()
	{
		await using var router = new RmpRouter();
		var client = router.GetClient();
		var progress = new FirstReportProgress<RmpMessage>();
		await client.Observe(
			"test.1",
			handler: async context =>
			{
				context.Progress.Report(50);
				// The post must not end before the progress has arrived
				await progress.Reported.WaitAsync(WaitLimit, TestContext.CancellationToken);
				return null;
			},
			cancellationToken: TestContext.CancellationToken);

		await router.Post(
			"test.1",
			confirm: true,
			timeout: TimeSpan.FromSeconds(30),
			progress: progress,
			cancellationToken: TestContext.CancellationToken);

		var message = await progress.Reported.WaitAsync(WaitLimit, TestContext.CancellationToken);
		Assert.AreEqual(50, message.Data!.GetValue<int>());
		Assert.AreEqual(1, message.Instance);
	}

	private Task<RmpClient> ConnectTcpClient(int port) =>
		ConnectLoopbackClient(new RmpClient(), port, TestContext.CancellationToken);

	/// <summary>
	/// Observes the topic "test.1" with a handler that answers with the name.
	/// </summary>
	private async Task ObserveWithName(RmpClient client, string name, int priority = 0)
	{
		await client.Observe(
			"test.1",
			priority: priority,
			handler: CreateNamedHandler(name),
			cancellationToken: TestContext.CancellationToken);
	}

	/// <summary>
	/// A router that lets only senders with the user name "boss" post to observers that require
	/// the authorization "admin", lets no client observe the topics "secret.*" or post to the
	/// topics "readonly.*", and does not ask these hooks for its internal client.
	/// </summary>
	internal sealed class AuthorizingRouter : RmpRouter
	{
		protected override bool HasClientAuthorization(
			ClientContext clientContext,
			IIdentity? identity,
			string auth) =>
			auth == "admin" && identity?.Name == "boss";

		protected override bool CanClientObserveTopic(ClientContext clientContext, string topic) =>
			!topic.StartsWith("secret.", StringComparison.Ordinal);

		protected override bool CanClientPostToTopic(ClientContext clientContext, string topic) =>
			!topic.StartsWith("readonly.", StringComparison.Ordinal);
	}

	/// <summary>
	/// A client that records the user name of each post that it receives.
	/// </summary>
	private sealed class UserRecordingClient : RmpClient
	{
		public ConcurrentQueue<string?> ReceivedUsers { get; } = new();

		protected override Task<RmpMessage?> HandlePost(RmpMessage request, ClientContext clientContext)
		{
			ReceivedUsers.Enqueue(request.User);
			return base.HandlePost(request, clientContext);
		}
	}
}
