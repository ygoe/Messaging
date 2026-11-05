using Unclassified.Messaging.Infrastructure;
using Unclassified.Messaging.Rmp;

namespace Unclassified.Messaging.UnitTests.Rmp;

/// <summary>
/// Tests how the router treats posts that run during its disposal, and the connection of its
/// internal client.
/// </summary>
[TestClass]
public sealed class RmpRouterShould
{
	private readonly TestContext testContext;

	public RmpRouterShould(TestContext testContext)
	{
		this.testContext = testContext;
	}

	[TestMethod]
	public async Task ReturnNoTopicBufferOnceDisposed()
	{
		var router = new TopicBufferReadingRouter();

		await router.DisposeAsync();

		Assert.IsNull(router.GetTopicBuffer("test.1"));
	}

	[TestMethod]
	public async Task AcceptPostOnceDisposedWithoutKeepingIt()
	{
		var router = new TopicBufferReadingRouter();
		await router.DisposeAsync();

		await router.Post(
			"test.1",
			data: 1,
			abortCancellationToken: testContext.CancellationTokenSource.Token);

		Assert.IsFalse(router.HasTopicBuffer("test.1"));
	}

	[TestMethod]
	public async Task DisposeEveryTopicBufferWhileAPostAsksForANewOne()
	{
		const int topicCount = 20;
		var router = new PostingOnDisposeRouter();
		for (int i = 0; i < topicCount; i++)
		{
			await router.Post(
				$"test.{i}",
				abortCancellationToken: testContext.CancellationTokenSource.Token);
		}

		await router.DisposeAsync();

		Assert.AreEqual(topicCount, router.DisposedCount);
	}

	// Many handshakes at once load the thread pool, so that a handshake message can arrive before the
	// other thread of that side waits for it. The test takes the thread pool for itself, and its
	// timeout lies below the handshake timeout of 15 s.
	[TestMethod, DoNotParallelize]
	public async Task ConnectInternalClientWhenThreadPoolIsBusy()
	{
		var connectLoops = Enumerable.Range(0, 64)
			.Select(_ => Task.Run(
				() => ConnectInternalClients(20),
				testContext.CancellationTokenSource.Token))
			.ToArray();

		await Task.WhenAll(connectLoops);

		Assert.IsTrue(connectLoops.All(loop => loop.IsCompletedSuccessfully));
	}

	private async Task ConnectInternalClients(int count)
	{
		for (int i = 0; i < count; i++)
		{
			await using var router = new RmpRouter();
			await router.GetClient().Connected
				.WaitAsync(TimeSpan.FromSeconds(10), testContext.CancellationTokenSource.Token);
		}
	}

	/// <summary>
	/// A router that gives a test access to its topic buffers.
	/// </summary>
	private sealed class TopicBufferReadingRouter : RmpRouter
	{
		public ITopicBuffer? GetTopicBuffer(string topic) =>
			GetOrCreateTopicBuffer(topic, weak: false);

		public bool HasTopicBuffer(string topic)
		{
			lock (topicBuffers)
			{
				return topicBuffers.ContainsKey(topic);
			}
		}
	}

	/// <summary>
	/// A router whose topic buffers post to a new topic when they are disposed, like a post that
	/// waited for the router's lock and continues during its disposal.
	/// </summary>
	private sealed class PostingOnDisposeRouter : RmpRouter
	{
		private int disposedCount;

		public int DisposedCount => disposedCount;

		public void OnBufferDisposed(string topic)
		{
			Interlocked.Increment(ref disposedCount);
			Post($"late.{topic}").GetAwaiter().GetResult();
		}

		protected override ITopicBuffer? CreateTopicBuffer(string topic, bool weak = false) =>
			weak ? null : new PostingOnDisposeBuffer(this, topic);
	}

	private sealed class PostingOnDisposeBuffer(PostingOnDisposeRouter router, string topic)
		: ITopicBuffer
	{
		public string Topic => topic;

		public void Add(PostItem postItem, ClientContext? clientContext)
		{
		}

		public IEnumerable<PostItem> GetItems(
			DateTime? startTime,
			DateTime? endTime,
			int startCount,
			int endCount,
			ClientContext? clientContext) =>
			[];

		public void Dispose() => router.OnBufferDisposed(topic);
	}
}
