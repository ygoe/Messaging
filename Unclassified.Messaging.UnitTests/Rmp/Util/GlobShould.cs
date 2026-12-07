using Unclassified.Messaging.Rmp.Util;

namespace Unclassified.Messaging.UnitTests.Rmp.Util;

/// <summary>
/// Tests which topics a glob pattern matches, and which patterns are fixed topics.
/// </summary>
[TestClass]
public sealed class GlobShould
{
	public TestContext TestContext { get; set; }

	/// <summary>
	/// Checks that a pattern without wildcards or alternatives is a fixed topic.
	/// </summary>
	[TestMethod]
	[DataRow("test.1", true)]
	[DataRow("test.]", true)]
	[DataRow("test.*", false)]
	[DataRow("test.?", false)]
	[DataRow("test.[1]", false)]
	[DataRow("test.{a}", false)]
	public void DetectFixedPattern(string pattern, bool expected)
	{
		var glob = new Glob(pattern);

		Assert.AreEqual(expected, glob.IsFixed);
	}

	/// <summary>
	/// Checks whether a pattern matches a whole topic.
	/// </summary>
	[TestMethod]
	[DataRow("test.1", "test.1", true)]
	[DataRow("test.1", "test.10", false)]
	[DataRow("test.1", "xtest.1", false)]
	[DataRow("test.1", "testx1", false)]
	[DataRow("test.*", "test.1", true)]
	[DataRow("test.*", "test.", true)]
	[DataRow("test.*", "test.a.b", false)]
	[DataRow("test.**", "test.a.b", true)]
	[DataRow("test.?", "test.1", true)]
	[DataRow("test.?", "test.12", false)]
	[DataRow("test?1", "test.1", true)]
	[DataRow("test.[12]", "test.2", true)]
	[DataRow("test.[12]", "test.3", false)]
	[DataRow("test.[!12]", "test.3", true)]
	[DataRow("test.[!12]", "test.1", false)]
	[DataRow("test.[*]", "test.*", true)]
	[DataRow("test.[*]", "test.1", false)]
	[DataRow("test.[12", "test.1", true)]
	[DataRow("test.{a,b}", "test.b", true)]
	[DataRow("test.{a,b}", "test.c", false)]
	[DataRow("test.{a,b", "test.a", true)]
	[DataRow("a,b", "a,b", true)]
	[DataRow("a+b(c)|d^e$f", "a+b(c)|d^e$f", true)]
	[DataRow("a+b", "aab", false)]
	[DataRow("test.]}", "test.]}", true)]
	[DataRow("test.1", "test.1\n", false)]
	[DataRow("test.?", "test.1\n", false)]
	public void MatchWholeTopic(string pattern, string topic, bool expected)
	{
		var glob = new Glob(pattern);

		Assert.AreEqual(expected, glob.IsMatch(topic));
	}

	/// <summary>
	/// Checks that a pattern that would backtrack exponentially rejects a long topic quickly.
	/// </summary>
	[TestMethod]
	public async Task RejectTopicWithoutBacktracking()
	{
		var glob = new Glob("*a*a*a*a*a*a*a*a*b");
		string topic = new('a', 60);

		bool isMatch = await Task.Run(() => glob.IsMatch(topic), TestContext.CancellationToken)
			.WaitAsync(TimeSpan.FromSeconds(2), TestContext.CancellationToken);

		Assert.IsFalse(isMatch);
	}
}
