namespace Unclassified.Messaging.UnitTests.TestSupport;

/// <summary>
/// Provides the time limits that tests share.
/// </summary>
internal static class TestTiming
{
	/// <summary>
	/// The longest time that a test waits for an event that it expects.
	/// </summary>
	public static readonly TimeSpan WaitLimit = TimeSpan.FromSeconds(10);
}
