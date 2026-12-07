using Unclassified.Messaging.Rmp;

namespace Unclassified.Messaging.UnitTests.Rmp;

/// <summary>
/// Tests how a message reads and writes times as JSON values.
/// </summary>
/// <remarks>
/// A number is read as seconds before now below 500,000,000, as seconds since the UNIX epoch
/// below 5,000,000,000, and as milliseconds since the UNIX epoch from there on.
/// </remarks>
[TestClass]
public sealed class RmpMessageShould
{
	/// <summary>
	/// Checks that a number below 500,000,000 is read as seconds before now.
	/// </summary>
	[TestMethod]
	[DataRow(0L)]
	[DataRow(60L)]
	[DataRow(499_999_999L)]
	public void ReadSmallNumberAsSecondsBeforeNow(long number)
	{
		var expected = DateTime.UtcNow.AddSeconds(-number);

		var time = RmpMessage.DeserializeDateTime(number);

		Assert.IsNotNull(time);
		Assert.IsLessThan(TimeSpan.FromSeconds(5), (time.Value - expected).Duration());
	}

	/// <summary>
	/// Checks that a number from 500,000,000 below 5,000,000,000 is read as seconds since the UNIX
	/// epoch.
	/// </summary>
	[TestMethod]
	[DataRow(500_000_000L)]
	[DataRow(4_999_999_999L)]
	public void ReadMediumNumberAsUnixSeconds(long number)
	{
		var time = RmpMessage.DeserializeDateTime(number);

		Assert.AreEqual(DateTime.UnixEpoch.AddSeconds(number), time);
	}

	/// <summary>
	/// Checks that a number from 5,000,000,000 on is read as milliseconds since the UNIX epoch.
	/// </summary>
	[TestMethod]
	[DataRow(5_000_000_000L)]
	[DataRow(1_700_000_000_000L)]
	public void ReadLargeNumberAsUnixMilliseconds(long number)
	{
		var time = RmpMessage.DeserializeDateTime(number);

		Assert.AreEqual(DateTime.UnixEpoch.AddMilliseconds(number), time);
	}

	/// <summary>
	/// Checks that a string is read as an ISO 8601 time in UTC.
	/// </summary>
	/// <remarks>
	/// A time without a zone is taken as UTC. <see cref="DateTime"/> comparisons ignore the kind,
	/// so the kind is checked on its own.
	/// </remarks>
	[TestMethod]
	[DataRow("2026-06-21T10:00:00Z")]
	[DataRow("2026-06-21T12:00:00+02:00")]
	[DataRow("2026-06-21T10:00:00")]
	public void ReadStringAsIsoTime(string text)
	{
		var time = RmpMessage.DeserializeDateTime(text);

		Assert.AreEqual(new DateTime(2026, 6, 21, 10, 0, 0, DateTimeKind.Utc), time);
		Assert.AreEqual(DateTimeKind.Utc, time?.Kind);
	}

	/// <summary>
	/// Checks that a missing value is read as no time.
	/// </summary>
	[TestMethod]
	public void ReadNullAsNoTime()
	{
		var time = RmpMessage.DeserializeDateTime(null);

		Assert.IsNull(time);
	}

	/// <summary>
	/// Checks that a time is written as milliseconds since the UNIX epoch.
	/// </summary>
	[TestMethod]
	public void WriteTimeAsUnixMilliseconds()
	{
		var time = new DateTime(2023, 11, 14, 22, 13, 20, 123, DateTimeKind.Utc);

		var node = RmpMessage.SerializeDateTime(time);

		Assert.AreEqual(1_700_000_000_123L, node!.GetValue<long>());
	}
}
