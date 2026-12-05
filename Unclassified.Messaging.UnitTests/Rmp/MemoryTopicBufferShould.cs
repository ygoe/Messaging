using Unclassified.Messaging.Infrastructure;
using Unclassified.Messaging.Rmp;

namespace Unclassified.Messaging.UnitTests.Rmp;

/// <summary>
/// Tests how the buffer selects items for a query that has an end time but no start time.
/// </summary>
[TestClass]
public sealed class MemoryTopicBufferShould
{
	private static readonly DateTime baseTimeUtc = new(2026, 6, 21, 10, 0, 0, DateTimeKind.Utc);

	[TestMethod]
	[DataRow(2, 0, 0, "")]
	[DataRow(2, 1, 0, "2")]
	[DataRow(2, 2, 0, "1, 2")]
	[DataRow(2, 0, 1, "3")]
	[DataRow(2, 1, 1, "2, 3")]
	[DataRow(5, 1, 0, "3")]
	[DataRow(0, 1, 0, "")]
	public void SelectItemsByCountsWithOnlyEndTime(
		int endMinute,
		int startCount,
		int endCount,
		string expected)
	{
		using var buffer = new MemoryTopicBuffer("test.1");
		for (int minute = 1; minute <= 3; minute++)
		{
			buffer.Add(
				new PostItem { Time = baseTimeUtc.AddMinutes(minute), Topic = "test.1", Data = minute },
				null);
		}

		var items = buffer.GetItems(null, baseTimeUtc.AddMinutes(endMinute), startCount, endCount, null);

		Assert.AreEqual(expected, string.Join(", ", items.Select(item => (int?)item.Data)));
	}
}
