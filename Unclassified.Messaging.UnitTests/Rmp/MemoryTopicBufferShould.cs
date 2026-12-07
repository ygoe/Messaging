using Unclassified.Messaging.Rmp;

namespace Unclassified.Messaging.UnitTests.Rmp;

/// <summary>
/// Tests how the buffer keeps its items in time order within its limit, and how it selects items
/// for a query by times and counts.
/// </summary>
/// <remarks>
/// The items of a buffer have distinct times, given in minutes after a base time, and their data
/// is that minute, so that a selection reads as a list of minutes. An item that replaces another
/// one has the minute plus 100 as its data.
/// </remarks>
[TestClass]
public sealed class MemoryTopicBufferShould
{
	private static readonly DateTime baseTimeUtc = new(2026, 6, 21, 10, 0, 0, DateTimeKind.Utc);

	/// <summary>
	/// Checks the selection of a query that has an end time but no start time.
	/// </summary>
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
		using var buffer = CreateBuffer(1, 2, 3);

		var items = buffer.GetItems(null, GetTime(endMinute), startCount, endCount, null);

		Assert.AreEqual(expected, FormatMinutes(items));
	}

	/// <summary>
	/// Checks the selection of a query that has a start time but no end time.
	/// </summary>
	[TestMethod]
	[DataRow(4, 0, 0, "4, 6")]
	[DataRow(3, 0, 0, "4, 6")]
	[DataRow(1, 0, 0, "2, 4, 6")]
	[DataRow(4, 1, 0, "2, 4, 6")]
	[DataRow(4, 5, 0, "2, 4, 6")]
	[DataRow(4, 0, 1, "4, 6")]
	[DataRow(7, 0, 0, "")]
	[DataRow(7, 1, 0, "6")]
	public void SelectItemsByCountsWithOnlyStartTime(
		int startMinute,
		int startCount,
		int endCount,
		string expected)
	{
		using var buffer = CreateBuffer(2, 4, 6);

		var items = buffer.GetItems(GetTime(startMinute), null, startCount, endCount, null);

		Assert.AreEqual(expected, FormatMinutes(items));
	}

	/// <summary>
	/// Checks the selection of a query that has a start time and an end time, which both include
	/// an item at their time.
	/// </summary>
	[TestMethod]
	[DataRow(3, 5, 0, 0, "4")]
	[DataRow(2, 6, 0, 0, "2, 4, 6")]
	[DataRow(4, 4, 0, 0, "4")]
	[DataRow(3, 3, 0, 0, "")]
	[DataRow(3, 3, 1, 1, "2, 4")]
	[DataRow(3, 5, 1, 1, "2, 4, 6")]
	[DataRow(5, 3, 1, 0, "2")]
	public void SelectItemsBetweenStartAndEndTime(
		int startMinute,
		int endMinute,
		int startCount,
		int endCount,
		string expected)
	{
		using var buffer = CreateBuffer(2, 4, 6);

		var items = buffer.GetItems(
			GetTime(startMinute),
			GetTime(endMinute),
			startCount,
			endCount,
			null);

		Assert.AreEqual(expected, FormatMinutes(items));
	}

	/// <summary>
	/// Checks that a query without times selects the latest items by the start count.
	/// </summary>
	[TestMethod]
	[DataRow(0, 0, "")]
	[DataRow(2, 0, "4, 6")]
	[DataRow(5, 0, "2, 4, 6")]
	[DataRow(0, 1, "")]
	public void SelectLatestItemsByStartCountWithoutTimes(
		int startCount,
		int endCount,
		string expected)
	{
		using var buffer = CreateBuffer(2, 4, 6);

		var items = buffer.GetItems(null, null, startCount, endCount, null);

		Assert.AreEqual(expected, FormatMinutes(items));
	}

	/// <summary>
	/// Checks that an empty buffer selects no items for a query with any times.
	/// </summary>
	[TestMethod]
	[DataRow(true, false)]
	[DataRow(false, true)]
	[DataRow(true, true)]
	public void SelectNoItemsFromEmptyBuffer(bool hasStartTime, bool hasEndTime)
	{
		using var buffer = CreateBuffer();

		var items = buffer.GetItems(
			hasStartTime ? GetTime(1) : null,
			hasEndTime ? GetTime(2) : null,
			1,
			1,
			null);

		Assert.IsEmpty(items);
	}

	/// <summary>
	/// Checks that an item that is added out of order is inserted by its time.
	/// </summary>
	[TestMethod]
	public void InsertItemAddedOutOfOrderByTime()
	{
		using var buffer = CreateBuffer(6, 2, 4);

		var items = buffer.GetItems(null, null, 3, 0, null);

		Assert.AreEqual("2, 4, 6", FormatMinutes(items));
	}

	/// <summary>
	/// Checks that an item with the time of an existing item replaces that item, whether it is the
	/// newest, an older or the oldest one.
	/// </summary>
	[TestMethod]
	[DataRow(6, "2, 4, 106")]
	[DataRow(4, "2, 104, 6")]
	[DataRow(2, "102, 4, 6")]
	public void ReplaceItemOfSameTime(int minute, string expected)
	{
		using var buffer = CreateBuffer(2, 4, 6);

		AddReplacement(buffer, minute);

		Assert.AreEqual(expected, FormatMinutes(buffer.GetItems(null, null, 10, 0, null)));
	}

	/// <summary>
	/// Checks that a query includes the replaced items at its start and end time, each only once.
	/// </summary>
	[TestMethod]
	public void SelectReplacedItemsAtStartAndEndTime()
	{
		using var buffer = CreateBuffer(2, 4, 6);
		AddReplacement(buffer, 2);
		AddReplacement(buffer, 6);

		var items = buffer.GetItems(GetTime(2), GetTime(6), 0, 0, null);

		Assert.AreEqual("102, 4, 106", FormatMinutes(items));
	}

	/// <summary>
	/// Checks that the buffer keeps only the newest items within its limit, whether the limit is
	/// set before or after the items are added.
	/// </summary>
	[TestMethod]
	[DataRow(2, true, "2, 3")]
	[DataRow(2, false, "2, 3")]
	[DataRow(0, true, "")]
	[DataRow(0, false, "")]
	[DataRow(-1, true, "1, 2, 3")]
	public void KeepNewestItemsWithinLimit(int limit, bool isLimitSetFirst, string expected)
	{
		using var buffer = CreateBuffer();
		if (isLimitSetFirst)
			buffer.Limit = limit;

		AddItems(buffer, 1, 2, 3);
		if (!isLimitSetFirst)
			buffer.Limit = limit;

		Assert.AreEqual(expected, FormatMinutes(buffer.GetItems(null, null, 10, 0, null)));
	}

	/// <summary>
	/// Creates a buffer with items at the minutes, added in this order.
	/// </summary>
	internal static MemoryTopicBuffer CreateBuffer(params int[] minutes)
	{
		var buffer = new MemoryTopicBuffer("test.1");
		AddItems(buffer, minutes);
		return buffer;
	}

	private static void AddItems(MemoryTopicBuffer buffer, params int[] minutes)
	{
		foreach (int minute in minutes)
		{
			var item = new PostItem { Time = GetTime(minute), Topic = "test.1", Data = minute };
			buffer.Add(item, null);
		}
	}

	/// <summary>
	/// Adds an item at the minute whose data is the minute plus 100, to tell it from the item that
	/// it replaces.
	/// </summary>
	private static void AddReplacement(MemoryTopicBuffer buffer, int minute)
	{
		var item = new PostItem { Time = GetTime(minute), Topic = "test.1", Data = minute + 100 };
		buffer.Add(item, null);
	}

	internal static DateTime GetTime(int minute) => baseTimeUtc.AddMinutes(minute);

	private static string FormatMinutes(IEnumerable<PostItem> items) =>
		string.Join(", ", items.Select(item => (int?)item.Data));
}
