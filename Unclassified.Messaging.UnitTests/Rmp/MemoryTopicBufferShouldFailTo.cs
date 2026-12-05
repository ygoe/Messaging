using Unclassified.Messaging.Rmp;
using static Unclassified.Messaging.UnitTests.Rmp.MemoryTopicBufferShould;

namespace Unclassified.Messaging.UnitTests.Rmp;

/// <summary>
/// Tests the arguments that the buffer rejects.
/// </summary>
[TestClass]
public sealed class MemoryTopicBufferShouldFailTo
{
	/// <summary>
	/// Checks that an item without a time is rejected.
	/// </summary>
	[TestMethod]
	public void AddItemWithoutTime()
	{
		using var buffer = CreateBuffer(1);

		var ex = Assert.ThrowsExactly<ArgumentException>(
			() => buffer.Add(new PostItem { Topic = "test.1", Data = 2 }, null));

		Assert.AreEqual("Item time must be set.", ex.Message);
	}

	/// <summary>
	/// Checks that a limit below -1, which is the value without a limit, is rejected.
	/// </summary>
	[TestMethod]
	public void SetLimitBelowMinusOne()
	{
		using var buffer = CreateBuffer(1);

		Assert.ThrowsExactly<ArgumentOutOfRangeException>(() => buffer.Limit = -2);
	}

	/// <summary>
	/// Checks that a query with a negative count is rejected.
	/// </summary>
	[TestMethod]
	[DataRow(-1, 0)]
	[DataRow(0, -1)]
	public void GetItemsWithNegativeCount(int startCount, int endCount)
	{
		using var buffer = CreateBuffer(1);

		Assert.ThrowsExactly<ArgumentOutOfRangeException>(
			() => buffer.GetItems(null, GetTime(1), startCount, endCount, null));
	}
}
