using System.Diagnostics;
using Unclassified.Messaging.Infrastructure;

namespace Unclassified.Messaging.Rmp;

/// <summary>
/// Implements a <see cref="ITopicBuffer"/> and stores all data in memory.
/// </summary>
/// <threadsafety static="true" instance="true"/>
[DebuggerDisplay($"{{{nameof(Topic)}}}")]
public class MemoryTopicBuffer : ITopicBuffer
{
	private readonly List<PostItem> items = [];
	private int limit = -1;

	/// <summary>
	/// Initialises a new instance of the <see cref="MemoryTopicBuffer"/> class.
	/// </summary>
	/// <param name="topic">The topic of the buffer.</param>
	public MemoryTopicBuffer(string topic)
	{
		Topic = topic;
	}

	/// <inheritdoc/>
	public string Topic { get; }

	/// <summary>
	/// Gets or sets the maximum number of items that this instance will remember. The value -1
	/// disables the limit. The default is -1.
	/// </summary>
	public int Limit
	{
		get
		{
			return limit;
		}
		set
		{
			ArgumentOutOfRangeException.ThrowIfLessThan(value, -1, nameof(Limit));
			lock (items)
			{
				limit = value;
				PruneItems();
			}
		}
	}

	/// <inheritdoc/>
	/// <remarks>
	/// The time is the key of an item: an item with the time of an existing item replaces that item.
	/// Since the times are unique, a start or end time of <see cref="GetItems"/> includes the one
	/// item at that time.
	/// </remarks>
	public void Add(PostItem item, ClientContext? clientContext)
	{
		if (item.Time == null)
			throw new ArgumentException("Item time must be set.");

		if (limit == 0)
			return;

		lock (items)
		{
			if (items.Count == 0 ||
				item.Time > items[^1].Time)
			{
				// Append newest item
				items.Add(item);
			}
			else
			{
				int index = FindTimeInsertIndex((DateTime)item.Time, false);
				if (index < items.Count && items[index].Time == item.Time)
				{
					// Overwrite existing item of the same time
					items[index] = item;
				}
				else
				{
					// Insert item sorted by time
					items.Insert(index, item);
				}
			}
			PruneItems();
		}
	}

	/// <inheritdoc/>
	public IEnumerable<PostItem> GetItems(
		DateTime? startTime,
		DateTime? endTime,
		int startCount,
		int endCount,
		ClientContext? clientContext)
	{
		ArgumentOutOfRangeException.ThrowIfNegative(startCount);
		ArgumentOutOfRangeException.ThrowIfNegative(endCount);

		lock (items)
		{
			int startIndex = items.Count;
			int endIndex = items.Count;
			if (startTime != null && items.Count > 0)
			{
				startIndex = FindTimeInsertIndex((DateTime)startTime, false);
			}
			if (endTime != null && items.Count > 0)
			{
				endIndex = FindTimeInsertIndex((DateTime)endTime, true);
			}
			if (startIndex > endIndex)
			{
				// No items lie between the times: the start count reaches back from the end time
				startIndex = endIndex;
			}
			startIndex -= startCount;
			endIndex += endCount;
			if (startIndex < 0)
				startIndex = 0;
			if (endIndex > items.Count)
				endIndex = items.Count;

			// Copy items to a list because we must not return an IEnumerable to outside the lock
			return items
				.Skip(startIndex)
				.Take(endIndex - startIndex)
				.ToList();
		}
	}

	/// <summary>
	/// Releases unmanaged resources. Not used in this class.
	/// </summary>
	public void Dispose()
	{
		GC.SuppressFinalize(this);
	}

	/// <summary>
	/// Performs a binary search to find the index where to insert a new item.
	/// </summary>
	/// <param name="time">The time of the new item to insert.</param>
	/// <param name="forEnd">true if the index is used as (exclusive) end index to retrieve items.</param>
	/// <returns>A zero-based index in the internal buffer list.</returns>
	private int FindTimeInsertIndex(DateTime time, bool forEnd)
	{
		int start = 0;
		int end = items.Count - 1;
		int index = (start + end) / 2;
		var itemTime = (DateTime)items[index].Time!;
		while (start < end)
		{
			if (itemTime < time)
			{
				start = index + 1;
			}
			else if (itemTime > time)
			{
				end = index - 1;
			}
			else   // exact match
			{
				start = end = index;
			}
			index = (start + end) / 2;
			itemTime = (DateTime)items[index].Time!;
		}

		if (itemTime < time || itemTime == time && forEnd)
			return index + 1;
		else
			return index;
	}

	private void PruneItems()
	{
		if (limit != -1 && items.Count > limit)
		{
			items.RemoveRange(0, items.Count - limit);
		}
	}
}
