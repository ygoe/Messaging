using System.Text.Json.Nodes;
using Unclassified.Messaging.Rmp;

namespace Unclassified.Messaging.UnitTests.Rmp;

/// <summary>
/// Tests the JSON values that a message cannot read as a time.
/// </summary>
[TestClass]
public sealed class RmpMessageShouldFailTo
{
	/// <summary>
	/// Checks that a value that is neither a number nor a string is rejected as a time.
	/// </summary>
	[TestMethod]
	[DataRow("true")]
	[DataRow("{}")]
	[DataRow("[]")]
	public void ReadTimeFromOtherValueKind(string json)
	{
		var node = JsonNode.Parse(json);

		var ex = Assert.ThrowsExactly<ArgumentException>(
			() => RmpMessage.DeserializeDateTime(node));

		Assert.AreEqual("Invalid DateTime value type.", ex.Message);
	}
}
