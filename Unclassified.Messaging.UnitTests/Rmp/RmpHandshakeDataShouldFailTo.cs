using Unclassified.Messaging.Rmp;

namespace Unclassified.Messaging.UnitTests.Rmp;

/// <summary>
/// Tests the handshake lines that cannot be parsed.
/// </summary>
[TestClass]
public sealed class RmpHandshakeDataShouldFailTo
{
	/// <summary>
	/// Checks that a line with another header, or without a protocol version or serialization, is
	/// rejected.
	/// </summary>
	[TestMethod]
	[DataRow(
		"OtherProtocol;version=2;serialization=json",
		"Invalid handshake header received from router.")]
	[DataRow("RoutedMessagingProtocol;serialization=json", "Missing protocol version.")]
	[DataRow("RoutedMessagingProtocol;version=2", "Missing protocol serialization method.")]
	public void ParseLine(string line, string expectedMessage)
	{
		var ex = Assert.ThrowsExactly<FormatException>(() => RmpHandshakeData.Parse(line));

		Assert.AreEqual(expectedMessage, ex.Message);
	}
}
