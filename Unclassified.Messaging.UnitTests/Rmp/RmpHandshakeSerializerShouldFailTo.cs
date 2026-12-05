using System.Text;
using Unclassified.Messaging.Rmp;
using Unclassified.Messaging.Rmp.Internal;

namespace Unclassified.Messaging.UnitTests.Rmp;

/// <summary>
/// Tests the handshake messages that a router or a client rejects.
/// </summary>
[TestClass]
public sealed class RmpHandshakeSerializerShouldFailTo
{
	/// <summary>
	/// Checks that a router rejects a client's choice of more than one value, or of a value that
	/// the router has not offered.
	/// </summary>
	[TestMethod]
	[DataRow("version=2,3;serialization=json")]
	[DataRow("version=2;serialization=json,xml")]
	[DataRow("version=3;serialization=json")]
	[DataRow("version=2;serialization=xml")]
	public void AcceptClientChoiceOutsideOffer(string parameters)
	{
		var router = new RmpHandshakeSerializer(true, null, null);
		router.Serialize();

		Assert.ThrowsExactly<FormatException>(
			() => Receive(router, $"RoutedMessagingProtocol;{parameters}\n"));
	}

	/// <summary>
	/// Checks that a client rejects a router offer without protocol version 2 or without the JSON
	/// serialization.
	/// </summary>
	[TestMethod]
	[DataRow("version=1,3;serialization=json")]
	[DataRow("version=2;serialization=xml")]
	public void AcceptRouterOfferWithoutSupportedChoice(string parameters)
	{
		var client = new RmpHandshakeSerializer(false, null, null);

		Assert.ThrowsExactly<FormatException>(
			() => Receive(client, $"RoutedMessagingProtocol;{parameters}\n"));
	}

	/// <summary>
	/// Checks that a client cannot send its handshake before it has received the router's offer.
	/// </summary>
	[TestMethod]
	public void SerializeClientHandshakeBeforeRouterOffer()
	{
		var client = new RmpHandshakeSerializer(false, null, null);

		Assert.ThrowsExactly<InvalidOperationException>(() => client.Serialize());
	}

	private static void Receive(RmpHandshakeSerializer receiver, string line)
	{
		receiver.Deserialize(Encoding.UTF8.GetBytes(line), new NullConnection(null));
	}
}
