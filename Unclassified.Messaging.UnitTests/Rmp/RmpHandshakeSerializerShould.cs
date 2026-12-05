using System.Text;
using Unclassified.Messaging.Rmp;
using Unclassified.Messaging.Rmp.Internal;

namespace Unclassified.Messaging.UnitTests.Rmp;

/// <summary>
/// Tests the handshake between a router and a client: the messages it takes, the serialization
/// it negotiates and the data it passes on.
/// </summary>
/// <remarks>
/// The tests pass the messages of the two serializers to each other in the order of the protocol:
/// the router's offer, the client's choice and the router's confirmation.
/// </remarks>
[TestClass]
public sealed class RmpHandshakeSerializerShould
{
	/// <summary>
	/// Checks that both sides complete the handshake with the router's confirmation, and not
	/// before.
	/// </summary>
	[TestMethod]
	public void CompleteHandshakeWithConfirmation()
	{
		var router = new RmpHandshakeSerializer(true, null, null);
		var client = new RmpHandshakeSerializer(false, null, null);
		Pass(router, client);
		Pass(client, router);
		bool isCompleteBeforeConfirmation =
			router.IsHandshakeComplete || client.IsHandshakeComplete;

		Pass(router, client);

		Assert.IsFalse(isCompleteBeforeConfirmation);
		Assert.IsTrue(router.IsHandshakeComplete);
		Assert.IsTrue(client.IsHandshakeComplete);
	}

	/// <summary>
	/// Checks that both sides negotiate the JSON serialization.
	/// </summary>
	[TestMethod]
	public void NegotiateJsonSerialization()
	{
		var router = new RmpHandshakeSerializer(true, null, null);
		var client = new RmpHandshakeSerializer(false, null, null);

		RunHandshake(router, client);

		Assert.AreEqual("json", router.MessageSerializationType);
		Assert.AreEqual("json", client.MessageSerializationType);
	}

	/// <summary>
	/// Checks that the client receives the confirmation that the router has set.
	/// </summary>
	[TestMethod]
	public void PassRouterConfirmationToClient()
	{
		var router = new RmpHandshakeSerializer(true, null, null);
		var client = new RmpHandshakeSerializer(false, null, null);
		router.FinalConfirmation = "Access denied";

		RunHandshake(router, client);

		Assert.AreEqual("Access denied", client.FinalConfirmation);
	}

	/// <summary>
	/// Checks that the client receives the authentication methods that the router offers.
	/// </summary>
	[TestMethod]
	public void OfferAuthenticationMethodsToClient()
	{
		var router = new RmpHandshakeSerializer(true, ["password", "token"], null);
		var client = new RmpHandshakeSerializer(false, null, null);

		Pass(router, client);

		Assert.AreSequenceEqual(["password", "token"], client.ReceivedData!.AuthenticationMethods);
	}

	/// <summary>
	/// Checks that the router receives the credentials that the client has set.
	/// </summary>
	[TestMethod]
	public void PassClientCredentialsToRouter()
	{
		var router = new RmpHandshakeSerializer(true, ["password"], null);
		var client = new RmpHandshakeSerializer(false, null, null);
		Pass(router, client);
		client.SentData!.UserName = "user;name=ä";
		client.SentData.Password = "pass,word\n";

		Pass(client, router);

		Assert.AreEqual("user;name=ä", router.ReceivedData!.UserName);
		Assert.AreEqual("pass,word\n", router.ReceivedData.Password);
	}

	/// <summary>
	/// Checks that a handshake message ends after the first line feed.
	/// </summary>
	[TestMethod]
	[DataRow("OK\nmore", 3)]
	[DataRow("OK", -1)]
	public void FindEndOfHandshakeAtLineFeed(string received, int expectedLength)
	{
		var client = new RmpHandshakeSerializer(false, null, null);

		int length = client.GetHandshakeLength(Encoding.UTF8.GetBytes(received));

		Assert.AreEqual(expectedLength, length);
	}

	/// <summary>
	/// Passes the next message from one side to the other.
	/// </summary>
	internal static void Pass(RmpHandshakeSerializer sender, RmpHandshakeSerializer receiver)
	{
		receiver.Deserialize(sender.Serialize(), new NullConnection(null));
	}

	private static void RunHandshake(RmpHandshakeSerializer router, RmpHandshakeSerializer client)
	{
		Pass(router, client);
		Pass(client, router);
		Pass(router, client);
	}
}
