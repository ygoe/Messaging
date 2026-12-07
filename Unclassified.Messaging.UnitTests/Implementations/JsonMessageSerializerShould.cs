using System.Text;
using Unclassified.Messaging.Implementations;
using Unclassified.Messaging.Rmp;
using Unclassified.Messaging.Rmp.Internal;

namespace Unclassified.Messaging.UnitTests.Implementations;

/// <summary>
/// Tests how the serializer frames messages and finds the end of a received message.
/// </summary>
[TestClass]
public sealed class JsonMessageSerializerShould
{
	/// <summary>
	/// Checks that the length of a plain message is the length of the first complete JSON value,
	/// regardless of brackets, quotes and escapes inside strings.
	/// </summary>
	[TestMethod]
	[DataRow("""{"a":1}""", """{"a":1}""")]
	[DataRow("""{"a":1}{"b":2}""", """{"a":1}""")]
	[DataRow("""{"a":{"b":[1,2]}}""", """{"a":{"b":[1,2]}}""")]
	[DataRow("""[1,{"a":2}]x""", """[1,{"a":2}]""")]
	[DataRow("""{"a":"}]"}""", """{"a":"}]"}""")]
	[DataRow("""{"a":"\"}"}x""", """{"a":"\"}"}""")]
	[DataRow("""{"a":"\\"}{}""", """{"a":"\\"}""")]
	[DataRow("""{"a":"it's {"}""", """{"a":"it's {"}""")]
	[DataRow("""{"a":"ä}"}""", """{"a":"ä}"}""")]
	[DataRow(""" {"a":1}""", """ {"a":1}""")]
	public void FindEndOfPlainMessage(string received, string expectedMessage)
	{
		var serializer = CreateSerializer(JsonMessageFraming.Plain);

		int length = serializer.GetMessageLength(Encoding.UTF8.GetBytes(received), null);

		Assert.AreEqual(Encoding.UTF8.GetByteCount(expectedMessage), length);
	}

	/// <summary>
	/// Checks that no length is found while a plain message is incomplete.
	/// </summary>
	[TestMethod]
	[DataRow("")]
	[DataRow("""{"a":1""")]
	[DataRow("""{"a":"}""")]
	[DataRow("""{"a":"\"}""")]
	[DataRow("""[{"a":1}""")]
	public void FindNoEndOfIncompletePlainMessage(string received)
	{
		var serializer = CreateSerializer(JsonMessageFraming.Plain);

		int length = serializer.GetMessageLength(Encoding.UTF8.GetBytes(received), null);

		Assert.AreEqual(-1, length);
	}

	/// <summary>
	/// Checks that a framed message has its length as a big-endian prefix, which gives the length
	/// of the received message.
	/// </summary>
	[TestMethod]
	public void PrefixMessageWithBigEndianLength()
	{
		var serializer = CreateSerializer(JsonMessageFraming.LengthPrefix);
		var message = new RmpMessage { Topic = new string('t', 300) };

		byte[] bytes = serializer.Serialize(message);

		int contentLength = bytes.Length - 4;
		Assert.AreSequenceEqual<byte>(
			[0, 0, (byte)(contentLength >> 8), (byte)contentLength],
			bytes[..4]);
		Assert.AreEqual(bytes.Length, serializer.GetMessageLength(bytes, null));
	}

	/// <summary>
	/// Checks that no length is found while the length prefix is incomplete.
	/// </summary>
	[TestMethod]
	public void FindNoEndOfIncompleteLengthPrefix()
	{
		var serializer = CreateSerializer(JsonMessageFraming.LengthPrefix);

		int length = serializer.GetMessageLength([0, 0, 1], null);

		Assert.AreEqual(-1, length);
	}

	/// <summary>
	/// Checks that no length is found while the content of a framed message is incomplete.
	/// </summary>
	[TestMethod]
	public void FindNoEndOfIncompleteLengthPrefixedMessage()
	{
		var serializer = CreateSerializer(JsonMessageFraming.LengthPrefix);
		byte[] bytes = serializer.Serialize(new RmpMessage { Topic = "test.1" });

		int length = serializer.GetMessageLength(bytes[..^1], null);

		Assert.AreEqual(-1, length);
	}

	/// <summary>
	/// Checks that the length prefix announces the length of a framed message before its content
	/// has arrived.
	/// </summary>
	[TestMethod]
	public void AnnounceLengthOfIncompleteLengthPrefixedMessage()
	{
		var serializer = CreateSerializer(JsonMessageFraming.LengthPrefix);
		byte[] bytes = serializer.Serialize(new RmpMessage { Topic = "test.1" });

		int length = serializer.GetAnnouncedMessageLength(bytes[..4]);

		Assert.AreEqual(bytes.Length, length);
	}

	/// <summary>
	/// Checks that a serialized message is deserialized to the same content.
	/// </summary>
	[TestMethod]
	[DataRow(JsonMessageFraming.Plain)]
	[DataRow(JsonMessageFraming.LengthPrefix)]
	public void DeserializeSerializedMessage(JsonMessageFraming framing)
	{
		var serializer = CreateSerializer(framing);
		var message = new RmpMessage { Id = 5, Action = RmpMessage.Actions.Post, Topic = "test.1" };

		var result = (RmpMessage)serializer.Deserialize(serializer.Serialize(message), null);

		Assert.AreEqual(message.ToJson(), result.ToJson());
	}

	private static JsonMessageSerializer<RmpMessage> CreateSerializer(JsonMessageFraming framing) =>
		new(SourceGenerationContext.Default.RmpMessage, framing);
}
