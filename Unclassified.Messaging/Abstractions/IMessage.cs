namespace Unclassified.Messaging.Abstractions;

/// <summary>
/// The base structure of a message. The interface only contains those fields that are required for
/// the general operation of the communication. Any other fields used in a particular protocol can
/// be added in derived classes.
/// </summary>
public interface IMessage
{
	/// <summary>
	/// Gets or sets the message ID used for request-response association.
	/// </summary>
	public long? Id { get; set; }

	/// <summary>
	/// Gets a value indicating whether the message is a response to a request.
	/// </summary>
	public bool IsResponse { get; }

	/// <summary>
	/// Gets a value indicating whether the message indicates an error condition.
	/// </summary>
	public bool IsError { get; }

	/// <summary>
	/// Sets the message fields to indicate an error. This method is only used by the infrastructure
	/// code when handling certain logic errors or converting from thrown exceptions for
	/// convenience. Application-specific errors should be set directly to the message fields.
	/// </summary>
	/// <param name="code">The well-known error code.</param>
	/// <param name="message">The error message.</param>
	public void SetError(RemoteError code, string? message);

	/// <summary>
	/// Gets and appropriate exception if the message fields indicate an error condition.
	/// </summary>
	public Exception GetException();
}
