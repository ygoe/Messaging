using Unclassified.Messaging.Abstractions;

namespace Unclassified.Messaging;

/// <summary>
/// Thrown for errors reported by the remote request.
/// </summary>
[Serializable]
public class RemoteException : Exception
{
	/// <summary>
	/// Initializes a new instance of the <see cref="RemoteException"/> class.
	/// </summary>
	public RemoteException()
	{
	}

	/// <summary>
	/// Initializes a new instance of the <see cref="RemoteException"/> class with an error code and
	/// message.
	/// </summary>
	/// <param name="code">The error code.</param>
	/// <param name="message">The error message.</param>
	public RemoteException(RemoteError code, string message)
		: base(message)
	{
		Code = code;
	}

	/// <summary>
	/// Initializes a new instance of the <see cref="RemoteException"/> class with an error code,
	/// message and inner exception.
	/// </summary>
	/// <param name="code">The error code.</param>
	/// <param name="message">The error message.</param>
	/// <param name="inner">The exception that is the cause of the current exception, or a null
	///   reference if no inner exception is specified.</param>
	public RemoteException(RemoteError code, string message, Exception inner)
		: base(message, inner)
	{
		Code = code;
	}

	/// <summary>
	/// Gets the error code.
	/// </summary>
	public RemoteError Code { get; }
}
