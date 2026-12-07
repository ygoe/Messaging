# Unclassified.Messaging

[![NuGet](https://img.shields.io/nuget/v/Unclassified.Messaging.svg)](https://www.nuget.org/packages/Unclassified.Messaging)

A transport core for request-response protocols in .NET. It runs client and server connections over TCP or WebSocket and takes care of the handshake sequence, the framing of messages, the matching of responses to their requests and reconnecting. It defines no message format of its own: a protocol provides its message type and serializers. The packages `Unclassified.Messaging.Rmp` and `Unclassified.Messaging.JsonRpc` are protocols built on it.

## Features

- Client and server connections over TCP and WebSocket, or any other stream through `IConnection`
- Optional handshake before the first message, e.g. to negotiate the message format or to authenticate
- Requests with and without response; responses are matched to their request by message ID
- Exceptions of a request handler are sent back as error responses
- Automatic reconnect of a client, with growing delays and random jitter
- Send buffer that collects messages to send them together
- Limits for the number of connections and the size of received messages
- JSON messages with System.Text.Json source generation, as plain objects or with a length prefix
- Asynchronous API with logging through `Microsoft.Extensions.Logging`
- Native AOT compatible

## Installation

```
dotnet add package Unclassified.Messaging
```

The library targets .NET 9 and .NET 10.

## Implementing a protocol

A protocol provides these parts:

| Type                   | Purpose |
|------------------------|---------|
| `IMessage`             | The message type, with its ID, whether it is a response or an error, and the conversion of errors from and to exceptions |
| `IMessageSerializer`   | Converts messages from and to bytes, and finds the length of a complete message in the received bytes |
| `IHandshakeSerializer` | Optional: the handshake messages, which side sends first, when the handshake is complete and which message serializer it negotiated |
| `ISerializerFactory`   | Creates the serializers for each connection |
| `ClientContextFactory` | Optional: creates a subclass of `ClientContext` to keep protocol data per connection |

`MessagingCore` runs the connections with these parts and calls a `RequestHandler` for each received request. The handler returns the response message, or null to send none. A `ConnectionHandler` is called when a connection opens, completes its handshake and closes.

Run a server:

```csharp
var server = new MessagingCore(
	new ClientContextFactory(),
	new MySerializerFactory(),
	requestHandler: HandleRequest,
	connectionHandler: HandleConnection);
Task serverTask = server.RunServer([new TcpConnectionListener("::", 5000)]);

// Later
server.Stop();
await serverTask;
```

`RunServerConnection` runs a single connection that the application has accepted itself, e.g. a WebSocket in ASP.NET Core wrapped in a `WebSocketConnection`.

Run a client:

```csharp
var client = new MessagingCore(
	new ClientContextFactory(),
	new MySerializerFactory(),
	requestHandler: HandleRequest);
Task clientTask = client.RunClient(new TcpConnectionFactory("localhost", 5000));
await client.ClientConnected;
await client.ClientHandshakeComplete;   // only with a handshake serializer

IMessage response = await client.SendWithResponse(new MyMessage { Method = "add" });
```

`RunClient` connects again after a lost connection until `Stop` is called. `ClientConnected` completes for each new connection. A message can only be sent once the handshake is complete.

Both sides can send requests: a server passes the client's `IConnection` to `SendWithResponse` and `SendWithoutResponse`, and finds its connected clients in `ServerClients`.

## Transports

- **TCP:** `TcpConnectionFactory` connects a client, `TcpConnectionListener` accepts connections for a server, by default on IPv4 and IPv6. Its `Port` property returns the port that the system assigned for the port 0.
- **WebSocket:** `WebSocketConnectionFactory` connects a client, with optional cookies, e.g. from a preceding login. `WebSocketConnection` wraps a WebSocket that the application has accepted.
- **Others:** Implement `IConnection`, and `IConnectionFactory` or `IConnectionListener` to create its instances.

Every connection is wrapped in a `BufferedConnection` that collects messages to send them together, unless `MessagingOptions.SendBufferMaxSize` is 0.

## JSON messages

`JsonMessageSerializer<TMessage>` serializes a message class with its `JsonTypeInfo` from a System.Text.Json source generation context, so that it works with Native AOT. With `JsonMessageFraming.Plain`, messages are sent as JSON objects one after another, and the end of each message is found by inspecting the content. `JsonMessageFraming.LengthPrefix` sends a 32-bit length in network byte order before each message. A received length prefix that announces more than `MaxReceiveSize` closes the connection without waiting for the content, and a negative length is a parse error.

## Options

`MessagingOptions` is passed to `MessagingCore`.

| Option                                    | Default | Meaning |
|-------------------------------------------|---------|---------|
| `ReconnectMinDelayMs`                     | 500     | First delay before a reconnect |
| `ReconnectMaxDelayMs`                     | 30000   | Maximum delay before a reconnect |
| `ReconnectDelayFactor`                    | 1.2     | Increase of the delay per attempt, with random jitter |
| `ReconnectResetAfterConnectionDurationMs` | 10000   | Connection duration after which the delay starts over |
| `SendBufferWaitMs`                        | 20      | Time to collect more messages to send together |
| `SendBufferMaxWaitMs`                     | 500     | Maximum delay of a buffered message |
| `SendBufferMaxSize`                       | 10000   | Maximum bytes sent together; 0 disables the send buffer |
| `MaxTotalConnections`                     | 0       | Maximum concurrent connections of a server; 0 is unlimited |
| `MaxConnectionsPerClient`                 | 0       | Maximum concurrent connections from one address; 0 is unlimited |
| `MaxReceiveSize`                          | 0       | Maximum size of a received message; 0 is unlimited |

## Error handling

An exception thrown by a request handler is sent back as an error response with a `RemoteError` code: a `RemoteException` with its own code, `NotSupportedException` as `NotSupported`, `NotImplementedException` as `NotFound`, `ArgumentException` as `InvalidData`, and any other exception as `InternalError`. The message of the exception is sent along, so it must not contain anything that the other side must not see.

On the sending side, an error response throws the exception that the message type creates, usually a `RemoteException`. A request whose connection closes before the response arrives throws an `InvalidOperationException`.

A response or error response that no request awaits, for example because its request has stopped waiting, is ignored and answered with nothing. Each side numbers its own requests, so an error about such a response could not be told from the error response to a request of the receiver with the same ID.

## License

MIT license. Copyright Yves Goergen.
