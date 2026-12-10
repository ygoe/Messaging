# Unclassified.Messaging.Rmp

[![NuGet](https://img.shields.io/nuget/v/Unclassified.Messaging.Rmp.svg)](https://www.nuget.org/packages/Unclassified.Messaging.Rmp)

The Routed Messaging Protocol (RMP) for .NET: a router and a client that combine publish/subscribe and remote procedure calls. Clients connect to a central router over TCP or WebSocket, observe topics and post to them. The library is built on the transport core `Unclassified.Messaging`.

## Features

- Publish/subscribe and remote procedure calls with the same two operations: *observe* a topic and *post* to it
- Topic patterns with wildcards (`*`, `?`, `[...]`, `{a,b}`) for observers
- Buffered post items per topic, which observers can request by time range or count when they start observing
- Posts that collect a confirmation or result from each observer, or that go to a single observer by priority
- Progress reports and cooperative abort for running calls
- Notification when an observer of a topic appears or disappears
- Authentication in the connection handshake and authorization hooks in the router
- TCP and WebSocket connections, e.g. hosted in ASP.NET Core, and an in-process client of the router
- Automatic reconnect of the client with restored observations
- Watchdog to detect dead connections, and ping with the server time
- Native AOT compatible

A JavaScript client for browsers and Node.js is available in the [repository](https://github.com/ygoe/Messaging).

## Installation

```
dotnet add package Unclassified.Messaging.Rmp
```

The library targets .NET 9 and .NET 10.

## Quick start

Run a router that accepts TCP connections, and connect a client to it:

```csharp
using System.Net;
using System.Text.Json.Nodes;
using Unclassified.Messaging.Rmp;

await using var router = new RmpRouter();
router.StartServer(IPAddress.IPv6Any.ToString(), 11000);

await using var client = new RmpClient();
client.ConnectTcp("localhost", 11000);
await client.ConnectedTask;

// Receive all items posted to a topic
await client.Observe("sensors.temperature", handler: context =>
{
	Console.WriteLine($"{context.PostItem.Time}: {context.PostItem.Data}");
	return Task.FromResult<JsonNode?>(null);
});

// Post an item; self includes the sender if it observes the topic itself
await client.Post("sensors.temperature", 21.5, self: true);
```

A remote procedure call is a post that requests a confirmation from a single observer:

```csharp
// Provide the function
await client.Observe("calc.add", exclusive: true, handler: context =>
{
	var args = context.PostItem.Data!.AsArray();
	JsonNode? result = args[0]!.GetValue<int>() + args[1]!.GetValue<int>();
	return Task.FromResult(result);
});

// Call it from any client
var response = await client.Post("calc.add", new JsonArray(1, 2), self: true, single: true, confirm: true);
var result = response.Data![0]!["data"];   // 3
```

## Concepts

### Topics

A topic is a name like `sensors.temperature`; the router does not interpret its parts. Observers may use a pattern instead of a single topic: `*` matches any text, `?` a single character, `[abc]` one of the characters, and `{a,b}` one of the alternatives. A handler function can only be set for a single topic, not for a pattern.

### Observe

`Observe` registers the client as an observer of a topic, and the router forwards each post item of the topic to it. A client without a handler for the topic receives its items through `RmpClient.PostHandler`.

- **History:** `startTime`, `endTime`, `startCount` and `endCount` request buffered items of the topic. The router sends them in a single message before the new items, which calls the handler once with the items in `PostContext.HistoryItems`, an empty list if there are none. The JavaScript client passes them to the handler as an array.
- **Priority and exclusivity:** `priority` decides which observer receives a post for a single observer: the one with the highest priority, and among those the latest one. An `exclusive` observer must be the only observer of its topic: the router rejects it if another observer exists, and rejects any further observer. It cannot use a pattern.
- **Authorization:** With `auth`, the observer only sees posts of clients that have this authorization, as decided by the router. Since the router does not know who posted a buffered item, such an observer gets no history: if it requests history, its handler is called once with an empty list.
- **Reconnect:** By default, the client repeats its observe requests after a reconnect (`autoRestore`). An observation stays desired until it is unobserved: if its restore fails, e.g. because the connection drops again, the next reconnect repeats it. Only when the router answers the restored request with an error does the client drop the observation and log a warning.
- **Overlapping requests:** The client does not serialize observe and unobserve requests of the same topic. When they overlap, including the automatic restore after a reconnect, the desired observations of the client and the observations of the router can disagree. Await a request before sending a contradicting one, and change observations after a reconnect only once the restore is done: the `Connected` event of `RmpClient`, or `onConnect` of the JavaScript client.

`ObserveExists` notifies a client when an observer of a topic appears or disappears. The client restores it after a reconnect like an observation, keyed by its topic until `UnobserveExists`.

### Post

`Post` sends an item with optional data and time to the observers of a topic. The router keeps it in the topic buffer, unless a confirmation is requested.

- **self:** The sender also receives the item if it observes the topic.
- **single:** Only one observer receives the item (see priority above).
- **user:** Only observers of that user name receive the item. With `anonymous`, the router does not forward the sender's user name.
- **confirm:** The response contains the result of each observer handler in `Data`, as an array of objects with `data`, or `error` and `errorMessage`. `timeout` limits the time to wait for the observers; an observer that has not answered in time gets an error entry. The protocol sends the timeout in whole seconds, so `RmpClient.Post` and `RmpRouter.Post` round it up (500 ms becomes 1 s) and reject a timeout that is zero, negative or longer than 2147483 seconds with an `ArgumentOutOfRangeException`.
- **progress and abort:** A handler reports progress through `PostContext.Progress`, which the caller receives through its `progress` parameter. Cancelling the caller's `abortCancellationToken` cancels `PostContext.CancellationToken` in the handlers, which then send their final response.
- **cancellationToken:** Cancelling it ends the caller's wait for the response with an `OperationCanceledException`. Unlike an abort, it does not affect the observers: they still receive the item, and their answers are discarded.

### Topic buffers

Each topic has an `ITopicBuffer` that keeps its post items for observers that request history. The default `MemoryTopicBuffer` keeps all items in memory, without a limit. It keeps one item per time: an item with the time of an existing item replaces that item. Override `RmpRouter.CreateTopicBuffer` to set `MemoryTopicBuffer.Limit`, or to provide a buffer that stores the items elsewhere.

## Router

`StartServer` listens for TCP connections on one or more ports. With a single port of 0, the system assigns a free port, which `StartServer` returns. `RunClientConnection` runs a connection that the application has accepted itself, e.g. a WebSocket in ASP.NET Core:

```csharp
app.UseWebSockets();
app.Map("/rmp", async context =>
{
	if (!context.WebSockets.IsWebSocketRequest ||
		!context.WebSockets.WebSocketRequestedProtocols.Contains("rmp"))
	{
		context.Response.StatusCode = 400;
		return;
	}
	var webSocket = await context.WebSockets.AcceptWebSocketAsync("rmp");
	string? address = context.Connection.RemoteIpAddress?.ToString();
	await router.RunClientConnection(new WebSocketConnection(webSocket, address), context.User.Identity);
});
```

The identity passed to `RunClientConnection`, e.g. from a login cookie, is used for authorization. Clients can also authenticate in the handshake.

The application itself can use the router through `GetClient`, which returns an `RmpClient` connected in-process, without a network connection and with all permissions. `RmpRouter.Post` and `GetTopicItems` post to and read from topics without a client, e.g. for HTTP endpoints.

Derive from `RmpRouter` to control access and data:

| Method                    | Purpose |
|---------------------------|---------|
| `GetAuthMethods`          | Authentication methods to offer to a client in the handshake, e.g. `password` or `token` |
| `ValidateClientHandshake` | Checks the credentials from the client handshake and returns the confirmation and the identity |
| `CanClientObserveTopic`   | Whether a client receives the items of a topic |
| `CanClientPostToTopic`    | Whether a client may post to a topic |
| `HasClientAuthorization`  | Whether a client has an authorization that an observer requires |
| `PreProcessPostItem`      | Changes or discards a post item before it is buffered and dispatched |
| `CreateTopicBuffer`       | Creates the buffer of a topic |

The in-process client bypasses the authentication and authorization checks.

## Client

`RmpClient` connects with `ConnectTcp` or `ConnectWebSocket` and reconnects after a lost connection until it is disposed. `ConnectedTask` completes when the connection and its handshake are complete, before the observations are restored. The `Connected` event is raised after every completed handshake once the restore of the observations is done, also on the first connection; `IsReconnected` of its arguments tells a reconnect from the first connection, and `IsRestored` whether every observation was restored. A request while the client is not connected throws an `InvalidOperationException`. The constructor accepts callbacks to fill in the credentials of the handshake and to inspect the router's confirmation.

`Ping` returns the server time, and `Watchdog` makes both sides send a message at least within the interval and close the connection when the other side stays silent.

The router and the client accept `MessagingOptions` for the reconnect delays, the send buffer and connection limits; see the `Unclassified.Messaging` package.

## Error handling

An error response throws a `RemoteException` with a `RemoteError` code. An exception thrown by a post handler is sent back to the caller as such an error. A request whose connection closes before the response arrives throws an `InvalidOperationException`.

A response or error response that no request awaits, such as an observer's late answer to a confirmed post whose timeout has passed, is ignored by the router and the clients and answered with nothing.

## Protocol

RMP messages are JSON objects, sent one after another without a length prefix, after a handshake that negotiates the connection parameters. A request has an `action`; its response has the same `id` and no `action`:

```json
{"id":1,"action":"post","topic":"sensors.temperature","data":21.5}
{"id":1}
```

## License

MIT license. Copyright Yves Goergen.
