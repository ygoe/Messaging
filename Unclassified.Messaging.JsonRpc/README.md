# Unclassified.Messaging.JsonRpc

[![NuGet](https://img.shields.io/nuget/v/Unclassified.Messaging.JsonRpc.svg)](https://www.nuget.org/packages/Unclassified.Messaging.JsonRpc)

A JSON-RPC 2.0 client and server over TCP for .NET, built on the transport core `Unclassified.Messaging`.

This library is at an early stage: the client can call methods on a server, but the server has no API yet to provide methods, and it answers every request with a "method not found" error (code -32601). It is also not covered by unit tests yet.

## Installation

```
dotnet add package Unclassified.Messaging.JsonRpc
```

The library targets .NET 9 and .NET 10.

## Client

`JsonRpcClient` connects to a server over TCP when it is created and reconnects after a lost connection until it is disposed.

```csharp
using System.Text.Json.Nodes;
using Unclassified.Messaging.JsonRpc;

await using var client = new JsonRpcClient("localhost", 5000);
await client.ConnectedTask;

JsonNode? sum = await client.Send("add", new JsonArray(1, 2));
await client.Notify("log", new JsonObject { ["text"] = "Hello" });
```

`Send` waits for the result of the method call, and throws a `RemoteException` for an error response. `Notify` sends a notification, which has no response.

Messages are sent as plain JSON objects one after another by default. The `messageFraming` parameter selects a 32-bit length prefix in network byte order before each message instead.

## Server

`JsonRpcRouter` listens for TCP connections on an IP address and port when it is created, and stops when it is disposed.

## License

MIT license. Copyright Yves Goergen.
