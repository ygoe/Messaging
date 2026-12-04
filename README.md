# Unclassified.Messaging

Network messaging libraries for .NET: a transport core for request-response protocols, and the protocols built on it. The main one is the Routed Messaging Protocol (RMP), which combines publish/subscribe and remote procedure calls through a central router, with clients for .NET and JavaScript.

## Packages

| Package | Content |
|---------|---------|
| [Unclassified.Messaging](Unclassified.Messaging/README.md) [![NuGet](https://img.shields.io/nuget/v/Unclassified.Messaging.svg)](https://www.nuget.org/packages/Unclassified.Messaging) | Transport core for custom protocols |
| [Unclassified.Messaging.JsonRpc](Unclassified.Messaging.JsonRpc/README.md) [![NuGet](https://img.shields.io/nuget/v/Unclassified.Messaging.JsonRpc.svg)](https://www.nuget.org/packages/Unclassified.Messaging.JsonRpc) | JSON-RPC 2.0 client and server (early stage) |
| [Unclassified.Messaging.Rmp](Unclassified.Messaging.Rmp/README.md) [![NuGet](https://img.shields.io/nuget/v/Unclassified.Messaging.Rmp.svg)](https://www.nuget.org/packages/Unclassified.Messaging.Rmp) | RMP router and client |

The packages target .NET 9 and .NET 10, are Native AOT compatible, and are released together with the same version number.

## How it fits together

`Unclassified.Messaging` runs the connections over TCP or WebSocket: handshake, message framing, requests and responses, reconnecting. It knows no message format. A protocol package adds its messages, serializers and the API for applications on top of it.

RMP connects many clients through one router. An application hosts the router, either with its own TCP listener or on a WebSocket endpoint of an ASP.NET Core app, and can use it in-process. Clients connect with the .NET client from the same package or with the JavaScript client from this repository, and communicate by observing topics and posting to them.

## JavaScript client

`JavaScript/rmp-client.js` is the RMP client for browsers and Node.js (with the `ws` package). It implements the same protocol and client behaviour as the .NET client. `rmp-client.min.js` is its minified version. The methods and their options are described in the source file.

```js
const client = new RmpClient();
await client.connect("wss://example.com/rmp", true);   // true: reconnect automatically
await client.observe("sensors.temperature", {
	handler: (topic, item) => console.log(item.time, item.data)
});
await client.post("sensors.temperature", 21.5);
```

## Demo apps

- `DemoTcpServer`: an RMP router that listens on TCP ports.
- `DemoWebAppAsp`: an ASP.NET Core app that hosts an RMP router on a WebSocket endpoint, with a login, HTTP endpoints to post to and read from topics, and a web page that uses the JavaScript client.
- `DemoApp`: load tests that connect many clients to a router.

## Building

```
dotnet build Unclassified.Messaging.sln
dotnet test --project Unclassified.Messaging.UnitTests
```

## License

MIT license. Copyright Yves Goergen.
