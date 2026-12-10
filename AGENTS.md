# Unclassified.Messaging

Network messaging libraries for .NET (NuGet packages `Unclassified.Messaging`, `Unclassified.Messaging.Rmp` and `Unclassified.Messaging.JsonRpc`): a protocol-independent request-response transport core, the Routed Messaging Protocol (RMP) router and client built on it, and a JSON-RPC client and server. `JavaScript/` holds the RMP client for browsers and Node.js.

## Build & test

The libraries target .NET 9 and .NET 10. The solution is `Unclassified.Messaging.sln`.

```powershell
dotnet build Unclassified.Messaging.sln
dotnet test --project Unclassified.Messaging.UnitTests
dotnet test --project Unclassified.Messaging.UnitTests --filter "FullyQualifiedName~RmpRouterShould"
dotnet run --project DemoTcpServer
dotnet run --project DemoWebAppAsp
```

- `Directory.Build.props` sends all build output to `artifacts/` (`artifacts/bin/<project>/debug`, `artifacts/obj/...`), not to per-project `bin/obj`.
- The build is free of warnings; keep it that way.
- The libraries and the tests target `net9.0` and `net10.0`, the demo apps only `net10.0`. Library code must compile and behave the same on both runtimes, and `dotnet test` runs every test once per framework.
- Unit tests use MSTest on the Microsoft.Testing.Platform runner; see Unit test guidelines.
- Every build of a library also packs it as a NuGet package (`GeneratePackageOnBuild`). The package metadata is in each library's `.csproj`, and the `README.md` in each library's directory is packed as its package readme, so it must exist and describe the current state of that library. The root `README.md` gives an overview of the repository and how its parts fit together, and links to the library readmes. `Unclassified.NetRevisionTask` sets the version from the git history at build time; don't add a `Version` property.
- The demo apps set `PublishAot`, so publishing one also checks that the libraries work under Native AOT.

## Library constraints

- **.NET Native AOT compatible** (`IsAotCompatible=true` on each library). Do **not** introduce reflection, dynamic code, or anything that breaks trimming.
- Minimal or zero SBOM (besides .NET). The only package dependency of the libraries is `Microsoft.Extensions.Logging.Abstractions`.
- JSON goes through System.Text.Json with the source-generated contexts (`SourceGenerationContext.cs` in each library), and `JsonNode` for data of unknown shape. Never serialize with reflection.
- The RMP messages and handshake are public behaviour, shared by `RmpRouter`, `RmpClient` and `JavaScript/rmp-client.js` and described in `Unclassified.Messaging.Rmp/README.md`. A change to the protocol changes all of them in the same change.

## Projects

- **Unclassified.Messaging** (net9.0 and net10.0, AOT-compatible): the transport core with its abstractions (`Abstractions/`), the TCP and WebSocket transports (`Implementations/`) and `MessagingCore` (`Infrastructure/`).
- **Unclassified.Messaging.Rmp** (net9.0 and net10.0, AOT-compatible): `RmpRouter`, `RmpClient`, the topic buffers and the RMP message and handshake serialization. `Documentation/RMPv2-TODO.txt` (in German) is the design of the protocol: the message shapes of each action, planned proxy-based scaling and future work.
- **Unclassified.Messaging.JsonRpc** (net9.0 and net10.0, AOT-compatible): `JsonRpcClient` and `JsonRpcRouter` over TCP. The router does not dispatch requests to the application yet and answers each one with an error.
- **Unclassified.Messaging.UnitTests** (net9.0 and net10.0): the MSTest tests of all libraries; see Unit test guidelines.
- **DemoTcpServer** (net10.0): a router that listens on the TCP ports 11000 to 11099.
- **DemoWebAppAsp** (net10.0): an ASP.NET Core app that hosts a router on the WebSocket endpoint `/rmp`, with a cookie login and the HTTP endpoints `/topic/{topic}` to post to and read from topics. It serves `JavaScript/index.html` and `JavaScript/rmp-client.js` as embedded resources. `MyRouter` shows how to derive from `RmpRouter`.
- **DemoApp** (net10.0): load tests and experiments with many clients. The method named `Main` is the one that runs; the other variants are named `Main_<Variant>`.
- **JavaScript/**: `rmp-client.js` is the RMP client. In a browser it defines the globals `RmpClient` and `RemoteError`; in Node.js it is a module that requires the `ws` package. `rmp-client.min.js` and its source map are generated automatically in the background by Mini Web Compiler (`miniwebcompiler.json`); edit only `rmp-client.js`.

## Architecture

### Transport core

- **MessagingCore** runs either a client (`RunClient`, which reconnects until `Stop`, with a delay that grows by `ReconnectDelayFactor` with random jitter) or a server (`RunServer` over `IConnectionListener`s, or `RunServerConnection` for a connection that the application has accepted, such as an ASP.NET Core WebSocket). The protocol is provided through an `ISerializerFactory`, a `RequestHandler` and an optional `ConnectionHandler`.
- **Connection:** Each connection has a `ClientContext` (subclassed by a protocol through `ClientContextFactory`) and a read loop that splits the received bytes into messages. A connection first runs the handshake of its `IHandshakeSerializer`, if any, on a separate task that alternates between sending and waiting until `IsHandshakeComplete`. Then the `IMessageSerializer`, whose type the handshake may negotiate, frames and parses the messages. Every connection except one with `BypassLimits` (the in-process loopback) counts towards `MaxTotalConnections` and `MaxConnectionsPerClient`.
- **Requests and responses:** A received request runs its handler on the thread pool. Exceptions from the handler become error responses with a `RemoteError` code (`RemoteException` keeps its code, `ArgumentException` is `InvalidData`, `NotImplementedException` is `NotFound`, any other is `InternalError`). `SendWithResponse` keeps a `TaskCompletionSource` per message ID in `ClientContext.AwaitedResponses`; the read loop completes it through `TrySetResultAsync` and related methods (`Util/TaskExtensions.cs`), which run the awaiting code asynchronously, so that a caller's continuation never blocks the read loop. Responses still awaited when the connection closes fail with an `InvalidOperationException`.
- **Transports:** `Implementations/` has TCP, WebSocket and `BufferedConnection`, which wraps every connection unless `MessagingOptions.SendBufferMaxSize` is 0 and collects messages to send them together. `JsonMessageSerializer` frames JSON messages either as plain objects one after another, found by inspecting the content, or with a length prefix.

### RMP

- **RmpRouter** is the server. Clients `observe`/`unobserve` topics (glob patterns, `Util/Glob.cs`), `post` to topics (optionally `single`, `confirm`, targeted to a `user`), and send `abort`, `progress`, `ping` and `watchdog`; the router sends requested history in an `init` message. Each request type has a `protected virtual Handle<Action>` handler. Observe and post requests take `pubSubLock` (`Util/MultiStateLock.cs`) in different states, so that they never run at the same time, with priority for observes.
- **Extension:** `RmpRouter` is designed to be subclassed. Authentication, authorization, topic-buffer creation and post preprocessing are `protected virtual` hooks (see `DemoWebAppAsp/MyRouter.cs`). The authentication and authorization hooks are called through private `<Hook>Internal` wrappers that let a `LoopbackConnection` pass without asking the hook.
- **Topic buffers:** Posted items are kept per topic in `ITopicBuffer`s (default `MemoryTopicBuffer`, without a limit) so that observers can fetch past items by time or count. Items of posts with `confirm` are not buffered. Once the router is being disposed, it creates no more topic buffers.
- **In-process client:** `RmpRouter.GetClient()` returns an `RmpClient` connected through `LoopbackConnection`, without sockets. `RmpRouter.Post` runs a post through `HandlePost` with a `NullConnection`, as if a client had sent it.
- **RmpClient** is the .NET client. It keeps its observations and watchdog setting and restores them after a reconnect, and passes received posts to the handler of their topic, or to `PostHandler`.
- **JavaScript client:** `rmp-client.js` implements the same protocol and client behaviour (reconnect, restored observations, watchdog, send buffer) in JavaScript. A public method is documented by a `//` comment block above it that lists its parameters and its return value.

### Concurrency

Connection setup and teardown are highly concurrent: handshake completion can be reached from both the send and the receive path, a connection can close during the handshake, and posts can run while the router is being disposed. Be careful with locking and ordering in `MessagingCore`, `ClientContext`, `RmpRouter` and `RmpClient`, and cover race fixes with a regression test.

## C# coding guidelines

### Format

- Tabs for indentation.
- File-scoped namespaces.
- Braces around a single-line body of an `if` statement are optional, but if any branch needs or has braces around the body, add them to all other branches as well. Always add braces around the body of other statements (loops, locks etc.).
- Wrap a method chain such as a LINQ query before each `.`, with one call per line, indented one level deeper than the statement. A short chain may stay on one line.
  ```csharp
  var observers = server.ServerClients.Values
  	.Cast<RmpClientContext>()
  	.Where(c => c.IsObserving(topic))
  	.ToList();
  ```
- Wrap a conditional expression after `?` and `:`, so that both stay at the line ends like other operators. A chained conditional starts on a new line and puts each condition with its result on one line, with the fallback last.
  ```csharp
  RemoteError code =
  	ex is RemoteException remoteException ? remoteException.Code :
  	ex is NotImplementedException ? RemoteError.NotFound :
  	RemoteError.InternalError;
  ```

### Naming

- Name a boolean member, parameter or local as a statement, usually with `Is`, `Has` or `Use` (`IsHandshakeComplete`, `AreResponsesClosed`).
- Name tuple elements in PascalCase, like properties: `(string Confirmation, IIdentity? Identity)`.
- Name a method that raises an event `Raise<Event>`. Name an event handler method `Handle<Source><Event>`, or `Handle<Event>` if the class handles that event from a single source only, and name its parameters `sender` and `args`. This includes the `protected virtual` hooks of `RmpRouter` and `RmpClient` that handle a request or a connection callback (`HandlePost`, `HandleConnection`); a hook that does something else is named after what it does (`ValidateClientHandshake`, `PrepareObservation`). Only an override of an `On<Event>` method that a base class outside this repository defines keeps that name. A method that its own class calls to process received data is named `Process<...>` (`ProcessMessage`), so that `Handle<...>` stays reserved for event and callback handlers.
- Don't add the `Async` suffix to new asynchronous methods. Use it only to tell an asynchronous method from a synchronous one with the same name, or where an interface or base class prescribes it (`DisposeAsync` of `IAsyncDisposable`).

### Language

- `Nullable` and `ImplicitUsings` are enabled in all projects, each in its own `.csproj`; set them in new projects as well.
- Use the explicit language type keyword instead of `var` for simple types.
- Use `""` instead of `string.Empty`.
- Anchor a match of a whole string with `\z`, not `$`, which also matches before a final `\n`. Match ASCII digits with `[0-9]`, not `\d`, which matches any Unicode digit that `int.Parse` rejects.
- Catch specific exceptions. A broad handler (`catch (Exception)`, bare `catch` or an empty catch block) must not hide an exception without a discoverable reason: it logs the exception, handles it in an obviously proper way, e.g. by reporting an error result to the caller, or has a comment that says why the exception is ignored. A log call needs no additional comment. Rethrow with `throw;`, or wrap the caught exception as `InnerException` of a new one. Throw the most specific exception type that applies, e.g. `ArgumentNullException` rather than `ArgumentException`, and `UnreachableException` for a case that cannot happen.
- Never drop a `Task` unobserved: its exception would go unnoticed, or end the process if it escapes an `async void` method. Await or return it; a test that calls an asynchronous method is itself declared `async Task`. Work that runs in the background without being awaited is passed to `Forget(logger)` (`Util/TaskExtensions.cs`), which logs its exception.
- In the libraries, await with `ConfigureAwait(false)`; CA2007 is enabled as a warning there by each library's `.editorconfig`.

### Structure

- Prefer early returns over nested conditions: handle invalid and trivial cases first and keep the main path at the lowest indentation level.
- Keep a member within 100 lines from its declaration to its closing brace; the XML doc comment above it does not count. About 50 lines fit on one screen and are the better size. A member that a task adds or makes longer must stay within the limit, so the task splits it: extract coherent parts into methods that return what they compute rather than set the caller's variables, so that every assignment stays visible in the caller.
- Group members in the existing `#region` blocks (`Private data`, `Constructors`, `Public members`, ...) and put new members into the matching one. `#endregion` repeats the region name.
- A file holds one main type and is named after it. An interface whose only implementation is the main type may precede it in the same file. Small types that belong to the main type, such as its `EventArgs` classes and the enums of its properties, go into the same file below it, or nested in it (`RmpMessage.Actions`).
- Split a large class that serves several domains into partial class files named `<Class>.<Domain>.cs`. The main file `<Class>.cs` keeps the constructor and the fields and helpers that several parts share; a field or helper that only one part uses goes into that part's file.
- The first member of an enum is its default value: `None`, `Unknown` or the natural initial state, such as `Off`.

### Messages

- Write log messages as message templates with named placeholders in PascalCase, never with string interpolation, and without a trailing period. A log message is a single statement: join a second part with a comma or semicolon instead of starting a new sentence. Refer to an entity by its name in escaped quotes (`"Client \"{UserName}\" observes topic \"{Topic}\""`).
- Write exception messages as a short sentence that names the problem and ends with a period: `"Missing topic."`, `"The client was already started."`. An exception message is sent to the remote side in an error response, so it must not contain anything that the other side must not see.

## JavaScript coding guidelines

- Tabs for indentation, double quotes for strings and a semicolon after each statement. Use a template literal for a string with embedded values.
- An opening brace stays on the line of its statement. `else`, `catch` and `finally` start a new line after the closing brace. Braces around single-line bodies follow the same rules as in C#.
  ```js
  if (confirmation === "OK") {
  	isHandshakeComplete = true;
  	onConnected();
  }
  else {
  	console.error("Negative handshake confirmation:", confirmation);
  	webSocket.close();
  }
  ```
- Declare variables with `let`. Use `const` only for values that are constant by meaning, such as limits, sizes and the protocol's action names (`const actionObserve = "observe";`), not for every variable that happens not to be reassigned.
- Compare with `===` and `!==`. The only loose comparison is `== null` / `!= null`, which tests for both `null` and `undefined`. Where values of different types have to be compared, such as an option that the caller may pass as a string, convert one of them explicitly (`+options.startCount`) instead of relying on `==`. Use `?.` and `??` for values that may be missing.

## General coding guidelines

- Code symbols (classes, functions, variables etc.), log messages (`ILogger`) and exception messages in English only.
- When adding new methods/functions, sections or similar to a set where existing entries are sorted in alphabetical order, also insert new elements in alphabetical order. When renaming elements, move them to maintain the sort order.
- Never use EN-DASH (U+2013), EM-DASH (U+2014) or MINUS (U+2212) in code comments; find other ways to phrase it, e.g. using colon, semicolon or a new sentence and use a regular hyphen for maths or exceptional cases.
- Keep lines within 100 chars, counting a tab as 4 columns. Go past that only where a break would hurt readability or deviate from similar lines nearby, and rarely past 120. An auto-property declaration such as `public Type Name { get; set; }` stays on one line even when it is longer: once it is wrapped, the formatter requires the accessor braces on lines of their own, which is worse.
- When wrapping calls, either move all call arguments together on the next line, or move each argument on its own line. Never place more than one argument in a line where all arguments span multiple lines. When wrapping arguments, always wrap the first argument and don't keep it on the line with the method name. Only deviate from this rule for groups of adjacent short arguments that belong together, e.g. coordinates with x and y, or maps with key and value, and where the line length limit is not exceeded.
- Files use CRLF line endings unless LF endings are necessary (e.g. for Bash scripts), and `.gitattributes` disables git's line ending normalization, so write new and edited files with CRLF. A tool that can only write LF endings needs a conversion of each file it creates to CRLF, e.g. with a short PowerShell command, keeping UTF-8 without BOM; edits keep a file's existing endings.
- Files use UTF-8 encoding without BOM.

## Comment policy

- Comments in English only.
- Wrap comments at 100 chars, with tab indentation of 4 columns, if the comment is multiple lines long. Single-line comments up to 120 chars are acceptable inside a body. Exceeding that makes side-by-side comparisons harder to read.
- Preserve existing comments verbatim unless your own change makes them incorrect.
- Don't compare with a previous version of the code, only mention what is there now.
- When mentioning a code symbol (e.g. an enum flag like "Complete" in PascalCase) that happens to be an adjective or other existing word, preserve the symbol's casing for differentiation.
- Magic values:
	- A literal a reader cannot name gets its name, not a sentence: `0x7b   // '{'`. If the value appears in several places, consider giving it (and related values) a named constant instead of a comment.
	- A literal needs a reason only when a reader cannot tell from nearby code whether it is right: a margin or timing threshold, a value that must match something outside this file, or an exception carved out of a range.
	- A size or count whose only job is to fit its content needs neither; if it is wrong, the result shows it.
	- When the non-obvious part is the approach rather than the number, that is a rejected alternative, not a magic value.
- When you find a comment that already disagrees with the code, treat it as a bug to report, not a wording problem to fix silently. Possibly the code is wrong.
- When you find commented-out code that would need to be updated with your changes, report it.
- Do not invent a rationale to fill a comment; if the reason is unknown, state only what is known.

### Comments inside a body

- Only comment code whose purpose isn't obvious from naming.
- One short line per comment; no full sentences, no trailing periods.
- A comment that carries a reason rather than a label may run longer and be written as sentences, with normal punctuation.
- Never restate what the code does ("// increment counter").
- Don't add comments to code that had none, unless the logic is non-obvious.
- A comment explaining an absence has nothing to attach to, so it has to be phrased as a statement about what is there.
- Put three spaces between code and a trailing `//` comment on the same line.

### Function and class header comments

- Open with one short line, phrased so that someone scanning search results can tell whether it is relevant to them:
	- third person without a subject for anything that acts (`Sends a post request to the router and waits for the response.`) or defines (`Defines message framing methods.`)
	- a plain noun phrase for anything that only holds a value (`The payload data or parameters for this post call.`)
- Use one of the two forms throughout a type; do not mix `Gets or sets the ...` and `The ...` for properties in the same class. In an existing type, keep the form it already uses (most types here use `Gets the ...` or `Gets or sets the ...`).
- Add more only where a reader needs it in order not to break the code, and cannot get it from the code itself or its immediate surroundings (examples below). Having nothing to add is the normal case.
	- an ordering constraint
	- an invariant
	- coupling to something in another file
	- a protocol detail
	- an approach that was tried and does not work
	- why something a reader would expect to find is deliberately absent
- Prefer explaining why over what. The test is whether a reader could recover the sentence at a glance from the body itself; if they could, cut it.
- When adding or changing a public, protected or exported member, give it a comment that at least states what it does. Also describe private members where it provides value and cannot easily be derived from the code. Prefer a more descriptive name over a simple description, e.g. `awaitedResponses` instead of `responses` with a comment stating "the responses that are awaited".

#### Function and class header comments in C#

- Use XML doc comments with a `<summary>` element for the most important part and an optional `<remarks>` for details or the why. `<param>` and `<returns>` may be omitted if obvious from the names; but must be complete if used. An `async Task` method without a true return value needs no `<returns>`. Keep `<param>` tags and contents in one line and indent wrapped lines with two spaces. Use `<para>` for longer remarks.
- In XML doc comments, refer to types and members with `<see cref="..."/>` and to parameters with `<paramref name="..."/>` (or `<typeparamref name="..."/>`), so the references follow renames.
- The libraries generate their XML documentation file (`GenerateDocumentationFile`), so the build warns about a public or protected member without a doc comment (CS1591), an ambiguous or unresolved `cref` (CS0419, CS1574) and a `<param>` tag that does not match the parameters (CS1572, CS1573). A change adds none of these warnings to the members it touches.

#### Function header comments in JavaScript

- Put a function's header comment as `//` lines directly above the function, not as JSDoc, worded as the comment policy says for header comments. Describe a parameter that needs it on a line of its own as `name: description` or `name (type): description` (with common types: bool, int, float, string, object, array, function, any, or a class name such as `Date`). Where different types are accepted, put the name on a line of its own and each type with its description on an indented line below it. The properties of an options object follow their parameter as `- name (type): description` lines.
  ```js
  // Reports an event to the diagnostic callback.
  //
  // name (string): The event name.
  // detail (object): Additional data about the event. Optional.
  function diagnostic(name, detail) {
  ```

## Unit test guidelines

### Projects and naming

- Unit tests live in `Unclassified.Messaging.UnitTests/` (MSTest), for all three libraries. A test class is named `XxxShould` after the type whose behaviour it shows.
- A test where the operation reports to its caller that it did not do what was asked (it throws, returns an error result or `false` from a `Try` method, or the other side answers with an error response) goes into a second class `XxxShouldFailTo` next to it. Its method name is the attempted operation with the condition that prevents it, completing that sentence (`RmpRouterShouldFailTo.ObserveExclusivelyWithPattern`), not the check that detects it. A type gets an `XxxShouldFailTo` class only when it has such tests. Such a test may also check that the operation changed nothing.
- A test where the type declines, ignores, skips or limits something without reporting it shows ordinary behaviour and stays in `XxxShould`, named with the verb of the outcome (`AcceptPostOnceDisposedWithoutKeepingIt`). What a failed operation actively does besides reporting the failure, such as closing the connection, is also a behaviour of its own in `XxxShould`.
- Each `[TestMethod]` covers exactly one behaviour. Name it in concise PascalCase that completes the `XxxShould` sentence, without articles unless the name would be misread without them (`FailPendingConfirmedPostWhenDisposed`, not `FailThePendingConfirmedPostWhenItIsDisposed`).
- A behaviour is what the code must do on one input or event, with all its required effects, which a test may check with several assertions. Parts of a test that depend on conditions of their own, which could each be varied and tested apart, belong into tests of their own.
- A test file mirrors the namespace of the type under test, with `UnitTests` after `Unclassified.Messaging`, and the directory follows the namespace: `MessagingCore` (namespace `Unclassified.Messaging.Infrastructure`) is tested in `Unclassified.Messaging.UnitTests/Infrastructure/MessagingCoreShould.cs`, namespace `Unclassified.Messaging.UnitTests.Infrastructure`, and `Glob` (namespace `Unclassified.Messaging.Rmp.Util`) in `Unclassified.Messaging.UnitTests/Rmp/Util/GlobShould.cs`. Split a large test class into partial class files by domain, like other classes.
- A type whose tests would make one class too large, or that has tests with a different setup, may have one test class per entry point or domain, named `<Type><Domain>Should`. Tests of a client and a router working together are named after that combination (`RmpClientRouterShould`).
- Variants of one behaviour are `[DataRow]`s of one test method, or `[DynamicData]` where several tests share the rows, not separate methods.
- Separate arrange, act and assert by blank lines.
- A test method has a one-line `<summary>` that says what it checks ("Checks that ..."), and may add what its name cannot say. A test class has a one-line summary on its main part, and `<remarks>` where a reader needs them to understand its setup.

### Assertions

- Assert only with the `Assert` class, never with `CollectionAssert` or `StringAssert`: `Assert` has the string checks (`StartsWith`, `EndsWith`, `Contains`, `MatchesRegex`) and the collection checks.
- Write the expected elements of a collection as a collection expression: `Assert.AreSequenceEqual(["abc"], receivedTopics)`. `AreSequenceEqual` compares in order, or in any order with `SequenceOrder.InAnyOrder`, and accepts any sequence as the actual value, so it needs no `ToArray()`. Use it for every collection whose elements compare by `Equals`, such as strings and numbers.
- Use `Assert.AreEquivalent` only to compare structured objects by content, such as an `RmpMessage` or a list of `PostItem`s, which have no value equality. It compares in order and deeply: it recurses into public properties and fields, nested collections and dictionaries, and ignores an `Equals` override that comes without `IEquatable<T>`. Don't use it for collections of values: it is ambiguous with its span overloads when the actual value is an array, and it has no option to ignore the order.
- Assert an expected exception with `Assert.ThrowsExactly<T>` (or `ThrowsExactlyAsync<T>`), which returns the exception for further checks of its message. The exact type is part of the behaviour that callers rely on (`RemoteException` with its `Code`). Use `Assert.Throws<T>` only where the code under test promises a base type and leaves the derived type open.
- Use the most specific assertion method for the expectation (`IsFalse`, `IsNull`, `HasCount`, `IsEmpty`, `Contains`, `IsLessThan`, `EndsWith` etc.) rather than `Assert.AreEqual` or `Assert.IsTrue` with a computed value, so that a failure reports the actual value and the MSTest analyzers raise no suggestion.

### Where test knowledge goes

- This file only holds what applies to more than one test class. A detail of one test helper goes into the helper's header comments, and a detail of one test class into its `<remarks>`.

### Test project setup

- The libraries make their internal types visible to the test project with `InternalsVisibleTo` (in each library's `.csproj`), so tests call them directly instead of making them public.
- Run the tests with `dotnet test --project Unclassified.Messaging.UnitTests`. `global.json` selects the Microsoft.Testing.Platform runner, so the test project must keep `EnableMSTestRunner`.
- A test class that needs its `TestContext` declares the property `public TestContext TestContext { get; set; }` in its main file, not as a constructor parameter. The property follows the fields and precedes the constructor and the other members. In a file that groups its members in `#region` blocks, it goes into a `Properties` region, after the `Private data` region if there is one. MSTest sets the property on each new instance of the class before it runs the test. Pass `TestContext.CancellationToken` only to a parameter that means "stop waiting", never to `abortCancellationToken`, which aborts the observers of a confirmed post.

### Test doubles

- Use real collaborators, not a mocking library. Where a test needs to observe or replace a collaborator, a small helper derives from the real type or implements the real interface: `MessagingCoreShould` drives `MessagingCore` through a scripted `IConnection` and handshake serializers, and `RmpRouterShould` derives routers that observe their topic buffers.
- A router test connects its clients in-process through `RmpRouter.GetClient()`, so it needs no sockets and no ports. The in-process connection cannot reconnect, so a test of a reconnect connects over TCP on the loopback interface (`RmpClientShould.RequestSameHistoryPeriodWhenRestoringObservation`). Such a test starts the router on port 0 and uses the port that `StartServer` returns, so that parallel tests never compete for a port.
- Keep shared test setup in helpers in a `TestSupport/` directory of the test project, namespace `Unclassified.Messaging.UnitTests.TestSupport`, which the test project imports globally once it exists. Test classes import static helper classes with `using static`.

### Timing and races

- A test never waits without a limit: it awaits with `WaitAsync` and a timeout of a few seconds, or with the cancellation token of its `TestContext`, so that a hanging connection fails the test instead of blocking the test run.
- A test of a race makes the critical order happen on purpose: a scripted collaborator holds one thread at the critical point until the other one has passed it (see `MessagingCoreShould`), instead of repeating the operation in the hope of hitting the race. Where that is not possible, the test says in its comment what it relies on (`RmpRouterShould.ConnectInternalClientWhenThreadPoolIsBusy`).

### Test data

- Feed the code under test its data the way it receives it in operation. Data that arrives by another path can have a different shape or timing, and the test would fail, or pass, for a reason that does not occur in operation.
- Send requests through a client or a connection, so that they pass the serialization and the handshake as in operation, unless the test is about a single handler.
- Show the values that the expected result depends on in the test itself, not only as a helper's default. Otherwise a change of the default breaks the test or, worse, lets it pass without checking anything.

### Shared state

- A test never depends on what an earlier test left behind: it creates the router, the clients and the connections it needs itself, and disposes them.
- Tests run in parallel per method (`MSTestSettings.cs`). Mark a test that changes static state or needs the thread pool for itself `[DoNotParallelize]`, on the line of `[TestMethod]`: `[TestMethod, DoNotParallelize]`.
- A test that changes static state restores it in `finally`, in addition to being marked `[DoNotParallelize]`, so that later tests see the original value.
