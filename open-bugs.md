# Open bugs

Suspected bugs in the libraries, and tests that cannot show a bug yet, found in a review of the
unit tests and while writing the tests. Each entry describes one bug so that it can be verified
and fixed in a session of its own.

**When a bug is fixed, remove its entry from this file.** If the verification shows that the
behaviour is intended or no bug, remove the entry as well and record the reason where a reader of
the code finds it, for example in the doc comment of the method. Add new suspected bugs as entries
in the same form.

How to work on an entry:

- Verify it first with a unit test that fails, following the unit test guidelines in AGENTS.md
  (`XxxShould` or `XxxShouldFailTo`, a deterministic anchor instead of a delay). The test stays as
  the regression test of the fix.
- Line numbers refer to commit c2ae407 and may have moved; the method names are reliable.
- A change of the RMP messages or handshake changes `RmpRouter`, `RmpClient`,
  `JavaScript/rmp-client.js` and `Unclassified.Messaging.Rmp/README.md` in the same change.
- The **Decision** of an entry was made by the maintainer and settles every open question of its
  notes; apply it without asking again. Where the decision and the notes differ, the decision
  applies.

## 1: Observe patterns can stall the router with catastrophic regex backtracking

- **Area:** `Glob.GetRegex` (Rmp/Util/Glob.cs:51), `RmpClientContext.IsObserving`, `RmpRouter.DispatchPostItem`
- **Severity:** High (security): any client can block all observe requests, without authorization.

`Glob.GetRegex` builds a `Regex` from the client's pattern without a match timeout. The router runs
it for every post against each observation, inside `pubSubLock`. A pattern such as
`*a*a*a*a*a*a*a*a*b` (each `*` becomes `[^.]*`) backtracks exponentially on a topic without a dot.

Steps to reproduce:
1. A client observes `*a*a*a*a*a*a*a*a*b`.
2. Any client posts to a topic of 60 `a` characters.

Expected: the post is dispatched in milliseconds. Actual: a single match ran for more than 10 s
in the review (6 wildcards took 4 s); during that time the post holds `pubSubLock`, so every observe
request waits.

Notes for the fix: give the regex a match timeout or `RegexOptions.NonBacktracking` (check that it
supports the generated pattern and Native AOT), and decide how a timed-out match counts. In the same
method, the generated pattern ends with `$`, which also matches before a final `\n`; AGENTS.md asks
for `\z`.

**Decision:** `Glob.GetRegex` creates the regex with `RegexOptions.NonBacktracking`, which matches in
linear time, supports every construct that `GetRegexPattern` emits (no backreferences or
lookarounds) and works under Native AOT. No match timeout, so there is no timed-out match to
interpret. `GetRegexPattern` ends the pattern with `\z` instead of `$`. Add a `GlobShould` test
that the pattern from the steps above rejects a topic of 60 `a` characters within a short
`WaitAsync` limit, and a row that a topic with a final `\n` does not match.

## 2: RmpRouter.Post throws KeyNotFoundException from its abort callback

- **Area:** `RmpRouter.Post` (RmpRouter.cs:1094-1099)
- **Severity:** Medium: an exception from the caller's own abort token.

The callback registered on `abortCancellationToken` reads
`clientContext.PostAbortCtsById[(int)request.Id]` with the indexer. The entry does not always exist:

1. The token is already cancelled when `Post(confirm: true, abortCancellationToken: ...)` is
   called. `Register` runs the callback at once, before `OnPost` has added the entry, so `Post`
   throws `KeyNotFoundException`.
2. `PreProcessPostItem` discards the item, so `OnPost` never adds the entry. Cancelling the token
   while `Post` runs throws.
3. The token is cancelled after `OnPost` has released the post (`ReleasePost`) but before `Post`
   disposes the registration. The exception is thrown on the thread that cancels the token.

Expected: an abort for a post that has no observers to abort does nothing. Actual:
`KeyNotFoundException`.

Notes for the fix: use `TryGetValue`, and handle a disposed CTS like `OnAbort` does. Case 1 can be
tested directly with a cancelled token.

**Decision:** as in the notes: the callback looks the entry up with `TryGetValue`, does nothing
when there is none, and ignores an `ObjectDisposedException` of the CTS like `OnAbort`. Regression
test of case 1 in `RmpRouterShould` (the abort is not reported as a failure, so not `ShouldFailTo`).

## 3: Confirmation timeouts below one second are rejected, fractions are cut off

- **Area:** `RmpClient.Post` (RmpClient.cs:658), `RmpRouter.Post` (RmpRouter.cs:1083), `RmpRouter.ValidatePostRequest`, `RmpMessage.Timeout`
- **Severity:** Medium: an API that takes a `TimeSpan` silently changes it.

Both methods send `(int?)timeout?.TotalSeconds`. A timeout of 500 ms becomes 0, which the router
rejects with "Confirmation timeout must be a positive number."; 1.9 s becomes 1 s.

Expected: the timeout is honoured as given, or a value the protocol cannot express is rejected
with a clear message by the client. Actual: sub-second timeouts fail with a misleading router error,
other values are truncated.

Notes for the fix: the protocol field `timeout` is in whole seconds (README, RMPv2-TODO.txt). Either
round up to whole seconds on the client side, or change the protocol to milliseconds or fractional
seconds in all implementations at once. The range check in `ValidatePostRequest` depends on the
unit.

Missing tests, left out until the unit is decided: `RmpRouterShouldFailTo` has no rows for a
timeout of 0, a negative timeout and one above the maximum (`ValidatePostRequest`), and
`RmpClientShouldFailTo` none for a sub-second timeout.

**Decision:** the protocol stays in whole seconds. `RmpClient.Post` and `RmpRouter.Post` round a
`TimeSpan` up to whole seconds (500 ms becomes 1 s, 1.9 s becomes 2 s) and throw
`ArgumentOutOfRangeException` for a zero or negative timeout and one beyond what the router
accepts, before anything is sent. Document the rounding in the `<param>` of both methods and in the
README. `rmp-client.js` already takes seconds; leave it. Add the missing tests listed above: the
router rows for 0, negative and too large in `RmpRouterShouldFailTo` (sent as raw requests, since
the clients now reject them), the client rows in `RmpClientShouldFailTo`, and a test in
`RmpClientShould` that a sub-second timeout is sent as 1.

## 4: An observation whose restore fails is lost for good

- **Area:** `RmpClient.RestoreObservations` (RmpClient.cs:758-787), `RmpClient.Observe`
- **Severity:** Medium: an observation silently disappears after two reconnects in a row.

`RestoreObservations` clears `desiredObservations` before it sends the observe requests, and only
a successful `Observe` adds an entry back. If the connection drops again during the restore, or the
router rejects a request, that observation is not restored on any later reconnect either.

Steps to reproduce: observe a topic over TCP, drop the connection, and let the router reject or
drop the first restore request (e.g. a router subclass whose `OnObserve` closes the connection
once); after the next reconnect the observation is missing.

Expected: an observation stays desired until it is unobserved. Actual: it is forgotten after one
failed restore.

Notes for the fix: keep the entries and replace each one only when its restore succeeds (the
handle changes); mind the handle as dictionary key. Check `ConnectionState.PartiallyRestored`.

**Decision:** an observation stays desired when its restore fails because the connection dropped
(or for any other reason than an answer from the router), and is retried on the next reconnect. It
is dropped only when the router answers the restore request with an error response
(`RemoteException`, e.g. a denied authorization); then the client logs a warning with the topic and
the error. The client reports `ConnectionState.PartiallyRestored` as today whenever any restore
failed; no new API. Keep the entries during the restore and replace each one under its new handle
when its restore succeeds. Apply the same behaviour to `restoreObservations` in `rmp-client.js`,
which clears `desiredObservations` the same way.

## 5: An "unawaited response" error can fail an unrelated request of the other side

- **Area:** `MessagingCore.HandleResponse` (MessagingCore.cs:1025-1065)
- **Severity:** Medium: a pending request fails with an error that belongs to another request.

Each side numbers its own requests, and a response carries the requester's ID. When a response
arrives that is no longer awaited, the receiver sends an error with that same ID. The other side
matches it against its own pending requests.

Steps to reproduce: the router's confirmed post to observer client C times out on the router side
(ID N in the router's numbering). C's handler answers later. The router sends `UnawaitedResponse`
with ID N, and C fails its own pending request N, e.g. a long confirmed post, with a
`RemoteException`.

Expected: an error about a response never fails a request of the receiver. Actual: it does when
the IDs collide.

Notes for the fix: an error about a response cannot be told from an error response by the message
alone. The JavaScript client ignores unawaited responses and sends nothing back
(rmp-client.js:963-988); doing the same in `MessagingCore` would also fix the next entry. This is a
protocol behaviour, see the note at the top. `MessagingCoreShould` has no test of how an unawaited
response is handled yet; add one together with the fix.

**Decision:** `MessagingCore.HandleResponse` sends nothing back for a response or an error
response that is not awaited, and logs it at Debug level, like `rmp-client.js` already does. This
applies to RMP and JSON-RPC alike. Fix this entry and entry 6 in one change. Document in the README
of `Unclassified.Messaging` (and the RMP README where it describes errors) that an unawaited
response is ignored. Test in `MessagingCoreShould` that an unawaited response and an unawaited
error response are answered with nothing and leave a pending request of the receiver with the same
ID untouched.

## 6: UnawaitedResponse errors bounce between the two sides forever

- **Area:** `MessagingCore.HandleResponse` (MessagingCore.cs:1042), `RmpMessage.SetError` and `GetException` (RmpMessage.cs:297-339)
- **Severity:** High: an endless message loop that keeps both sides busy until disconnect.
- **Status:** found by reading the code, not reproduced yet.

`HandleResponse` answers an unawaited error response with an `UnawaitedResponse` error, unless the
received error already is one, to avoid a loop. But `SetError` has no name for
`RemoteError.UnawaitedResponse` and writes `"UnawaitedResponse"`, and `GetException` maps that
unknown name to `RemoteError.Unknown`. The guard never applies: each side answers the other's
`UnawaitedResponse` error with a new one, as long as neither side awaits that ID.

Steps to reproduce: a confirmed post with a timeout of 1 s to an in-process observer whose handler
answers after the timeout (`RmpRouterShould.AbortObserverThatAnswersLate` does this). Count the
messages that the client receives after the post has returned, e.g. with a receive handler or a
trace logger.

Expected: at most one `UnawaitedResponse` error. Actual (by reading): an unbounded exchange.

Notes for the fix: see the previous entry. If the errors stay, add the name to `SetError` and
`GetException` (and to the JavaScript client); `RemoteError.cs` notes that both must be updated.

**Decision:** fixed together with entry 5: nothing sends an `UnawaitedResponse` error any more.
Remove the member `RemoteError.UnawaitedResponse` (a deliberate breaking change of the public enum)
and every use of it, including any mapping in the serializers of RMP and JSON-RPC and in
`rmp-client.js`. An `"UnawaitedResponse"` error from an old peer then maps to `RemoteError.Unknown`
and, being unawaited itself, is ignored, so no loop can arise. Mention the removal in the release
notes or README where breaking changes are listed, if there is such a place.

## 7: RmpClient reads its handler dictionaries without a lock

- **Area:** `RmpClient.CallPostHandler` (RmpClient.cs:955, 960), `RmpClient.OnConnection` (RmpClient.cs:729-730)
- **Severity:** Medium: a race that can corrupt a `Dictionary` or throw.

`CallPostHandler` reads `postHandlers` and `existHandlers` without a lock, and `OnConnection`
clears them without a lock on disconnect. `SendObserveRequest`, `RestoreHandler` and `Unobserve`
write them under a lock. A post that arrives while `Observe` or a restore adds a handler is a
concurrent read and write of a `Dictionary`.

Expected: all accesses are synchronized. Actual: two of them are not.

Notes for the fix: lock in both places. A deterministic test is hard; per AGENTS.md, a test of a
race forces the order or states what it relies on.

**Decision:** as in the notes: `CallPostHandler` and `OnConnection` take the same locks as the
writers; the handler is looked up under the lock and called outside of it. If no test can force the
order without a library hook, the fix goes without a race test, and the commit message says why.

## 8: MemoryTopicBuffer handles items with the same time inconsistently

- **Area:** `MemoryTopicBuffer.Add` and `FindTimeInsertIndex` (MemoryTopicBuffer.cs:50-82, 141-169)
- **Severity:** Medium: lost items and incomplete history.

- `Add` appends an item whose time equals the newest item's time, but further back an item with
  an equal time overwrites the existing one, so data is lost depending on the order of arrival.
- With such duplicates, `FindTimeInsertIndex` returns whichever duplicate the binary search hits.
  Items at the times [t1, t1, t2] and `GetItems(startTime: t1)` return only the second t1 item and
  the t2 item.

Equal times are realistic: times are transferred in milliseconds (`RmpMessage.SerializeDateTime`),
and clients can set the time explicitly.

Expected: all items are kept, and a start or end time includes all items at that time. Actual: see
above.

Notes for the fix: decide whether equal times may coexist (probably yes) and use a lower-bound and
upper-bound search. `MemoryTopicBufferShould` has the query tests to extend.

**Decision:** the time is the key of an item in a `MemoryTopicBuffer`: equal times do not coexist.
`Add` replaces the existing item of the same time wherever it is, including the newest item
(today an equal time to the newest is appended). Since times are then unique, the binary search
finds the only item of a time, and a start or end time includes it. Document the key semantics in
the class summary or `Add` (and in `ITopicBuffer.Add` if it states the contract). Tests in
`MemoryTopicBufferShould`: an item with the newest item's time replaces it, an item with an older
existing time replaces that one, and `GetItems` with a start and an end time equal to item times
includes those items.

## 9: MessagingCore.Stop fails pending responses with the wrong exception

- **Area:** `MessagingCore.Stop` (MessagingCore.cs:385-417), `RmpRouter.NotifyObserver`
- **Severity:** Low: a documented exception type is not kept.

`Stop` cancels the awaited responses of all server clients (`TrySetCanceledAsync`) and clears the
dictionary, so they fail with `TaskCanceledException`. The README ("Error handling") and AGENTS.md
promise an `InvalidOperationException` when the connection closes before the response arrives,
which `OnConnectionClosed` implements. In `NotifyObserver` the cancellation falls through to the
generic `catch` and becomes an `internalError` result.

Expected: `InvalidOperationException`, as for any other closed connection. Actual:
`TaskCanceledException`.

Notes for the fix: let `Stop` close the connections and leave the pending responses to
`OnConnectionClosed`, or fail them with the same exception there.

**Decision:** pending responses fail with the same `InvalidOperationException` as in
`OnConnectionClosed`, through one shared helper, so that both paths cannot diverge again. Whether
`Stop` calls the helper itself or leaves it to `OnConnectionClosed` is up to the implementation, as
long as no pending response stays incomplete after `Stop`. Test in `MessagingCoreShould` that a
pending `SendWithResponse` fails with `InvalidOperationException` when the server stops.

## 10: Topic buffers for registered topics are created but never registered or disposed

- **Area:** `RmpRouter.InitializeObserver` (RmpRouter.cs:1162-1205)
- **Severity:** Low: leaked buffers and repeated creation, only with registered topics or patterns.

`InitializeObserver` creates weak buffers for `registeredTopics`, `registeredTopicPatterns` and
`GetAvailableTopics` with `CreateTopicBuffer` directly. They are never added to `topicBuffers`, so
they are never disposed, are created again for every observe request, and ignore
`isTopicBufferCreationStopped` during disposal. The doc comment of `registeredTopics` says the
buffer "will be created", which suggests it should become the topic's buffer.

Expected: such a buffer is created once through `GetOrCreateTopicBuffer` and disposed with the
router. Actual: see above.

Notes for the fix: a router subclass that registers a topic and counts creations and disposals of
its buffers shows it (see `DisposalTrackingRouter` in `RmpRouterShould`).

**Decision:** `InitializeObserver` gets these buffers through `GetOrCreateTopicBuffer(topic,
weak: true)` for registered topics, registered topic patterns and `GetAvailableTopics` alike, so
each becomes the topic's buffer, is reused by later observers and posts, is disposed with the
router and is not created during disposal. Weak mode stays: in practice a buffer that has to be
created for an observer is a storage-backed one, never the default implementation. Correct the doc
comment of `registeredTopics` to say that the buffer is created in weak mode, like the one of
`registeredTopicPatterns`.

## 11: An observer that requires an authorization gets no init message

- **Area:** `RmpClientContext.Observe` (RmpClientContext.cs:102)
- **Severity:** Low, may be intended in part.

`Observe` skips `InitializeObserver` when the observation has `requireAuth`, so the observer gets
no init message at all, not even an empty one. The README says the handler is called once with the
history, "an empty list if there are none". Skipping the history items may be deliberate (the doc
comment of `RmpMessage.RequireAuth` says no history can be retrieved), but an observer that waits
for its init message waits forever.

Expected: an empty init message when history was requested. Actual: none.

Notes for the fix: decide the intended behaviour; then send an empty set, or document the
exception in the README and the doc comments.

**Decision:** when an observation with `requireAuth` requests history (a start or end time or
count), the router sends an init message with an empty item list, so that the observer's handler
is called once as the README promises. No history items are sent for it. Document in the README
and in the doc comment of `RmpMessage.RequireAuth` that such an observation gets an empty init.
Check that `rmp-client.js` handles the empty init like any other.

## 12: A restored observation does not request the same end of its history

- **Area:** `RmpClient.ObserveData`, `RmpClient.Observe`, `RmpClient.RestoreObservations` (RmpClient.cs:47-66, 373-388, 766-776)
- **Severity:** Low.

`ObserveData` keeps the relative start time and the start count, but neither `EndTime` nor
`EndCount`. An observation with an end time requests history up to now after a reconnect, and one
with an end count requests none after the end.

Expected: the restored request covers the same period as the original one, as for the start time.
Actual: the end is lost.

Notes for the fix: store the end like the start (relative to the request time). Extend
`RmpClientShould.RequestSameHistoryPeriodWhenRestoringObservation` or add a sibling test. Check the
JavaScript client for the same gap.

**Decision:** `ObserveData` stores the end time relative to the request time, like the start, and
the end count; the restore requests the same period shifted to the restore time. The JavaScript
client has the same gap (it stores neither `endTime` nor `endCount`) and gets the same fix.

## 13: Existence observations are never restored after a reconnect

- **Area:** `RmpClient.ObserveExists` (RmpClient.cs:421), `RmpRouter.OnObserve`
- **Severity:** Medium: documented restore behaviour does not work for existence observations.

`ObserveExists` stores the observation for the restore only if the response has a `Handle`. The
router answers an existence observe with `Added` only, without a handle, so the observation is
never stored and never restored. `RestoreObservations` has code for existence observations that
therefore never runs.

Steps to reproduce: a TCP client calls `ObserveExists`, the router drops the connection (see
`RequestRecordingRouter` in `RmpClientShould.Restore.cs`); after the reconnect, no observe request
with `existsTopic` arrives.

Expected: the existence observation is restored. Actual: it is not.

Notes for the fix: either the router returns a handle for existence observations (a protocol
change), or the client keys existence observations by topic. Check the JavaScript client.

**Decision:** no protocol change. The router keeps existence observations by topic without a
handle and unobserves them by topic, so `RmpClient` keeps its desired existence observations in a
separate collection keyed by topic, stores one on every successful `ObserveExists` with
`autoRestore` (whether `Added` is true or not), removes it in `UnobserveExists`, and restores them
after a reconnect. `rmp-client.js` stores them only when `response.added` is true; it gets the same
keying by topic and the same condition. The restore of existence observations follows the decision
of entry 4.

## 14: The parse error response is lost when the send buffer is on

- **Area:** `MessagingCore.RunConnection` and `HandleMessage` (MessagingCore.cs:731-760, 936-941), `BufferedConnection.Close`
- **Severity:** Low: the other side gets no explanation before the connection closes.

After a message that cannot be parsed, `HandleMessage` sends a `parseError` response and returns
false, and `RunConnection` closes the connection right away. With the send buffer on, which is the
default (`SendBufferMaxSize` 10000), the response is still in the `BufferedConnection`, and its
`Close` discards unsent data. `RmpClientContext.CloseAfterWatchdogTimeout` flushes before closing,
`RunConnection` does not.

Expected: the error response is sent before the connection closes. Actual: it is dropped.
`MessagingCoreShould.AnswerUnparsableMessageWithParseError` turns the send buffer off for this
reason.

Notes for the fix: flush before closing in `RunConnection`, or let `BufferedConnection.Close` send
what it holds; then the test can use the default options.

**Decision:** `RunConnection` flushes the send buffer before it closes the connection after a
message that cannot be parsed, like `CloseAfterWatchdogTimeout`. `BufferedConnection.Close` keeps
discarding unsent data for abrupt closes. `AnswerUnparsableMessageWithParseError` then uses the
default options.

## 15: Length-prefix framing parses incomplete messages

- **Area:** `JsonMessageSerializer.GetMessageLength` (JsonMessageSerializer.cs:83-91), `MessagingCore.RunConnection`
- **Severity:** Medium for JSON-RPC users of `JsonMessageFraming.LengthPrefix`; RMP uses plain framing.

For `LengthPrefix`, `GetMessageLength` returns `4 + length` as soon as the four prefix bytes have
arrived, even if the content has not arrived completely. `RunConnection` then takes the available
bytes as the message (`buffer.Take(length)`) and fails to parse it, which closes the connection.

Steps to reproduce: deliver a length-prefixed message in two reads, the second part after the
first was processed (`TestConnection` in TestSupport can do this).

Expected: no length until the whole message has arrived. Actual: a parse error and a closed
connection.

Notes for the fix: return -1 while `bytes.Count < 4 + length`. Also check that a huge prefix is
bounded by `MaxReceiveSize`.

**Decision:** as in the notes. If a prefix that announces more than `MaxReceiveSize` (when the
limit is set) is not already rejected, the connection is closed as soon as the prefix has arrived,
without waiting for the content, the same way as for any other message over the limit; a negative
length is a parse error.

## 16: Times given as ISO 8601 strings become local times

- **Area:** `RmpMessage.DeserializeDateTime` (RmpMessage.cs:450)
- **Severity:** Medium: wrong history selection on machines outside UTC.

A string time is parsed with `DateTime.Parse`, which converts a time with `Z` or an offset to the
local time zone and returns `DateTimeKind.Local`. All other times in the router are UTC, and
`DateTime` comparisons ignore the kind, so in a topic buffer such a time is off by the UTC offset.
`RmpMessageShould.ReadStringAsIsoTime` compares only the instant, so it passes either way.

Expected: a UTC `DateTime`. Actual: a local `DateTime`.

Notes for the fix: parse with `DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal`
and `CultureInfo.InvariantCulture`; then make the test check the kind as well.

**Decision:** as in the notes: a string without a zone is taken as UTC, and the result is always
`DateTimeKind.Utc`. `ReadStringAsIsoTime` checks the kind, with rows for `Z`, an offset and no
zone.

## 17: GetClient after disposal returns a disposed or never-connecting client

- **Area:** `RmpRouter.GetClient` (RmpRouter.cs:118-134), `RmpRouter.DisposeAsyncCore`
- **Severity:** Low, the intended behaviour is unclear.

After `DisposeAsync`, `GetClient` returns the disposed internal client if one was created before,
because `loopClient` is not reset. If none was created, it creates a new client whose loopback
connection the stopped server closes at once, and the client keeps trying to reconnect without
success until it is disposed.

Expected: probably an `ObjectDisposedException`. Actual: see above.

Notes for the fix: decide the intended behaviour first, then add a test in `RmpRouterShould` or
`RmpRouterShouldFailTo`.

**Decision:** `GetClient` throws `ObjectDisposedException` once `DisposeAsync` has started, whether
or not an internal client was created before; add `<exception>` to its doc comment. Tests in
`RmpRouterShouldFailTo` for both cases (`GetClientWhenDisposed` with a row for an earlier client).

## 18: A test of the observer loop can pass although the loop logs an error

- **Area:** `RmpRouterShould.EndObserverLoopQuietlyWhenObserverDisconnectsDuringPost`, `RmpRouter.NotifyObserver`
- **Severity:** Low: a weak test, not a library bug.

The test checks that no error is logged after the observer has disconnected during a confirmed
post. It waits a fixed 200 ms for the observer loop to end on the thread pool and then checks the
absence of errors. Under load, an `ObjectDisposedException` that is logged later still lets the
test pass, so it would not reliably catch a regression of the fix it covers.

Expected: the test waits for the end of the observer loop itself. Actual: it waits for a fixed time.

Notes for the fix: the end of the loop is not observable from outside. It needs a hook in the
router, e.g. a `protected virtual` method or an internal task that completes when
`NotifyObserver` returns, which the test can await with `WaitLimit`. Adding it is a library change.

**Decision:** add an internal hook to `RmpRouter` (an internal callback or task, visible to the
tests through `InternalsVisibleTo`) that signals when `NotifyObserver` returns; no public or
protected API. The test awaits it with `WaitLimit` instead of the fixed 200 ms and then checks that
no error was logged.

## 19: The cancellation of a lock waiter that was already let in is untested

- **Area:** `MultiStateLock.CancelWait` (the `!IsEntered` branch), `MultiStateLockShould`
- **Severity:** Low: an untested path of concurrency code, no known bug.

`LeaveAsync` can signal a waiter and switch the lock to its state just before the waiter's token
is cancelled. The waiter then does not enter, and `CancelWait` must switch the lock on to the next
waiting state, or the waiters of the other states would wait forever. Only the case where the
waiter is cancelled before it is signalled has a test
(`MultiStateLockShould.LetInLowerStateWhenHigherWaitIsCancelled`).

Expected: a test that forces this order and shows that a lower waiting state is let in. Actual:
none; the order depends on the thread pool.

Notes for the fix: per AGENTS.md, a race test makes the critical order happen on purpose. The
signalled continuation runs on the thread pool, so forcing it probably needs a hook in
`MultiStateLock` (e.g. an internal callback after the waiter is signalled), or the test must state
what it relies on.

**Decision:** add an internal callback to `MultiStateLock` that runs after `LeaveAsync` has
signalled a waiter and before the waiter enters. The test cancels the waiter's token in that
callback and shows that a waiter of a lower state is let in.
