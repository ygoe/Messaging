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

## 20: An unobserve during the restore of the observation does not stop its restore [skipped]

- **Area:** `RmpClient.RestoreObservations`, `RmpClient.Unobserve`, `restoreObservations` and
  `unobserve` in `rmp-client.js`
- **Severity:** Low: a narrow race after a reconnect.

`RestoreObservations` clears the handle of every desired observation when a reconnect starts and
sets the new handle only when the restore response has been processed. `Unobserve` removes the
desired observation by the handle in the router's response. If the application unobserves a topic
while its restore is still in flight, the desired observation has no handle yet and is not removed;
the restore then gives it the handle, and the next reconnect restores an observation that was
unobserved. The same applies to an `Unobserve` whose response is processed before the client has
processed the earlier restore response, because both continuations run asynchronously.

Expected: an observation that was unobserved is never restored again. Actual: it can be restored
once more after the next reconnect.

Notes for the fix: `Unobserve` by topic could also remove desired observations of that topic whose
handle is not set yet, or the restore could check whether an unobserve of the topic happened since
it sent the request.

**Decision:** not fixed; the race is intended behaviour and gets documented, and the .NET client
gets an event that tells the application when the restore is done. The expectation above does not
apply. The race is one case of a general one: an `Observe` and an `Unobserve` of the same topic
that overlap, also both sent by the application, can leave the desired observations and the router
disagreeing, because the continuations of their responses run asynchronously in any order. The
client does not serialize overlapping contradicting requests; the application avoids the overlap by
awaiting the first request, and by not changing observations until the restore after a reconnect is
done. Once done, remove this entry.

- Behaviour of `RestoreObservations`, `Unobserve` and their JS counterparts stays unchanged.
- New public event of `RmpClient`, mirroring `onConnect` of `rmp-client.js`:
  `public event EventHandler<RmpClientConnectedEventArgs>? Connected`, raised through a private
  `RaiseConnected` after every completed handshake once the restore of the observations is done
  (also on the first connection, where there is nothing to restore). `RmpClientConnectedEventArgs`
  (in `RmpClient.cs` below the class, as the file rules for small types say) has
  `bool IsReconnected` (an earlier connection of this client had completed its handshake, like
  `reconnected` in JS) and `bool IsRestored` (every desired observation was restored, true when
  there were none, like `restored` in JS). Raise it from `OnConnection` for the states `Restored`
  and `PartiallyRestored`, which `RestoreObservations` already passes there. An exception of a
  handler is caught and logged (`"Connected event handler failed"`-style message template) and does
  not affect the connection. Track `IsReconnected` with a field set on the first completed
  handshake.
- Tests in `RmpClientShould.Restore.cs` over TCP (a reconnect is needed), awaiting the event with a
  `TaskCompletionSource` and `WaitAsync` timeout:
  - `RaiseConnectedAfterRestoringObservations`: observe a topic, force a reconnect, and check that
    `Connected` arrives with `IsReconnected` and `IsRestored` true and that the router already has
    the restored observation of the topic when the event is raised.
  - `RaiseConnectedNotRestoredWhenRouterRejectsRestore`: with `FailFirstRestore(topic, isRejected:
    true)` of the router class there, check that `Connected` arrives with `IsRestored` false.
  - The first connection gives `IsReconnected` false; a `[DataRow]` of the first test or an own test
    `RaiseConnectedOnFirstConnection`, as the fixer finds fits the one-behaviour rule.
- Documentation:
  - `<remarks>` of `Observe`, `ObserveExists`, `Unobserve` (both) and `UnobserveExists` in
    `RmpClient`: overlapping observe and unobserve requests of the same topic, including the
    automatic restore after a reconnect, end in an undefined state; await a request before sending
    a contradicting one, and change observations after a reconnect only once `Connected` was raised.
  - The header comments of `observe`, `observeExists`, `unobserve` and `unobserveExists` in
    `rmp-client.js` say the same with `onConnect`.
  - `Unclassified.Messaging.Rmp/README.md`: the same rule where it describes the restore after a
    reconnect, and the new `Connected` event where it describes the .NET client.

**Skipped:** the decided event name collides with an existing public member. `RmpClient` already
has the property `public Task Connected`, which completes when the handshake of a connection is
complete (before the restore), and a class cannot have an event and a property of the same name
(CS0102). The property is used in `DemoApp/Program.cs` (4 times), in the example of
`Unclassified.Messaging.Rmp/README.md`, in `TestSupport/LoopbackTcp.cs`, `RmpClientShould.cs`,
`RmpRouterShould.cs` and `MessagingCoreShouldFailTo.cs`, and `JsonRpcClient` has a property
`Task Connected` of the same meaning (documented in `Unclassified.Messaging.JsonRpc/README.md`).
The choice:

- Rename or replace the property (e.g. `Task ConnectedTask` or a method `WaitConnected()`) and add
  the event as decided: a breaking change of the public API of `RmpClient`, with all callers and
  the README example updated; `JsonRpcClient.Connected` then either gets the same rename for
  consistency (a second breaking change) or keeps its name and differs from `RmpClient`.
- Keep the property and give the event another name (e.g. `Restored`, `ConnectionRestored` or
  `Ready`, with `RmpClientConnectedEventArgs` renamed to match or kept): no breaking change, but
  the event no longer mirrors the name `onConnect` of `rmp-client.js`, and the property
  `Connected` and the event mean different points in time (handshake complete versus restore
  done), which the documentation then has to tell apart.

The rest of the decision (documentation of the race in `RmpClient`, `rmp-client.js` and the
README, the arguments `IsReconnected` and `IsRestored`, raising from `OnConnection` for `Restored`
and `PartiallyRestored`, and the tests) is not affected by the choice.
