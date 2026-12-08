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

## 20: An unobserve during the restore of the observation does not stop its restore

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
