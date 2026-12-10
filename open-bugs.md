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

**Decision:** remove by topic, never re-add on restore, and undo a restore at the router that came
after the unobserve. No protocol change; the same change goes into `RmpClient` and `rmp-client.js`.

- The router keeps at most one observation per exact topic string per connection
  (`RmpClientContext.Observe`/`Unobserve`), so removing desired observations by topic drops no other
  observation.
- `Unobserve(string topic)` (and `unobserve` with a string in JS): after the response, it also
  removes every desired observation whose `Topic` equals the requested topic exactly, whatever its
  handle, besides the removal by `response.Handle`. This also covers a response without a handle,
  where the router had no observation yet. `Unobserve(int handle)` stays as it is: a handle of an
  earlier connection is out of scope here.
- The restore of an observation (`RestoreObservation`, `restoreObservation`) no longer calls
  `SetDesiredObservation` for an observation that has left `desiredObservations` while its observe
  request was in flight. Under the lock it sets the new handle only if the observation is still in
  the list, and it never adds it again. Split it from `SetDesiredObservation` (e.g. a
  `TrySetRestoredObservationHandle` that returns whether the observation is still desired), so that
  `Observe` keeps adding new observations as before.
- If the observation was removed during its restore and the response has a handle, the restore
  sends `Unobserve(handle)` with that handle, unless a desired observation now holds that handle
  (the application has observed the topic again in the meantime). The response removes the post
  handler that the restore registered again. If the router has already dropped the observation,
  the response just has `Removed` false. The restore of this observation then counts as restored
  for `Restored`/`PartiallyRestored`. An exception of this unobserve is logged like a failed
  restore, and the observation stays removed from the desired list.
- Tests, in `RmpClientShould.Restore.cs` over TCP, with the router class there extended to hold the
  observe request of a given topic, on its restore, until the test releases it:
  - `NotRestoreObservationUnobservedDuringItsRestore`: observe a topic, reconnect, unobserve it while
    its restore is held, release the restore, reconnect again, and check that the router gets no
    observe request of the topic on the second reconnect.
  - `UnobserveObservationRestoredAfterItsUnobserve`: hold the restore until the router has processed
    the application's unobserve of the topic, release it, and check that the router ends without an
    observation of the topic (`IsObserving` false) and a post to the topic reaches no handler.
  - The JS change gets no test; the repository has no JS test infrastructure.
- Documentation: the `<remarks>` of `Unobserve(string topic)` and the JS header comment of
  `unobserve` say that an unobserve by topic also stops a pending restore of the observation.
  `Unclassified.Messaging.Rmp/README.md` gets a sentence where it describes the restore after a
  reconnect, if it describes the restore of observations.
