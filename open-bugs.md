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

## 22: The JavaScript client compares with loose `==` and `!=`

- **Area:** `unobserve` and `getMessageLength` in `rmp-client.js`
- **Severity:** Low: a breach of the JavaScript coding guidelines, no known wrong behaviour.

The JavaScript guidelines in AGENTS.md allow `== null` / `!= null` as the only loose comparison.
`unobserve` finds the desired observation with `o.handle == response.handle`, and
`getMessageLength` compares the characters and the stack length with `==` and `!=` throughout.
Both sides are of the same type in each case (numbers, or strings of one character), so `===` and
`!==` give the same results.

Expected: strict comparisons as the guidelines say. Actual: loose comparisons.

Notes for the fix: replace them with `===` and `!==`; check that `response.handle` and the stored
handle are both numbers, as the router sends them.
