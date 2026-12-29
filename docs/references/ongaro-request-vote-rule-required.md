# Author's statement: the RequestVote rule is required with membership changes

> This is a summary, not the original. The original is two posts by Diego Ongaro in
> "leader election questions", raft-dev mailing list, 17 and 18 June 2015:
> <https://groups.google.com/g/raft-dev/c/5Lxxr2UwzQc>. Where the two differ, the
> original is right.

| | |
|---|---|
| Concerns | [OngaroPhD.pdf](OngaroPhD.pdf), section 4.2.3 (page 42) and section 9.6; [raft.pdf](raft.pdf), end of section 6 |
| Kind | A statement by the author. It is **not** in the author's errata list. It changes no rule; it says which rule is optional and which is not |

## The rule

A server that receives a RequestVote within the minimum election timeout of hearing
from a current leader does not update its term and does not grant its vote (thesis
section 4.2.3). An election started by a leadership transfer is the exception. It
carries a flag that says so.

## What the author added

- With membership changes the rule is not optional: "I consider that tweak required
  if you support membership changes."
- The minimum election timeout is the lower end of the random range. If timeouts are
  drawn from A to B, it is A.
- The rule covers the term in a RequestVote request. The term in an AppendEntries
  response is still adopted. That is how a server with a higher term is brought back.
- PreVote (thesis section 9.6) stays an extension. It refuses under the same two
  conditions as the thesis gives: the candidate's log is behind, or the voter heard
  from a valid leader within the minimum election timeout.
- The author does not claim to know every failure that PreVote covers, and calls it
  underspecified in the thesis.
