# Correction: single-server membership changes

> This is a summary, not the original. The original is Diego Ongaro, "bug in
> single-server membership changes", raft-dev mailing list, 10 July 2015:
> <https://groups.google.com/g/raft-dev/c/t4xj6dJTP6E>. Where the two differ, the
> original is right.

| | |
|---|---|
| Corrects | [OngaroPhD.pdf](OngaroPhD.pdf), chapter 4, section 4.1 |
| Kind | Correction by the author. The author's errata list calls it an "important bug" |
| Does not touch | Joint consensus (thesis section 4.3, paper section 6) |
| Found by | Huanchen Zhang, working with Brandon Amos |

## The error

The thesis lets a leader append a new configuration entry as soon as the previous
one in its log is committed. That covers changes made by one leader. It does not
cover two changes made by two leaders in different terms.

An earlier leader may have appended a configuration that is stored on some servers
but is not committed. The new leader may not have it. The two configurations then
each differ from their common parent by one server, but they can differ from each
other by two. Their majorities need not overlap, and a committed entry can be
overwritten.

The post names three conditions, all needed: the cluster starts with an even
number of servers, different changes are requested concurrently, and leadership is
lost. The post gives three counterexamples from a four-server cluster: an add with
a remove, two adds, and two removes.

## The added condition

> "a leader may not append a new configuration entry until it has committed an
> entry from its current term."

Everything else in chapter 4 stays as written. The post says that in a typical
implementation this means "rejecting or delaying membership change requests until
the no-op entry is committed."

## The corrected algorithm

A leader may append a configuration entry only when all of these hold:

1. It has committed at least one entry of its current term.
2. The latest configuration entry in its log is committed.
3. The new configuration adds or removes at most one server.

Then:

- Each server uses the latest configuration in its log as soon as the entry is
  there, committed or not (thesis section 4.1).
- The entry is committed by a majority of the **new** configuration (thesis
  section 4.1).
- If the entry is removed from a log, that server falls back to the previous
  configuration in its log (thesis section 4.1).

In the same thread, on 11 July 2015, the author confirms conditions 1 and 2 as
code: the term of the entry at the commit index equals the current term, and the
commit index is not below the latest configuration entry.

## Why it is enough

Once the leader has committed an entry of its own term, a majority stores that
entry. Those servers do not vote for a server that lacks it. So an unfinished
configuration of an earlier term can no longer be committed.

## Proof

The author gives an informal safety argument at
<https://gist.github.com/ongardie/a11f32b70581e20d6bcd>, and says of both forms of
membership change: "We don't yet have a formal safety proof".
