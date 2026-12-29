# Correction: lastApplied is as durable as the state machine

> This is a summary, not the original. The original is the "Updates and Errata" list
> in the README of the author's thesis repository, entry for chapter 3, 15 September
> 2015: <https://github.com/ongardie/dissertation#updates-and-errata>. Where the two
> differ, the original is right.

| | |
|---|---|
| Corrects | [OngaroPhD.pdf](OngaroPhD.pdf), chapter 3, Figure 3.1 |
| Also applies to | [raft.pdf](raft.pdf), Figure 2, which lists `lastApplied` the same way |
| Kind | Correction by the author |

## The error

Both figures list `lastApplied` as volatile state on every server. That is right only
when the state machine is itself kept in memory.

## The corrected rule

> "it should be as volatile as the state machine."

- State machine in memory: `lastApplied` is volatile and starts again with it.
- State machine on disk: `lastApplied` is just as persistent as the state machine.

## The paper

The author states the same about Figure 2 of the paper in "commited questions",
raft-dev mailing list, 19 August 2015:
<https://groups.google.com/g/raft-dev/c/cfEzXTIIjOs>. The paper was written with
in-memory state machines in mind. The published PDF has not been changed.
