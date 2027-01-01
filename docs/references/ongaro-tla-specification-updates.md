# Updates to the formal specification

> This is a summary, not the original. The original is the author's repository
> <https://github.com/ongardie/raft.tla>, read at commit `6ecbdbcf` (18 February
> 2025). The author's errata list points to it for chapter 8 and appendix B. Where the
> two differ, the original is right.

| | |
|---|---|
| Updates | [OngaroPhD.pdf](OngaroPhD.pdf), appendix B.2 |
| Kind | Changes made or merged by the author |
| Licence of the original | Creative Commons Attribution 4.0 |

The specification covers the basic algorithm. It does not cover membership changes,
so none of these updates concerns chapter 4.

| Part of the specification | Change | Commit |
|---|---|---|
| `AppendEntries` | Sends at most one entry, as intended. The upper bound is `nextIndex`, not `nextIndex + 1` | `8098acb2`, 2 December 2014 |
| `AdvanceCommitIndex` | Reads `matchIndex`, not `matchIndex'`. No practical difference | `1afcc6eb`, 2 December 2014 |
| `HandleAppendEntriesRequest` | Reads the first entry only when the request carries one | `18285980`, merged 4 May 2020 |
| `HandleAppendEntriesRequest` | The step that sets `commitIndex` no longer also says that `commitIndex` is unchanged | `18285980` and `c8716709`, merged 4 May 2020 |
| `WithoutMessage` | A message whose count reaches zero is removed, so a dropped message can no longer be received | `fb894bde`, merged 16 September 2024 |

One later commit adds a missing closing line. It changes no behaviour.

These changes repair the specification text. None of them changes the rules in the
thesis chapters.
