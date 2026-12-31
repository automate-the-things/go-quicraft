# Minor errata and notes

> This is a summary, not the original. The original is the "Updates and Errata" list
> in the README of the author's thesis repository, read at commit `0c10ea1b` (24 May
> 2016): <https://github.com/ongardie/dissertation#updates-and-errata>. Where the two
> differ, the original is right.

The author treats the thesis text as fixed and records changes in that list. These
entries change no rule of the algorithm. Entries that do have their own file here.

| Where | Entry |
|---|---|
| Chapter 6, Figure 6.3 caption | "it would extends its lease" should read "it would extend its lease" |
| Chapter 7 and appendix A | "Log Completeness" should read "Leader Completeness", in three places |
| Chapter 8 and appendix B | The Verdi team at the University of Washington completed a machine-checked safety proof of the basic algorithm in Coq |
| Chapter 10 | The first implementation of pipelining "wasn't quite right" and did not reach the main branch of LogCabin, the author's implementation. It is tracked at <https://github.com/logcabin/logcabin/issues/97> |
| Bibliography | The Raft website is now <https://raft.github.io> |

For the paper, the author confirms one slip on 19 May 2022 at
<https://github.com/raft/raft.github.io/issues/172>. The caption of Figure 2 in
[raft.pdf](raft.pdf) says the server behavior is in the "upper-left box". It is in the
lower-right box.
