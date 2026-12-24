### Changed

- release: the preflight of `make release` and `make release-candidate`
  removes the record of an earlier run as its first step, before the entry
  checks, so a run refused by any check leaves no record a later run could
  read. `make release` and
  `make release-alpha` clear an inherited `REL_UPGRADE_GATE`, so a value set
  in the environment no longer makes them refuse for a missing upgrade-test
  record. Only one release may run in a checkout at a time.
- test: a process-crash suite step counts only when its script is the
  suite's one command, with no `&&`, `;`, `|` or `#`; the durable command must
  match the workflow's word for word, so a second `IT_PKGS`, another
  assignment form or a make option such as `-n` is reported. `MAKEFLAGS`,
  `GNUMAKEFLAGS`, `MAKEFILES` or `IT_CMD` in the environment of the step, its
  job or the workflow is reported too.
- test: the WAL-durable acknowledgement test holds both followers and
  requires the acknowledgement while neither has saved the entry; the commit
  latency test puts its delay inside `SaveState`; the deprecated-names check
  applies a grouped declaration's comment to each name in the group and
  reports an embedded field by its type's name.
