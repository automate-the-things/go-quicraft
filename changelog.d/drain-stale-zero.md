### Fixed

- host: `Drain` no longer returns nil while an operation is still pending
  (#1084). An operation completing just as `Drain` started could release it on
  a pending count read before the draining flag went up, even though a newer
  operation had been admitted in between and was still running. A completion
  now releases `Drain` only on a count read again after the flag is up, when no
  further operation can be admitted.
