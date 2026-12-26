### Fixed

- State machine (#1202): a logger that blocks or panics no longer holds or
  fails the apply path on its session and entry-gap messages.
