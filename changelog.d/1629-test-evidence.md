### Fixed

- Two tests prove what they name (#1629). The transport test of a send
  queue retired during an offer now waits until the retirement either
  completed inside the offer or is seen blocked in `retireSendQueue`, and
  fails when neither is seen, so a retirement goroutine that starts late can
  no longer let it pass. The consensus nightly gate treats a line whose first
  word is `echo` or `printf` as a message line whatever blank follows the
  word, so a tab after it no longer counts as a run of the suite; a table
  test covers both commands.
