### Fixed

- A shard named by a store's refusal wrapper that also carries the refusals
  of other shards now fails with a refusal of its own (#1463). It names the
  shard and keeps the wrapper's own error kinds for `errors.Is`, but no
  longer holds the other shards' refusals or their text. A wrapper that
  carries no other shard's refusal is still the shard's cause as it is.
