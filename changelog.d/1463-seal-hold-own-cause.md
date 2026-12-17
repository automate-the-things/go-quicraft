### Fixed

- A shard named by a store's refusal wrapper that also carries the refusals
  of other shards now fails with a refusal of its own (#1463). It names the
  shard and keeps whole every error of the wrapper's tree that holds no other
  shard's refusal, so `errors.Is` and `errors.As` still match them (a wrapped
  `*os.PathError` around `ENOSPC`, say). It holds no reference to the wrapper
  or to the other shards' refusals: the wrapper's own `Is` and `As` methods,
  and the errors on the path from it down to another shard's refusal, are not
  carried. An error in the wrapper's tree with an `As` method of its own may
  expose another shard's refusal through it, as any type, so it counts as
  carrying one: it is not kept, and only the errors it unwraps to are; a
  wrapper with such a method is never the shard's cause as it is either. A
  wrapper that carries no other shard's refusal, and has no `As` method of
  its own, is still the shard's cause as it is. A shard named only through
  an error's own `As` method fails with the refusal it exposes and is not
  submitted again, as a shard a refusal in the tree names.
