### Fixed

- A leader commits entries a majority of the new configuration already holds as soon as a removal applies, instead of waiting for the next proposal.
- The in-memory log lets go of the commands of applied entries at once.
- A host runs at most one snapshot transfer per shard and replica; a request while one runs is reported rejected and retried after it ends.
