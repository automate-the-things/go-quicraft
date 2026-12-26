### Fixed

- A leader commits entries a majority of the new configuration already holds as soon as the removal takes effect, instead of waiting for the next proposal.
- The in-memory log lets go of the commands of applied entries: it copies its live entries once the applied commands it still references reach 64 KiB and the size of the live entries, so it holds fewer applied command bytes than the larger of the two, and the slot bytes such a copy moves never exceed the command bytes it releases.
- A host runs at most one snapshot transfer per shard and replica; a request while one runs is reported rejected and retried after it ends. The refusal is reported without waiting on the engine worker that made the request.
