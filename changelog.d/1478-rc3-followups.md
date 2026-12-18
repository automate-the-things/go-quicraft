### Fixed

- rc.3 review follow-ups (#1478): a peer that leaves a snapshot wait owes a
  retry until an answer covering the probe arrives; a discarded extracted
  update ends its commit batch; a revocation reload keeps its early signers
  from the sweep and drops an early signature error once the final check
  passes; a refused proposal batch writes its log lines only after every
  refused binding is released.
