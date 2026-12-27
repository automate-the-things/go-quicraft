### Fixed

- ci: the consensus-nightly build gate reports a missing simulated-cluster
  step: the failure-seeds job's replay comment no longer stands in for it,
  and the pull-request seeds and the fresh seeds are each matched by their
  own command line (#1629).
- ci: when linearizability under live faults times out or crashes with no
  failed case recorded, the nightly reports the seed of the case that was
  running, so it reaches the failure issue (#1629).
- test: `TestFaults_MembershipChurn`, `TestFaults_SnapshotRecovery` and
  `TestFaults_LeadershipTransfer` fail when the jittered links reordered no
  message, and a fault window counts an operation to a cut node that was
  already in flight when the cut began (#1629).
