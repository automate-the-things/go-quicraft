### Changed

- Both log stores refuse a hard state that goes back (#1463): `SaveState` returns a `*logdb.HardStateRegressionError` (wrapping `logdb.ErrHardStateRegression`) and writes nothing of the batch when an update's state has a lower term than the one it replaces, or in the same term changes a vote that is set. `logdb.State.CheckSuccessor` states the rule. Replay does not check it: a log whose history goes back opens as before.
