### Fixed

- seal: the write of a failed unseal keeps the load generation, the form and the
  epochs of the last durable rotation or purge, or of the last verified live
  reload, when the loaded sealed root key is that state from before the claim or
  in the earlier form (#2028).
