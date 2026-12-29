### Fixed

- The `*ImportMembershipUnsafeError` message no longer says to remove the
  refused replica's data. It says to keep every surviving replica's data until
  the restored data has been checked (#1556).
