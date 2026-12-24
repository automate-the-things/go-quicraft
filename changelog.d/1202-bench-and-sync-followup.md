### Fixed

- A failed benchmark operation now shows as `, N failed` in every generated
  performance table, including the tables of scenarios only one system
  measured (#1202).
- Creating a directory that already exists no longer refuses a start when its
  parent sits on a filesystem without directory sync: a sync of the parent
  that fails with `EINVAL` or `ENOTSUP` is tolerated, as a permission error
  is. Every error of the directory itself and every other error of the parent
  is still returned (#1202).
