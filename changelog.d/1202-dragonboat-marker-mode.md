### Security

- contrib/dragonboat (#1202): the node removal marker file is created with
  mode 0600 instead of 0644. There is one file for each removed replica, and
  files that already exist keep their mode; `chmod` them if you need 0600.
