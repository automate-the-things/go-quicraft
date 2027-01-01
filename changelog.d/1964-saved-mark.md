### Fixed

- A replica keeps saving new log entries after its log tail was replaced twice while saves were in flight. Before, it could stop handing entries to the log store without an error (#1964).
