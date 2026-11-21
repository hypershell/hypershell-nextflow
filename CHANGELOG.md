# Changelog

## 0.1.0 (unreleased)

The first version: the `hypershell` executor for Nextflow 25.10 and later, on HyperShell 2.9.

- **Managed clusters.** A run starts its own `hs cluster` (local clients, or clients started by a
  launcher such as `srun`), scales them per zone, and stops them when the run ends, on success,
  failure or abort. `scaling = 'static'` starts every client of an allocation in one launch.
- **Attached mode.** Submit to a HyperShell site that is already running.
- **Batched submission and status.** Tasks go to HyperShell in batches of up to 500; one status
  request per poll covers every task in flight.
- **Exit statuses that mean what they say.** `.exitcode` is the authority; HyperShell's signal
  deaths report `128 + N`; its own conditions (template and resource errors, outside cancels) fail
  with a message, never as success.
- **Kill that reaches running tasks**, through a cancel and a `.command.kill` watcher in the task
  wrapper.
- **Zones from `queue`.** Each Nextflow queue is a HyperShell zone with its own launcher and clients.
- **A queryable record.** Every task is tagged with its run, session, process, name, hash and attempt.
- **The database where HyperShell keeps its own.** A managed run's SQLite file goes in HyperShell's
  user library (`~/.hypershell/lib/nextflow/`), on the home filesystem rather than scratch;
  `hypershell.database` names another.
