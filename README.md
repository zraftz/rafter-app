# Rafter App

Run one replicated state machine on the Rafter consensus stack.

- `rafter-app` provides `RaftGroup` and `ReplicatedStateMachine` for applications
  that drive Raft themselves.
- `rafter-service` adds `RaftHandle`, managed command and query handling, and the
  peer transport interface.

Implement the state machine for your commands and queries. Persist application
effects with the applied log index, then restore any required snapshot before
replaying committed entries.

Use pinned Git revisions during development. [Kernel](https://github.com/zraftz/rafter)
· [Durable runtime](https://github.com/zraftz/rafter-runtime) · [Apache-2.0 license](LICENSE)
