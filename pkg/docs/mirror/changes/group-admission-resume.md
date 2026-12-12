### Fixed

- **runner:** Jobs sharing a concurrency group can proceed when another run takes a waiting job's runner slot
  Returning an unstarted job preserves its queue deadline. Cancelling its run
  ends the wait for a runner slot so the run can finish.
