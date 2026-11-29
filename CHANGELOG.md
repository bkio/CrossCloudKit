# Changelog

Package versions are assigned by CI on every push to `main` as `yyyy.MM.dd.<run number>` (see `.github/workflows/tests.yml`).
Entries below are listed under the next version, which is `<push date>.79` if no other run starts first.

## Unreleased

### Fixed
- **MemoryServiceBasic: writers could hang forever after a handful of operations.**
  `MemoryServiceBasic` held a thread-affine, named OS mutex across `await PublishChangeNotificationAsync`. With a
  pub/sub service attached (`new MemoryServiceBasic(pubSubService)`) and a subscriber whose handler yields, the
  continuation resumed on another thread, `ReleaseMutex` failed (the failure was swallowed), the mutex stayed owned by
  a pool thread and every other writer on that scope blocked in `WaitOne()` ("The wait completed due to an abandoned
  mutex"). The mutex is now released on the acquiring thread before any publish is awaited (14 methods).
  Test: `MemoryServiceBasicConcurrencyTests.ConcurrentPublishingWrites_WithYieldingSubscriber_ShouldAllSucceed`.
- Added `ConcurrentWrites_OnDistinctKeys_{8,16}Writers_ShouldCompleteAndMatchSequential` to the shared database tests
  (runs on every provider). Plain database operations on distinct keys did not hang in CCK alone; these are guards.
