Bounded Rate Limiter with Context Cancellation (Day 1 Kata)

Problem Statement

Design and implement a stdlib-only component that gates requests/operations under a configured rate limit, supports burst capacity, respects caller cancellation and deadlines, and tracks basic observability counters (allowed, delayed, rejected/canceled).

High-Level Constraints

⚬ Stdlib-only: No third-party rate-limit, retry, or DI libraries.
⚬ API freedom: Choose your own types, constructors, and boundaries (keep interfaces small and consumer-owned).
⚬ Concurrency & race safety: Safe for concurrent callers; must pass race-detector testing with zero leaked goroutines.
⚬ Cancellation & deadlines: Waiting for a permit must honor context cancellation/deadlines without hanging or leaking timers.
⚬ Clock/time control: Inject or abstract time so tests can be deterministic (no real multi-second sleeps).
⚬ Bounded memory: No unbounded per-key or per-request state growth (if supporting keyed limits, include eviction/TTL).

Evaluation Criteria (For Agy Review)

⚬ Timer/ticker reuse and cleanup (no leaked timers or goroutines on cancel/shutdown).
⚬ Fairness/ordering and starvation risks under bursty concurrent callers.
⚬ Clock skew / time.Now() vs. monotonic clock handling in tests.
⚬ Edge cases: zero/negative rates, burst > capacity, already-canceled contexts, and shutdown during wait.