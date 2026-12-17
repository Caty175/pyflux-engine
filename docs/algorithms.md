# Algorithm costs and execution rules

## Workflows

A graph maps each step key to prerequisite keys. Kahn's algorithm counts
incoming edges, queues roots, and removes each outgoing edge once. A leftover
positive count means a cycle blocks completion. The reported blocked set can
include descendants of a cycle. Missing keys fail validation separately.
Repeated edges count once. Validation and ordering use O(V + E) time and
space for V steps and E input edges, assuming average constant-time hash
operations. Empty graphs are valid. Roots and sibling ties follow mapping
order.

The runner checks all names and edges before calling user code. Each completion
decrements child counts. A child becomes runnable once its last prerequisite
succeeds. If any prerequisite failed, was cancelled or skipped, the child
becomes SKIPPED once all its parents settle. Propagation is iterative. This
second traversal is also O(V + E), excluding function execution, argument
copies and executor overhead. Treat forwarded inputs as read-only because
local branches may share result objects.

## Cache

A dictionary maps keys to nodes in a doubly linked list. The head is most
recent and the tail is the eviction candidate. Hits and overwrites move a
node to the head. Misses leave order unchanged. Each operation uses a bounded
number of pointer changes. Average get, put and eviction time is O(1), with
O(capacity) storage. A lock protects the dictionary and links. No TTL or
cross-process coherence is provided.

## Rate and time

A token bucket starts full. Each check adds elapsed monotonic seconds times
the refill rate up to capacity. A successful dispatch spends one token.
A denied check returns immediately or sleeps asynchronously for the
fractional deficit divided by rate. Each check costs O(1) time and space.
Capacity bounds the initial burst. For a period of t seconds at most
capacity + rate * t tokens can be spent. This is a process-local dispatch
limit, independent of the concurrent execution limit.

A min-heap holds D delayed entries by deadline. Insertion and removal cost
O(log D), inspecting the earliest deadline O(1). Each due item joins the
ready queue. For R ready tasks the custom binary max-heap costs O(log R)
per push or pop. The sorted list costs O(R) insertion and O(1) end removal.
Both preserve sequence order on ties. Linear aging subtracts the eligibility
time divided by the interval from each priority, omitting the common current
time term. Arbitrary cancellation costs O(D + R) worst case. Storage is
O(D + R). A task never moves to ready before its deadline.

## Redis workers and retries

A worker with capacity C pulls one delivery only when fewer than C calls
are outstanding. At saturation it waits for the first completed call before
reading again. Redis consumer groups distribute work among requesting workers.
The total execution bound is the sum of configured capacities. Faster consumers
can refill slots more often. Completion order and worker shares can vary.

One dispatcher per worker advances the reclaim cursor. At capacity one it runs
tasks inline. Larger capacities use a bounded thread pool. Tracking deliveries
costs O(C) memory. Waiting on the full set of futures costs O(C) to register.
Each heartbeat pipelines up to C token-checked lease renewals in one round trip.
On a crash, every unfinished delivery becomes reclaimable independently.
A storage error can leave pending entries beyond the active execution count.

Retry jitter calculation costs O(1) with the capped exponent. Adding to the
retry sorted set costs O(log N) for N scheduled retries. Each poll promotes
up to 64 due entries, with O(log N) removal per entry. Lease expiry allows
redelivery. Use idempotent tasks for external effects.
