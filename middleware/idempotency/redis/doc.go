// Package idempotency provides a Redis-backed implementation of the zerohttp
// idempotency.Store interface, storing idempotency records and locks across
// multiple server instances.
//
// Locks are fixed leases and are not renewed. A handler that runs longer than
// Config.LockTTL can overlap with another instance processing the same key.
// Choose a LockTTL above the longest expected handler duration. Unlock uses
// compare-and-delete, so an expired holder cannot release a lease now owned by
// another request, but it cannot prevent that overlap.
package redis
