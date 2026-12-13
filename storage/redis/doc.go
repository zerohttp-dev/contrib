// Package storage provides a Redis-backed implementation of zerohttp's
// storage.Storage, storage.Claimer, storage.Locker, and storage.Inspector
// interfaces.
//
// Locks are fixed leases and are not renewed. LockTTL bounds how long a lock
// is held, and a holder that runs longer than the TTL can overlap with another
// holder. Choose a TTL above the longest expected lock hold time. Unlock uses
// compare-and-delete, so an expired holder cannot release a lease now owned by
// another caller, but it cannot prevent that overlap.
package redis
