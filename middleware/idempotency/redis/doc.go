// Package idempotency provides a Redis-backed implementation of the zerohttp
// idempotency.Store interface, storing idempotency records and locks across
// multiple server instances.
//
// Locks are fixed leases and are not renewed. A handler that runs longer than
// Config.LockTTL can overlap with another instance processing the same key.
// Choose a LockTTL above the longest expected handler duration. Unlock uses
// compare-and-delete, so an expired holder cannot release a lease now owned by
// another request, but it cannot prevent that overlap.
//
// Config.KeyPrefix namespaces every key the store writes, including both
// stored records and the lock keys derived from them, and defaults to
// "zerohttp:idempotency:". That default is shared by every application that
// uses the same Redis database, so two applications using the default collide:
// one can replay or overwrite another's stored responses, and locks for the
// same idempotency key contend across applications. Set KeyPrefix to an
// application-specific value when a Redis database is shared, or use NoPrefix
// when the selected database is dedicated to one application.
package redis
