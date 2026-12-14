// Package ratelimit provides a Redis-backed implementation of the zerohttp
// ratelimit.Store interface for distributed rate limiting across multiple
// server instances.
//
// The store evaluates each request with the Limit supplied by the middleware,
// so one store can serve middleware instances with different rates, windows,
// and algorithms. Redis failures and unexpected Lua script results are
// returned as errors; the middleware applies its own FailOpen policy.
//
// Config.KeyPrefix namespaces every key the store writes, including the
// algorithm, rate, and window components, and defaults to
// "zerohttp:ratelimit:". That default is shared by every application that uses
// the same Redis database, so applications using the default share buckets
// with the same client key, rate, window, and algorithm. One application's
// traffic can then exhaust another's limit. Set KeyPrefix to an
// application-specific value when a Redis database is shared, or use NoPrefix
// when the selected database is dedicated to one application.
package redis
