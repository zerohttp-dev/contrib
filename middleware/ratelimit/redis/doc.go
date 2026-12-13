// Package ratelimit provides a Redis-backed implementation of the zerohttp
// ratelimit.Store interface for distributed rate limiting across multiple
// server instances.
//
// The store evaluates each request with the Limit supplied by the middleware,
// so one store can serve middleware instances with different rates, windows,
// and algorithms. Redis failures and unexpected Lua script results are
// returned as errors; the middleware applies its own FailOpen policy.
package redis
