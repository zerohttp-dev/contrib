// Package cache provides a Redis-backed implementation of the zerohttp
// cache.Store interface, allowing cached responses to be shared across
// multiple server instances.
//
// Config.KeyPrefix namespaces every key the store writes and defaults to
// "zerohttp:cache:". That default is shared by every application that uses the
// same Redis database, so two applications using the default collide: one can
// read, overwrite, or delete another application's cached responses, and a
// request eligible for one application's cache may be served from another's.
// Set KeyPrefix to an application-specific value when a Redis database is
// shared, or use NoPrefix when the selected database is dedicated to one
// application.
package redis
