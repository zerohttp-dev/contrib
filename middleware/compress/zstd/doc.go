// Package zstd provides a Zstd provider for the zerohttp compression
// middleware.
//
// The provider uses the middleware's Config.Level. Valid Zstd levels are 1
// (fastest) through 22 (best compression); the middleware panics at
// construction when the configured level is outside that range.
package zstd
