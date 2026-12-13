// Package brotli provides a Brotli provider for the zerohttp compression
// middleware.
//
// The provider uses the middleware's Config.Level. Valid Brotli levels are 0
// (fastest) through 11 (best compression); the middleware panics at
// construction when the configured level is outside that range.
package brotli
