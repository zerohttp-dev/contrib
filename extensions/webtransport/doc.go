// Package webtransport provides WebTransport support for zerohttp.
//
// This adapter integrates quic-go/webtransport-go with zerohttp,
// enabling WebTransport protocol support for your applications.
//
// Features:
//   - WebTransport server support
//   - Bidirectional streams
//   - Datagram support
//   - Same-origin checks by default
//   - Compatible with zerohttp's server structure
//
// Installation:
//
//	go get go.zerohttp.dev/contrib/extensions/webtransport/v2
//
// See https://github.com/quic-go/webtransport-go for more information.
package webtransport
