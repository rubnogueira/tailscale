// Copyright (c) Tailscale Inc & contributors
// SPDX-License-Identifier: BSD-3-Clause

package resolver

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/netip"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"tailscale.com/net/netmon"
	"tailscale.com/net/netutil"
	"tailscale.com/net/tsdial"
)

// TestPeerAPIDoHIdleConns checks how long idle connections to an exit node's
// DoH server are kept open.
func TestPeerAPIDoHIdleConns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var open, dials atomic.Int32
		d := &tsdial.Dialer{
			Logf:             t.Logf,
			UseNetstackForIP: func(netip.Addr) bool { return true },
			NetstackDialTCP: func(context.Context, netip.AddrPort) (net.Conn, error) {
				c1, c2 := net.Pipe()
				open.Add(1)
				dials.Add(1)
				srv := &http.Server{
					Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "ok") }),
					ConnState: func(_ net.Conn, st http.ConnState) {
						if st == http.StateClosed {
							open.Add(-1)
						}
					},
				}
				go srv.Serve(netutil.NewOneConnListener(c2, nil))
				return c1, nil
			},
		}
		defer d.Close()
		get := func(hc *http.Client) {
			t.Helper()
			res, err := hc.Get("http://100.64.0.1:1234/dns-query")
			if err != nil {
				t.Fatal(err)
			}
			io.Copy(io.Discard, res.Body)
			res.Body.Close()
			synctest.Wait()
		}
		wantOpen := func(want int32, when string) {
			t.Helper()
			synctest.Wait()
			if got := open.Load(); got != want {
				t.Errorf("%s: %d open connections; want %d", when, got, want)
			}
		}

		f := newForwarder(t.Logf, netmon.NewStatic(), nil, d, nil, nil)
		defer f.Close()

		// Everywhere but on mobile, we use the regular peerapi client.
		if got := f.peerAPIDoHClient(); (got == d.PeerAPIHTTPClient()) == isMobile {
			t.Errorf("uses regular peerapi client = %v, with isMobile = %v", !isMobile, isMobile)
		}
		get(d.PeerAPIHTTPClient())
		time.Sleep(89 * time.Second)
		wantOpen(1, "regular client, after 89s")
		time.Sleep(2 * time.Second)
		wantOpen(0, "regular client, after 91s")

		hc := f.mobilePeerAPIDoH()
		dials.Store(0)
		for range 5 {
			get(hc)
			time.Sleep(dohIdleConnTimeout - time.Second)
		}
		if got := dials.Load(); got != 1 {
			t.Errorf("mobile client made %d connections for a burst of queries; want 1", got)
		}
		wantOpen(1, "mobile client, just before timeout")
		time.Sleep(2 * time.Second)
		wantOpen(0, "mobile client, after timeout")
	})
}
