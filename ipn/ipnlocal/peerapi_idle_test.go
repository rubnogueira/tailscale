// Copyright (c) Tailscale Inc & contributors
// SPDX-License-Identifier: BSD-3-Clause

package ipnlocal

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"tailscale.com/net/netutil"
)

// keepAliveConn is a net.Conn that records whether TCP keepalives are on.
type keepAliveConn struct {
	net.Conn
	on atomic.Bool
}

func (c *keepAliveConn) SetKeepAliveConfig(kc net.KeepAliveConfig) error {
	if kc != (net.KeepAliveConfig{Enable: kc.Enable}) {
		panic("unexpected non-default config")
	}
	c.on.Store(kc.Enable)
	return nil
}

func TestPeerAPIQuietIdleConns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c1, c2 := net.Pipe()
		defer c1.Close()
		sc := &keepAliveConn{Conn: c2}
		sc.on.Store(true) // as net.ListenConfig does by default

		var closed atomic.Bool
		srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !sc.on.Load() {
				t.Error("keepalives off during request")
			}
			time.Sleep(time.Hour) // much longer than the idle timeout
			if !sc.on.Load() {
				t.Error("keepalives turned off during request")
			}
			if r.URL.Path == "/hijack" {
				hc, _, err := http.NewResponseController(w).Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				defer hc.Close()
				time.Sleep(time.Hour)
				if !sc.on.Load() {
					t.Error("keepalives off on hijacked connection")
				}
				io.WriteString(hc, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
				return
			}
			io.WriteString(w, "ok")
		})}
		quietIdleConns(srv, sc)
		go srv.Serve(netutil.NewOneConnListener(sc, nil))

		br := bufio.NewReader(c1)
		get := func(path string) {
			t.Helper()
			if _, err := io.WriteString(c1, "GET "+path+" HTTP/1.1\r\nHost: foo\r\n\r\n"); err != nil {
				t.Fatal(err)
			}
			res, err := http.ReadResponse(br, nil)
			if err != nil {
				t.Fatal(err)
			}
			io.Copy(io.Discard, res.Body)
			synctest.Wait()
		}
		if !sc.on.Load() {
			t.Error("keepalives off before the first request")
		}
		for range 2 {
			get("/")
			if sc.on.Load() {
				t.Error("keepalives on while idle")
			}
			time.Sleep(100 * time.Second) // longer than clients keep idle connections
		}
		get("/hijack")

		// An idle connection is eventually closed.
		c1, c2 = net.Pipe()
		sc = &keepAliveConn{Conn: c2}
		srv = &http.Server{Handler: http.NotFoundHandler()}
		quietIdleConns(srv, sc)
		go srv.Serve(netutil.NewOneConnListener(sc, nil))
		br = bufio.NewReader(c1)
		get("/")
		go func() {
			br.ReadByte()
			closed.Store(true)
		}()
		time.Sleep(peerAPIIdleTimeout - time.Second)
		synctest.Wait()
		if closed.Load() {
			t.Error("closed too early")
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if !closed.Load() {
			t.Error("not closed when idle")
		}

		// Connections without keepalive support are left alone.
		srv = new(http.Server)
		quietIdleConns(srv, c1)
		if srv.IdleTimeout != 0 || srv.ConnState != nil {
			t.Error("server changed for a connection without keepalives")
		}
	})
}
