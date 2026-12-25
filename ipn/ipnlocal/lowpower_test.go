// Copyright (c) Tailscale Inc & contributors
// SPDX-License-Identifier: BSD-3-Clause

package ipnlocal

import (
	"testing"
	"testing/synctest"
	"time"

	"tailscale.com/control/controlclient"
	"tailscale.com/ipn"
	"tailscale.com/net/memnet"
	"tailscale.com/net/netmon"
	"tailscale.com/net/tsdial"
	"tailscale.com/net/tstun"
	"tailscale.com/tailcfg"
	"tailscale.com/tsd"
	"tailscale.com/types/logger"
	"tailscale.com/types/netmap"
	"tailscale.com/wgengine"
)

// TestLowPowerParksControl checks when the control client is parked in
// low-power mode, and that it isn't without it.
func TestLowPowerParksControl(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var cc *mockControl
		// Use an in-memory network, as real sockets stop time in the bubble.
		sys := tsd.NewSystem()
		t.Cleanup(sys.Bus.Get().Close)
		sys.Set(netmon.NewStatic())
		dialer := &tsdial.Dialer{Logf: logger.Discard}
		t.Cleanup(func() { dialer.Close() })
		e, err := wgengine.NewUserspaceEngine(logger.Discard, wgengine.Config{
			Tun:                    tstun.NewFake(),
			NetMon:                 sys.NetMon.Get(),
			Dialer:                 dialer,
			SetSubsystem:           sys.Set,
			HealthTracker:          sys.HealthTracker.Get(),
			Metrics:                sys.UserMetricsRegistry(),
			EventBus:               sys.Bus.Get(),
			ControlKnobs:           sys.ControlKnobs(),
			TestOnlyPacketListener: new(memnet.Network),
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(e.Close)
		sys.Set(e)
		b := newLocalBackendWithSysAndTestControl(t, false, sys, func(tb testing.TB, opts controlclient.Options) controlclient.Client {
			cc = newClient(tb, opts)
			return cc
		})
		wantParked := func(want bool, when string) {
			t.Helper()
			synctest.Wait()
			if got := cc.paused.Load(); got != want {
				t.Fatalf("%s: paused = %v; want %v", when, got, want)
			}
			if in := b.HealthTracker().CurrentState().Warnings["not-in-map-poll"]; want && in.WarnableCode != "" {
				t.Errorf("%s: health warning while parked: %+v", when, in)
			}
		}
		nm := func() *netmap.NetworkMap {
			return &netmap.NetworkMap{SelfNode: (&tailcfg.Node{MachineAuthorized: true}).View()}
		}
		if err := b.Start(ipn.Options{}); err != nil {
			t.Fatal(err)
		}
		if _, err := b.EditPrefs(&ipn.MaskedPrefs{Prefs: ipn.Prefs{WantRunning: true}, WantRunningSet: true}); err != nil {
			t.Fatal(err)
		}
		b.ControlKnobs().LowPower.Store(true)
		cc.send(sendOpt{loginFinished: true, nm: nm()})
		time.Sleep(time.Minute)
		wantParked(false, "while starting") // or we'd never leave Starting

		b.setWgengineStatus(&wgengine.Status{AsOf: time.Now(), DERPs: 1}, nil)
		if got := b.State(); got != ipn.Running {
			t.Fatalf("state = %v; want Running", got)
		}
		wantParked(false, "just after start")
		time.Sleep(lowPowerParkDelay + time.Second)
		wantParked(true, "once in sync")

		b.lowPowerWake(false)
		wantParked(true, "traffic, with a fresh netmap")
		time.Sleep(2 * time.Minute)
		b.lowPowerWake(true)
		wantParked(false, "lost a path")
		cc.send(sendOpt{nm: nm()})
		time.Sleep(lowPowerParkDelay + time.Second)
		wantParked(true, "in sync again")

		time.Sleep(12 * time.Hour)
		wantParked(true, "idle for hours")
		b.lowPowerWake(false)
		wantParked(false, "traffic, with a stale netmap")
		time.Sleep(lowPowerSyncTimeout + time.Second)
		wantParked(true, "control didn't answer")
		b.lowPowerWake(false)
		wantParked(false, "traffic after control didn't answer")
		cc.send(sendOpt{nm: nm()})
		time.Sleep(lowPowerParkDelay + time.Second)
		wantParked(true, "in sync after control came back")

		if _, err := b.EditPrefs(&ipn.MaskedPrefs{Prefs: ipn.Prefs{Hostname: "foo"}, HostnameSet: true}); err != nil {
			t.Fatal(err)
		}
		wantParked(false, "prefs changed")

		b.ControlKnobs().LowPower.Store(false)
		cc.send(sendOpt{nm: nm()})
		time.Sleep(time.Hour)
		wantParked(false, "low-power mode off")

		// A new control client must not start out parked.
		b.ControlKnobs().LowPower.Store(true)
		cc.send(sendOpt{nm: nm()})
		time.Sleep(lowPowerParkDelay + time.Second)
		wantParked(true, "low-power mode on again")
		oldCC := cc
		if err := b.Start(ipn.Options{}); err != nil {
			t.Fatal(err)
		}
		if cc == oldCC {
			t.Fatal("no new control client")
		}
		if cc.opts.StartPaused {
			t.Error("new control client started paused")
		}
		time.Sleep(time.Hour)
		wantParked(false, "new control client, without a netmap yet")

		// Neither must one that's stopped and started by the user.
		cc.send(sendOpt{loginFinished: true, nm: nm()})
		b.setWgengineStatus(&wgengine.Status{AsOf: time.Now(), DERPs: 1}, nil)
		time.Sleep(lowPowerParkDelay + time.Second)
		wantParked(true, "new control client in sync")
		for _, up := range []bool{false, true} {
			if _, err := b.EditPrefs(&ipn.MaskedPrefs{Prefs: ipn.Prefs{WantRunning: up}, WantRunningSet: true}); err != nil {
				t.Fatal(err)
			}
		}
		wantParked(false, "after stopping and starting")
	})
}
