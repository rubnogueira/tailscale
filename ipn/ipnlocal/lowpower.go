// Copyright (c) Tailscale Inc & contributors
// SPDX-License-Identifier: BSD-3-Clause

package ipnlocal

import (
	"time"

	"tailscale.com/ipn"
	"tailscale.com/syncs"
	"tailscale.com/tstime"
)

// In low-power mode (see [nodecap.LowPower] and magicsock's lowpower.go), the
// connection to the control server is "parked", meaning closed, when we're up
// to date. It's reopened when traffic to a peer has turned the radio on anyway,
// if it's been a while or if we've lost contact with a peer.
const (
	// lowPowerParkDelay is how long to stay connected to control after a
	// netmap arrives, to send any updates of our own.
	lowPowerParkDelay = 3 * time.Second

	// lowPowerSyncInterval is how old our netmap can get before we use the
	// next burst of traffic as an opportunity to update it.
	lowPowerSyncInterval = 30 * time.Minute

	// lowPowerSyncTimeout is how long to wait for a netmap before giving up
	// until the next opportunity, and the minimum time between attempts.
	lowPowerSyncTimeout = time.Minute
)

// lowPowerState is LocalBackend's low-power mode state. It's guarded by
// LocalBackend.mu.
type lowPowerState struct {
	on          bool
	parked      bool      // whether the control client is parked
	lastSync    time.Time // when we last got a full netmap
	lastAttempt time.Time // when we last unparked
	parkTimer   tstime.TimerController
}

// updateLowPowerLocked turns low-power mode on or off according to the current
// state and control knobs.
//
// It's only on in the Running state, as we need a DERP connection to get there.
func (b *LocalBackend) updateLowPowerLocked() {
	syncs.RequiresMutex(&b.mu)
	on := b.state == ipn.Running && b.ControlKnobs().LowPower.Load()
	if on == b.lowPower.on {
		return
	}
	b.logf("low-power mode: %v", on)
	b.lowPower.on = on
	mc := b.MagicConn()
	if on {
		mc.SetLowPowerWakeFunc(b.lowPowerWake)
		b.scheduleParkControlLocked(lowPowerParkDelay)
	} else {
		mc.SetLowPowerWakeFunc(nil)
		b.unparkControlLocked()
	}
	mc.SetLowPower(on)
}

// noteLowPowerNetmapLocked is called when a full netmap arrives from control.
func (b *LocalBackend) noteLowPowerNetmapLocked() {
	syncs.RequiresMutex(&b.mu)
	b.lowPower.lastSync = b.clock.Now()
	if b.lowPower.on {
		b.scheduleParkControlLocked(lowPowerParkDelay)
	}
}

func (b *LocalBackend) scheduleParkControlLocked(d time.Duration) {
	syncs.RequiresMutex(&b.mu)
	if t := b.lowPower.parkTimer; t != nil {
		t.Stop()
	}
	b.lowPower.parkTimer = b.clock.AfterFunc(d, func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		if b.lowPower.on && !b.lowPower.parked && b.cc != nil {
			b.setControlParkedLocked(true)
			b.pauseOrResumeControlClientLocked()
		}
	})
}

// unparkControlLocked makes the control client run again, if it was parked, for
// at least long enough to sync. The caller must arrange for a call to
// pauseOrResumeControlClientLocked.
func (b *LocalBackend) unparkControlLocked() {
	syncs.RequiresMutex(&b.mu)
	if !b.lowPower.parked {
		return
	}
	b.lowPower.lastAttempt = b.clock.Now()
	b.setControlParkedLocked(false)
	if b.lowPower.on {
		b.scheduleParkControlLocked(lowPowerSyncTimeout)
	}
}

// resetControlParkingLocked is called when b.cc goes away. The next one starts
// out unparked, and is parked once it's got a netmap.
func (b *LocalBackend) resetControlParkingLocked() {
	syncs.RequiresMutex(&b.mu)
	if t := b.lowPower.parkTimer; t != nil {
		t.Stop()
		b.lowPower.parkTimer = nil
	}
	if b.lowPower.parked {
		b.setControlParkedLocked(false)
	}
}

func (b *LocalBackend) setControlParkedLocked(v bool) {
	syncs.RequiresMutex(&b.mu)
	b.lowPower.parked = v
	b.health.SetMapPollParked(v)
}

// lowPowerWake is called by magicsock when it starts sending after being idle,
// or if a direct path to a peer was lost.
func (b *LocalBackend) lowPowerWake(pathLost bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	lp := &b.lowPower
	if !lp.on || !lp.parked || b.clock.Since(lp.lastAttempt) < lowPowerSyncTimeout {
		return
	}
	if age := b.clock.Since(lp.lastSync); age < lowPowerSyncInterval && !(pathLost && age > lowPowerSyncTimeout) {
		return
	}
	b.unparkControlLocked()
	b.pauseOrResumeControlClientLocked()
}
