// Copyright (c) Tailscale Inc & contributors
// SPDX-License-Identifier: BSD-3-Clause

package magicsock

import (
	"time"

	"tailscale.com/derp/derphttp"
	"tailscale.com/feature/buildfeatures"
	"tailscale.com/tailcfg"
	"tailscale.com/tstime/mono"
)

// Low-power mode is for battery-powered nodes that only make outgoing
// connections. Waking a cellular modem costs seconds of radio time however
// small the packet, so its one rule is that magicsock only sends in the same
// burst as traffic the user caused, never on a timer of its own:
//
//   - no DERP home ("homeless"), and so no periodic STUN; DERP connections are
//     made on demand and dropped once idle
//   - no disco heartbeats ("silent disco")
//   - a known direct path whose trust has lapsed is re-verified by one ping
//     sent alongside the data, rather than by full discovery
//   - failed direct path discovery backs off exponentially
//
// The cost is that peers can't start connections to this node while it is
// idle, and data sent to it on an idle connection may be delayed until it
// next sends.
const (
	// lowPowerVerifyTimeout is how long a lapsed direct path has to prove
	// itself before we also use DERP and look for other paths. It's long
	// enough for a cellular radio to wake up and do a round trip.
	lowPowerVerifyTimeout = 1500 * time.Millisecond

	// lowPowerMaxUnanswered is how many batches of packets in a row can go
	// unanswered before a lapsed direct path isn't given that long.
	lowPowerMaxUnanswered = 3

	// lowPowerMaxDiscoveryBackoff is the most we wait between attempts to
	// find a direct path to a peer that's only reachable by relay.
	lowPowerMaxDiscoveryBackoff = 10 * time.Minute

	// lowPowerDERPIdle is how long a DERP connection must have been unused
	// for the next server keepalive to make us close it. The keepalive has
	// already woken the radio, so closing then costs nothing extra.
	lowPowerDERPIdle = 5 * time.Second

	// lowPowerDERPCleanupTime replaces derpInactiveCleanupTime. It's longer
	// than the DERP server's keepalive interval so that connections are
	// normally closed by the keepalive, not by a timer.
	lowPowerDERPCleanupTime = 3 * time.Minute

	// lowPowerWakeAfter is how long there must have been no traffic to any
	// peer for the next packet to count as a new burst.
	lowPowerWakeAfter = 10 * time.Second
)

// SetLowPower sets whether c is in low-power mode.
func (c *Conn) SetLowPower(v bool) {
	if c.lowPowerOn.Swap(v) == v {
		return
	}
	c.SetHomeless(v)
	c.mu.Lock()
	defer c.mu.Unlock()
	disabled := c.debugFlagsLocked().heartbeatDisabled
	c.peerMap.forEachEndpoint(func(ep *endpoint) { ep.setHeartbeatDisabled(disabled) })
}

// SetLowPowerWakeFunc sets a func to be called, in a new goroutine, when
// traffic to a peer starts a new burst in low-power mode, or (with pathLost
// set) when a direct path stopped working. It lets other subsystems do their
// periodic work while the radio is on anyway.
func (c *Conn) SetLowPowerWakeFunc(f func(pathLost bool)) { c.lowPowerWake.Store(&f) }

func (c *Conn) noteLowPowerSend(now mono.Time) {
	if last := c.lowPowerLastSend.Swap(int64(now)); now.Sub(mono.Time(last)) > lowPowerWakeAfter {
		c.callLowPowerWake(false)
	}
}

func (c *Conn) callLowPowerWake(pathLost bool) {
	if f := c.lowPowerWake.Load(); f != nil && *f != nil {
		go (*f)(pathLost)
	}
}

// lowPowerSendLocked does path maintenance for a packet about to be sent. It
// reports whether the packet must also be sent over DERP, and optionally
// returns a func to call before sending it, once de.mu is released.
//
// The func sends a ping. It goes before the data because, if we have a new
// address (having been idle behind a NAT), it's how the peer knows where to
// reply.
//
// de.mu must be held.
func (de *endpoint) lowPowerSendLocked(now mono.Time) (useDERP bool, pingFirst func()) {
	de.lowPowerUnanswered++
	if !now.After(de.trustBestAddrUntil) && de.bestAddr.ap.IsValid() {
		return false, nil
	}
	if de.lowPowerUnanswered > lowPowerMaxUnanswered {
		// The path died while in use, rather than lapsing while idle.
		de.lowPowerSuspect = true
	}
	if de.bestAddr.isDirect() && !de.lowPowerSuspect {
		if de.lowPowerVerify == nil {
			de.prepareDiscoPingLocked(de.bestAddr.epAddr, now, pingHeartbeat, 0, nil, func(send func()) { pingFirst = send })
			de.lowPowerVerifyAt = now
			de.lowPowerVerify = time.AfterFunc(lowPowerVerifyTimeout, de.lowPowerVerifyDone)
		}
		return false, pingFirst
	}
	de.lowPowerDiscoverLocked(now)
	return true, nil
}

// lowPowerVerifyDone runs lowPowerVerifyTimeout after we started re-verifying
// a direct path.
func (de *endpoint) lowPowerVerifyDone() {
	de.mu.Lock()
	defer de.mu.Unlock()
	if de.lowPowerVerify == nil {
		return // stopped, but too late to prevent this call
	}
	de.lowPowerVerify = nil
	if !de.bestAddrAt.Before(de.lowPowerVerifyAt) || !de.lastRecvUDPAny.Load().Before(de.lowPowerVerifyAt) {
		return // heard back
	}
	// The path may be dead (or just slow). Keep trying it, but stop relying
	// on it.
	de.lowPowerSuspect = true
	de.lowPowerDiscoverLocked(mono.Now())
	de.c.callLowPowerWake(true)
}

func (de *endpoint) lowPowerDiscoverLocked(now mono.Time) {
	if now.Before(de.lowPowerNextDiscovery) {
		return
	}
	de.lowPowerNextDiscovery = now.Add(min(discoPingInterval<<min(de.lowPowerFailures, 10), lowPowerMaxDiscoveryBackoff))
	de.lowPowerFailures++
	de.sendDiscoPingsLocked(now, true)
	if buildfeatures.HasNATTraversal && de.wantUDPRelayPathDiscoveryLocked(now) {
		de.discoverUDPRelayPathsLocked(now)
	}
}

// resetLowPowerLocked forgets failures to find or use a direct path, because
// we have one now or because there's a reason to think we could find one.
//
// de.mu must be held.
func (de *endpoint) resetLowPowerLocked() {
	de.lowPowerSuspect = false
	de.lowPowerFailures = 0
	de.lowPowerNextDiscovery = 0
}

// lowPowerDERPIdleLocked reports whether we're in low-power mode and the DERP
// connection to regionID hasn't been used recently.
//
// c.mu must be held.
func (c *Conn) lowPowerDERPIdleLocked(regionID tailcfg.DERPRegionID, lastRecv time.Time) bool {
	ad, ok := c.activeDerp[regionID]
	return ok && c.lowPowerOn.Load() && regionID != c.myDerp &&
		time.Since(*ad.lastWrite) > lowPowerDERPIdle && time.Since(lastRecv) > lowPowerDERPIdle
}

// closeLowPowerIdleDERP closes the DERP connection to regionID, if dc is still
// that connection and it's idle in low-power mode. It reports whether it did.
//
// c.mu must NOT be held.
func (c *Conn) closeLowPowerIdleDERP(regionID tailcfg.DERPRegionID, dc *derphttp.Client, lastRecv time.Time) bool {
	if !c.lowPowerOn.Load() {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if ad, ok := c.activeDerp[regionID]; !ok || ad.c != dc || !c.lowPowerDERPIdleLocked(regionID, lastRecv) {
		return false
	}
	c.closeDerpLocked(regionID, "low-power-idle")
	return true
}
