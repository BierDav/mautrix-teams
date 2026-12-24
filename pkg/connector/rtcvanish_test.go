// mautrix-teams - A Matrix-Microsoft Teams puppeting bridge.
// Copyright (C) 2026 Sandwich
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.
package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// stateBot records the state events the bridge bot sends.
type stateBot struct {
	bridgev2.MatrixAPI
	sent []string
}

func (b *stateBot) SendState(_ context.Context, roomID id.RoomID, evtType event.Type, stateKey string, content *event.Content, _ time.Time) (*mautrix.RespSendEvent, error) {
	raw, err := json.Marshal(content)
	b.sent = append(b.sent, fmt.Sprintf("%s %s %s %s", roomID, evtType.Type, stateKey, raw))
	return &mautrix.RespSendEvent{}, err
}

// teamsCall is the Teams side of a call, closed when Teams ends it.
type teamsCall chan struct{}

func (c teamsCall) Ended() <-chan struct{} { return c }
func (c teamsCall) EndReason() error       { return nil }

// A Matrix user whose client crashed or lost its network sends no hang-up:
// LiveKit's participant update is all the bridge gets.
func TestVanishedMatrixUserLeavesTheTeamsCall(t *testing.T) {
	const (
		alice  = "@alice:hs.example:PHONE"
		laptop = "@alice:hs.example:LAPTOP"
		bob    = "@bob:hs.example:WEB"
		ghost  = "@teams_bob:hs.example:" + ghostCallDevice
		// Not a participant: the bridge's own connection to LiveKit.
		bridge = "bridge"
	)
	type update struct {
		after    time.Duration
		identity string
		here     bool
	}
	for name, c := range map[string]struct {
		updates []update
		// When Teams ends the call by itself, counted alike; 0 for never.
		teamsEnds time.Duration
		// When the bridge leaves, counted from the first update; 0 for never.
		ends time.Duration
		// The user is still in the call then.
		stays bool
	}{
		"stays in the call":              {updates: []update{{0, alice, true}}, ends: 0},
		"vanishes":                       {updates: []update{{0, alice, true}, {time.Hour, alice, false}}, ends: time.Hour + vanishedGrace},
		"reconnects in time":             {updates: []update{{0, alice, true}, {time.Hour, alice, false}, {vanishedGrace - 5*time.Second, alice, true}}, ends: 0},
		"vanishes again after a return":  {updates: []update{{0, alice, true}, {time.Hour, alice, false}, {30 * time.Second, alice, true}, {10 * time.Second, alice, false}}, ends: time.Hour + 40*time.Second + vanishedGrace},
		"another Matrix user stays":      {updates: []update{{0, alice, true}, {0, bob, true}, {time.Hour, alice, false}}, ends: 0},
		"their other device stays":       {updates: []update{{0, alice, true}, {0, laptop, true}, {time.Hour, alice, false}}, ends: 0},
		"the last Matrix user vanishes":  {updates: []update{{0, alice, true}, {0, bob, true}, {time.Hour, alice, false}, {time.Hour, bob, false}}, ends: 2*time.Hour + vanishedGrace},
		"the bridge loses LiveKit":       {updates: []update{{0, alice, true}, {time.Hour, bridge, false}}, ends: time.Hour + vanishedGrace},
		"Teams participants don't count": {updates: []update{{0, alice, true}, {0, ghost, true}, {time.Hour, alice, false}}, ends: time.Hour + vanishedGrace},
		"Teams ends the call":            {updates: []update{{0, alice, true}}, teamsEnds: time.Hour, ends: time.Hour, stays: true},
		"Teams ends it after a crash":    {updates: []update{{0, alice, true}, {time.Hour, alice, false}}, teamsEnds: time.Hour + 10*time.Second, ends: time.Hour + 10*time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const roomID = id.RoomID("!call:hs.example")
				bc := newBridgedCall(context.Background())
				bc.roomID, bc.matrixIdentity, bc.publisher = roomID, alice, lksdk.NewRoom(nil)
				live := &liveCall{bridged: bc}
				bot := &stateBot{}
				client := &TeamsClient{Main: &TeamsConnector{br: &bridgev2.Bridge{Bot: bot}}, liveCalls: map[id.RoomID]*liveCall{roomID: live}}
				start, left := time.Now(), time.Duration(0)
				bc.onClose(func() { left = time.Since(start) })
				ended := make(teamsCall)
				if c.teamsEnds != 0 {
					time.AfterFunc(c.teamsEnds, func() { close(ended) })
				}
				go client.holdBridgedCall(context.Background(), live, bc, ended)
				for _, u := range c.updates {
					time.Sleep(u.after)
					if u.identity == bridge {
						bc.publisher.OnDisconnected(livekit.DisconnectReason_SIGNAL_CLOSE)
						continue
					}
					state := livekit.ParticipantInfo_ACTIVE
					if !u.here {
						state = livekit.ParticipantInfo_DISCONNECTED
					}
					bc.publisher.OnParticipantUpdate([]*livekit.ParticipantInfo{{Sid: "PA_" + u.identity, Identity: u.identity, State: state}})
				}
				time.Sleep(24 * time.Hour)
				synctest.Wait()
				// The room is looked at once a second.
				if (left - c.ends).Abs() > 2*time.Second {
					t.Errorf("the bridge left Teams after %s, want %s (0s: never)", left, c.ends)
				}
				if gone := live.bridged == nil; gone != (c.ends != 0) {
					t.Errorf("the room's call has no bridged user: %v", gone)
				}
				// Element Call joins with the same membership again, which is an
				// event for the bridge only once the old one is gone.
				var cleared []string
				if c.ends != 0 && !c.stays {
					cleared = []string{"!call:hs.example org.matrix.msc3401.call.member _@alice:hs.example_PHONE_m.call {}"}
				}
				if !slices.Equal(bot.sent, cleared) {
					t.Errorf("state sent: %q, want %q", bot.sent, cleared)
				}
				bc.close()
			})
		})
	}
}

// A client that lost LiveKit but is still open sends its membership again when
// the bridge empties it. Joining Teams for it would show the user coming and
// going there every minute.
func TestTeamsWaitsForTheMatrixUser(t *testing.T) {
	arrive := func(room *lksdk.Room, identity string) {
		room.OnParticipantUpdate([]*livekit.ParticipantInfo{{Sid: "PA_" + identity, Identity: identity, State: livekit.ParticipantInfo_ACTIVE}})
	}
	for name, c := range map[string]struct {
		then func(room *lksdk.Room, leave context.CancelFunc)
		ok   bool
	}{
		"they arrive":  {func(room *lksdk.Room, _ context.CancelFunc) { arrive(room, "@alice:hs.example:PHONE") }, true},
		"they hang up": {func(_ *lksdk.Room, leave context.CancelFunc) { leave() }, false},
		"the bridge loses LiveKit": {func(room *lksdk.Room, _ context.CancelFunc) {
			room.OnDisconnected(livekit.DisconnectReason_SIGNAL_CLOSE)
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				room := lksdk.NewRoom(nil)
				arrive(room, "@teamsbot:hs.example:"+ghostCallDevice)
				ctx, leave := context.WithCancel(context.Background())
				defer leave()
				done := make(chan error, 1)
				go func() { done <- waitForMatrixUser(ctx, room) }()
				time.Sleep(4 * time.Hour)
				select {
				case err := <-done:
					t.Fatalf("Teams didn't wait for the Matrix user: %v", err)
				default:
				}
				c.then(room, leave)
				time.Sleep(time.Second)
				select {
				case err := <-done:
					if (err == nil) != c.ok {
						t.Errorf("waiting ended with %v", err)
					}
				default:
					t.Error("still waiting")
				}
			})
		})
	}
}

// Raising a hand while the bridge waits for the user must not reach for the
// Teams call that isn't there yet.
func TestReactionBeforeTeamsIsUp(t *testing.T) {
	s := newCallServer(t, false)
	client := callBridge(t, s, t.TempDir(), false, "8:orgid:owner")[0]
	bc := newBridgedCall(context.Background())
	client.liveCallsLock.Lock()
	client.liveCalls = map[id.RoomID]*liveCall{callChat: {bridged: bc}}
	client.liveCallsLock.Unlock()
	called := 0
	count := func(*bridgedCall) { called++ }
	client.Main.withBridgedCall(context.Background(), callOwner, callChat, count)
	if called != 0 {
		t.Error("the call was used before Teams was up")
	}
	bc.ready.Store(true)
	client.Main.withBridgedCall(context.Background(), callOwner, callChat, count)
	if called != 1 {
		t.Error("the call can't be used once Teams is up")
	}
}
