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

	"go.mau.fi/mautrix-teams/pkg/msteams"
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
		// When the bridge leaves, counted from the first update; 0 for never.
		ends time.Duration
	}{
		"stays in the call":              {[]update{{0, alice, true}}, 0},
		"vanishes":                       {[]update{{0, alice, true}, {time.Hour, alice, false}}, time.Hour + vanishedGrace},
		"never reaches LiveKit":          {[]update{{0, ghost, true}}, vanishedGrace},
		"reconnects in time":             {[]update{{0, alice, true}, {time.Hour, alice, false}, {vanishedGrace - 5*time.Second, alice, true}}, 0},
		"vanishes again after a return":  {[]update{{0, alice, true}, {time.Hour, alice, false}, {30 * time.Second, alice, true}, {10 * time.Second, alice, false}}, time.Hour + 40*time.Second + vanishedGrace},
		"another Matrix user stays":      {[]update{{0, alice, true}, {0, bob, true}, {time.Hour, alice, false}}, 0},
		"their other device stays":       {[]update{{0, alice, true}, {0, laptop, true}, {time.Hour, alice, false}}, 0},
		"the last Matrix user vanishes":  {[]update{{0, alice, true}, {0, bob, true}, {time.Hour, alice, false}, {time.Hour, bob, false}}, 2*time.Hour + vanishedGrace},
		"the bridge loses LiveKit":       {[]update{{0, alice, true}, {time.Hour, bridge, false}}, time.Hour + vanishedGrace},
		"Teams participants don't count": {[]update{{0, alice, true}, {0, ghost, true}, {time.Hour, alice, false}}, time.Hour + vanishedGrace},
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
				go client.holdBridgedCall(context.Background(), live, bc, &msteams.Call{})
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
				if c.ends != 0 {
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
