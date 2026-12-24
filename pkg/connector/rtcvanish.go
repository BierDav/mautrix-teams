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
	"errors"
	"strings"
	"time"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-teams/pkg/matrixrtc"
)

// vanishedGrace is how long a call goes on without anyone from Matrix in it.
// Element Call's LiveKit client tries to reconnect for 44 s on average and 66 s
// at most, counted from when it lost the connection. LiveKit drops it some 20 s
// after that, which is when the grace starts. Reloading the page drops it at
// once, and leaves the grace for loading Element and joining again.
const vanishedGrace = time.Minute

// vanished is closed once nobody from Matrix has been in the LiveKit room for
// vanishedGrace. A client that crashes or loses its network sends no hang-up,
// and its membership stays in the room for hours unless the homeserver
// supports delayed events.
func vanished(ctx context.Context, room *lksdk.Room) <-chan struct{} {
	gone := make(chan struct{})
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for seen := time.Now(); time.Since(seen) < vanishedGrace; {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			if matrixUserIn(room) {
				seen = time.Now()
			}
		}
		close(gone)
	}()
	return gone
}

// matrixUserIn tells whether anyone but the bridge's own call members, which
// all share one device ID, is in the LiveKit room.
func matrixUserIn(room *lksdk.Room) bool {
	if lostLiveKit(room) {
		return false
	}
	for _, rp := range room.GetRemoteParticipants() {
		if !strings.HasSuffix(rp.Identity(), ":"+ghostCallDevice) {
			return true
		}
	}
	return false
}

// forgetMember empties the call membership a vanished client left behind.
// Element Call sends the very same one when it joins again, and a homeserver
// makes no event of state that is already set, so the bridge would miss the
// user coming back until the membership expires.
func (t *TeamsClient) forgetMember(ctx context.Context, bc *bridgedCall) {
	device := strings.LastIndexByte(bc.matrixIdentity, ':')
	key := matrixrtc.StateKey(id.UserID(bc.matrixIdentity[:device]), bc.matrixIdentity[device+1:])
	if _, err := t.Main.br.Bot.SendState(ctx, bc.roomID, matrixrtc.MemberEvent, key, &event.Content{Raw: map[string]any{}}, time.Time{}); err != nil {
		warnMatrix(zerolog.Ctx(ctx), err, "Failed to take a vanished user out of the call")
	}
}

// waitForMatrixUser returns once the bridged client is in the LiveKit room, or
// an error when it isn't within vanishedGrace or the Teams caller it answers
// gives up. Its membership alone doesn't tell: a client that lost LiveKit but is
// still open sends it again whenever it is emptied. So the bridge leaves the
// membership of a client it gave up on alone, or it would wait again and again.
func waitForMatrixUser(ctx context.Context, room *lksdk.Room, identity string, callerGaveUp <-chan struct{}) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	timeout := time.After(vanishedGrace)
	for room.GetParticipantByIdentity(identity) == nil {
		if lostLiveKit(room) {
			return errors.New("lost LiveKit while waiting for the Matrix user")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-callerGaveUp:
			return errors.New("the Teams caller gave up before the Matrix user was in the call")
		case <-timeout:
			return errors.New("the Matrix user never got into the LiveKit room")
		case <-ticker.C:
		}
	}
	return nil
}

// lostLiveKit tells whether the bridge's own connection to the room is lost
// for good. The room still lists who was in it then.
func lostLiveKit(room *lksdk.Room) bool {
	return room.DisconnectReason() != livekit.DisconnectReason_UNKNOWN_REASON
}
