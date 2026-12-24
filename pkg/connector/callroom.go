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
	"cmp"
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/livekit/protocol/livekit"
	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-teams/pkg/matrixrtc"
	"go.mau.fi/mautrix-teams/pkg/teamsid"
)

// Element Call encrypts the media of a call in an encrypted room, which the
// bridge can't undo. So the calls of an encrypted chat run in a room of their
// own that isn't encrypted and carries nothing else. The key-value store maps
// the chat to that room (callRoomKey), and every room made for calls back to
// the key it is kept under (madeForCallsKey).
const callRoomPrefix = "call_room:"

func callRoomKey(chatRoom id.RoomID) database.Key {
	return database.Key(callRoomPrefix + chatRoom.String())
}

func madeForCallsKey(roomID id.RoomID) database.Key {
	return database.Key("made_for_calls:" + roomID.String())
}

func callLinkKey(chatRoom id.RoomID) database.Key {
	return database.Key("call_link:" + chatRoom.String())
}

var errEncryptedRoom = errors.New("the room is encrypted")

// roomEncrypted asks the homeserver, since the bridge's own copy of the room
// state can lag behind it.
func (tc *TeamsConnector) roomEncrypted(ctx context.Context, roomID id.RoomID) (bool, error) {
	matrixAPI, ok := tc.br.Matrix.(bridgev2.MatrixConnectorWithArbitraryRoomState)
	if !ok {
		return false, errors.New("the Matrix connector can't read room state")
	}
	_, err := matrixAPI.GetStateEvent(ctx, roomID, event.StateEncryption, "")
	if errors.Is(err, mautrix.MNotFound) {
		return false, nil
	}
	return err == nil, err
}

// callsEncrypted is roomEncrypted for refusing calls: a room whose state can't
// be read counts as encrypted.
func (tc *TeamsConnector) callsEncrypted(ctx context.Context, roomID id.RoomID) bool {
	encrypted, err := tc.roomEncrypted(ctx, roomID)
	if err != nil {
		warnMatrix(zerolog.Ctx(ctx), err, "Failed to read whether a room is encrypted")
	}
	return encrypted || err != nil
}

// callRoomOf is the room the chat's calls run in: its call room when it has
// one, otherwise the chat's own.
func (tc *TeamsConnector) callRoomOf(ctx context.Context, chatRoom id.RoomID) id.RoomID {
	return cmp.Or(id.RoomID(tc.br.DB.KV.Get(ctx, callRoomKey(chatRoom))), chatRoom)
}

// callPortal is the portal whose calls run in the room.
func (tc *TeamsConnector) callPortal(ctx context.Context, roomID id.RoomID) (*bridgev2.Portal, error) {
	if chatRoom, ok := strings.CutPrefix(tc.br.DB.KV.Get(ctx, madeForCallsKey(roomID)), callRoomPrefix); ok {
		roomID = id.RoomID(chatRoom)
	}
	return tc.br.GetPortalByMXID(ctx, roomID)
}

// callRoom is callRoomOf for a call about to run there: it makes the call room
// of an encrypted chat when there is none to use, and has the user in it.
func (t *TeamsClient) callRoom(ctx context.Context, chatRoom id.RoomID) (id.RoomID, error) {
	encrypted, err := t.Main.roomEncrypted(ctx, chatRoom)
	if err != nil || !encrypted {
		return chatRoom, err
	}
	portal, err := t.Main.br.GetPortalByMXID(ctx, chatRoom)
	if err != nil {
		return "", err
	} else if portal == nil {
		return "", errors.New("the room isn't a Teams chat")
	}
	return t.keptCallRoom(ctx, t.UserLogin.User, callRoomKey(chatRoom), "Calls: "+cmp.Or(portal.Name, "Teams chat"))
}

// keptCallRoom is the room made for calls that is kept under key, or a new one
// when there is none, the bridge or the user can't get in, or it is encrypted.
func (t *TeamsClient) keptCallRoom(ctx context.Context, user *bridgev2.User, key database.Key, name string) (id.RoomID, error) {
	t.Main.callRoomLock.Lock()
	defer t.Main.callRoomLock.Unlock()
	kv, bot := t.Main.br.DB.KV, t.Main.br.Bot
	roomID := id.RoomID(kv.Get(ctx, key))
	usable := roomID != "" && bot.EnsureJoined(ctx, roomID) == nil && bot.EnsureInvited(ctx, roomID, user.MXID) == nil
	if usable {
		encrypted, err := t.Main.roomEncrypted(ctx, roomID)
		if err != nil {
			return "", err
		}
		usable = !encrypted
	}
	if !usable {
		var err error
		if roomID, err = t.createCallRoom(ctx, user, name); err != nil {
			return "", err
		}
		kv.Set(ctx, key, roomID.String())
	}
	kv.Set(ctx, madeForCallsKey(roomID), string(key))
	if puppet := user.DoublePuppet(ctx); puppet != nil {
		if err := puppet.EnsureJoined(ctx, roomID); err != nil {
			zerolog.Ctx(ctx).Warn().Err(err).Msg("Failed to join the meeting room as the user")
		}
	}
	return roomID, nil
}

// createCallRoom makes a room without encryption, past ASIntent.CreateRoom,
// which adds it to every room when encryption.default is on. Only the bridge
// can write messages there: they would go nowhere, and not encrypted.
func (t *TeamsClient) createCallRoom(ctx context.Context, user *bridgev2.User, name string) (id.RoomID, error) {
	bot, ok := t.Main.br.Bot.(*matrix.ASIntent)
	if !ok {
		return "", errors.New("bridge bot has no appservice intent")
	}
	req := &mautrix.ReqCreateRoom{
		Preset: "private_chat",
		Name:   name + " (not encrypted)",
		Topic:  "Only for Teams calls. This room is not encrypted.",
		Invite: []id.UserID{user.MXID},
		PowerLevelOverride: &event.PowerLevelsEventContent{Events: map[string]int{
			matrixrtc.MemberEvent.Type: 0, event.EventMessage.Type: 100,
		}},
	}
	if !bot.Connector.Config.Matrix.FederateRooms {
		req.CreationContent = map[string]any{"m.federate": false}
	}
	resp, err := bot.Matrix().CreateRoom(ctx, req)
	if err != nil {
		return "", err
	}
	// The bot holds some calls; name its tile after the meeting rather than the
	// bridge.
	tile := &event.Content{Parsed: &event.MemberEventContent{Membership: event.MembershipJoin, Displayname: "Teams meeting"}}
	if _, err := bot.SendState(ctx, resp.RoomID, event.StateMember, bot.GetMXID().String(), tile, time.Time{}); err != nil {
		zerolog.Ctx(ctx).Warn().Err(err).Msg("Failed to name the bridge bot after the meeting")
	}
	return resp.RoomID, nil
}

// sendCallEvent sends an event of a call as it is. That goes past the bridge's
// encryption, so it refuses to send to an encrypted room.
func (t *TeamsClient) sendCallEvent(ctx context.Context, intent *appservice.IntentAPI, roomID id.RoomID, eventType event.Type, content any) (*mautrix.RespSendEvent, error) {
	if encrypted, err := t.Main.roomEncrypted(ctx, roomID); err != nil {
		return nil, err
	} else if encrypted {
		return nil, errEncryptedRoom
	}
	return intent.SendMessageEvent(ctx, roomID, eventType, content)
}

// sendCallNotice sends a notice of the bot to a call's room. Rooms made for
// calls get it unencrypted even with encryption.require on; any other room, or
// one that got encrypted, gets it the way the bridge sends everything.
func (t *TeamsClient) sendCallNotice(ctx context.Context, roomID id.RoomID, content *event.Content) (*mautrix.RespSendEvent, error) {
	if bot, ok := t.Main.br.Bot.(*matrix.ASIntent); ok && t.Main.br.DB.KV.Get(ctx, madeForCallsKey(roomID)) != "" {
		if resp, err := t.sendCallEvent(ctx, bot.Matrix(), roomID, event.EventMessage, content); !errors.Is(err, errEncryptedRoom) {
			return resp, err
		}
	}
	return t.Main.br.Bot.SendMessage(ctx, roomID, event.EventMessage, content, nil)
}

// linkCallRoom points an encrypted chat to its call room for a call running
// there, once per meeting: started tells meetings apart across restarts.
func (t *TeamsClient) linkCallRoom(ctx context.Context, chatRoom, callRoom id.RoomID, started time.Time) {
	if callRoom == chatRoom {
		return
	}
	kv, start := t.Main.br.DB.KV, strconv.FormatInt(started.Unix(), 10)
	if !started.IsZero() && kv.Get(ctx, callLinkKey(chatRoom)) == start {
		return
	}
	text := "Join this chat's Teams call in " + callRoom.URI().MatrixToURL() + ". That room is only for calls and isn't encrypted."
	if t.tell(ctx, chatRoom, text) && !started.IsZero() {
		kv.Set(ctx, callLinkKey(chatRoom), start)
	}
}

// tell sends a notice about a call and reports whether that worked.
func (t *TeamsClient) tell(ctx context.Context, roomID id.RoomID, text string) bool {
	content := &event.Content{Parsed: &event.MessageEventContent{MsgType: event.MsgNotice, Body: text}}
	_, err := t.sendCallNotice(ctx, roomID, content)
	if err != nil {
		warnMatrix(zerolog.Ctx(ctx), err, "Failed to send a notice about a call")
	}
	return err == nil
}

// callPlace says where the calls of a bridged chat are joined.
func (t *TeamsClient) callPlace(ctx context.Context, chatRoom id.RoomID) string {
	roomID, err := t.callRoom(ctx, chatRoom)
	if err != nil {
		warnMatrix(zerolog.Ctx(ctx), err, "Failed to prepare the call room of a chat")
	}
	if err != nil || roomID == chatRoom {
		return "there"
	}
	return "in " + roomID.URI().MatrixToURL() + ", which isn't encrypted"
}

// chatCallParticipants lists the participants of calls that run in the chat's
// own room; those in a call room have no place in the chat.
func (t *TeamsClient) chatCallParticipants(ctx context.Context, threadID string) []string {
	participants := t.callParticipants(threadID)
	if len(participants) == 0 {
		return nil
	}
	chatRoom := t.portalRoom(ctx, teamsid.MakePortalKey(threadID, t.UserLogin.ID, t.splitPortals()))
	if chatRoom != "" && t.Main.callRoomOf(ctx, chatRoom) != chatRoom {
		return nil
	}
	return participants
}

// refuseEncryptedCall reports whether the call a Matrix user joined in the
// room is encrypted, and tells them where to call instead.
func (t *TeamsClient) refuseEncryptedCall(ctx context.Context, roomID id.RoomID) bool {
	if !t.Main.callsEncrypted(ctx, roomID) {
		return false
	}
	t.tellEncrypted(ctx, roomID)
	return true
}

func (t *TeamsClient) tellEncrypted(ctx context.Context, roomID id.RoomID) {
	zerolog.Ctx(ctx).Warn().Msg("Not passing an encrypted call on to Teams")
	text := "This call is encrypted, which Teams can't play, so it isn't passed on. Please leave it."
	if portal, err := t.Main.callPortal(ctx, roomID); err == nil && portal != nil {
		if callRoom, err := t.callRoom(ctx, portal.MXID); err != nil {
			warnMatrix(zerolog.Ctx(ctx), err, "Failed to prepare the call room of a chat")
		} else if callRoom != roomID {
			text += " Start or join it in " + callRoom.URI().MatrixToURL() + " instead, which isn't encrypted."
		}
	}
	t.tell(ctx, roomID, text)
}

// refuseTrack keeps an encrypted track of the Matrix user away from Teams and
// ends the call. It is the last guard: such a track means that Element Call
// takes the room for encrypted or was given a key.
func (bc *bridgedCall) refuseTrack(info *livekit.TrackInfo) bool {
	if info.GetEncryption() == livekit.Encryption_NONE {
		return false
	}
	bc.refuse()
	return true
}
