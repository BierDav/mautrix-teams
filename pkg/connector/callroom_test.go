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
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/livekit/protocol/livekit"
	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-teams/pkg/matrixrtc"
	"go.mau.fi/mautrix-teams/pkg/msteams"
	"go.mau.fi/mautrix-teams/pkg/teamsid"
)

const (
	callChat  id.RoomID = "!chat:example.com"
	callOwner id.UserID = "@owner:example.com"
)

type roomEvent struct {
	room    id.RoomID
	evtType string
	state   bool
	body    string
}

// callServer is a homeserver that records what the bridge does. It fails the
// test when an encrypted room gets a message event that isn't encrypted.
type callServer struct {
	*testing.T
	url       string
	lock      sync.Mutex
	encrypted map[id.RoomID]bool
	created   []map[string]any
	sent      []roomEvent
	names     []string
	broken    bool
}

func newCallServer(t *testing.T, encryptedChat bool) *callServer {
	s := &callServer{T: t, encrypted: map[id.RoomID]bool{callChat: encryptedChat}}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	s.url = srv.URL
	return s
}

func (s *callServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.lock.Lock()
	defer s.lock.Unlock()
	var body map[string]any
	_ = json.NewDecoder(r.Body).Decode(&body)
	path := strings.Split(strings.TrimPrefix(r.URL.Path, "/_matrix/client/v3/"), "/")
	answer := func(status int, content any) {
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(content)
	}
	var room id.RoomID
	action := path[0]
	if action == "rooms" {
		room, action = id.RoomID(path[1]), path[2]
	}
	switch {
	case action == "account":
		answer(200, map[string]any{"user_id": r.URL.Query().Get("user_id")})
	case action == "register":
		answer(200, map[string]any{})
	case action == "profile" && r.Method == http.MethodPut:
		s.names = append(s.names, fmt.Sprint(body["displayname"]))
		answer(200, map[string]any{})
	case action == "createRoom":
		s.created = append(s.created, body)
		room = id.RoomID(fmt.Sprintf("!call%d:example.com", len(s.created)))
		initial, _ := json.Marshal(body["initial_state"])
		s.encrypted[room] = strings.Contains(string(initial), "m.room.encryption")
		answer(200, map[string]any{"room_id": room})
	case action == "join" || action == "invite":
		answer(200, map[string]any{"room_id": room})
	case action == "state" && r.Method == http.MethodGet && s.broken:
		answer(500, map[string]any{"errcode": "M_UNKNOWN"})
	case action == "state" && r.Method == http.MethodGet && len(path) == 3:
		answer(200, []any{})
	case action == "state" && r.Method == http.MethodGet && path[3] == "m.room.encryption" && s.encrypted[room]:
		answer(200, map[string]any{"type": path[3], "state_key": "", "content": map[string]any{"algorithm": id.AlgorithmMegolmV1}})
	case action == "state" && r.Method == http.MethodGet && path[3] == "m.room.power_levels":
		answer(200, map[string]any{"type": path[3], "state_key": "", "content": map[string]any{"events": map[string]any{matrixrtc.MemberEvent.Type: 0}}})
	case (action == "state" || action == "send") && r.Method == http.MethodPut:
		sent := roomEvent{room: room, evtType: path[3], state: action == "state"}
		sent.body, _ = body["body"].(string)
		if sent.body == "" && len(body) > 0 {
			raw, _ := json.Marshal(body)
			sent.body = string(raw)
		}
		if !sent.state && s.encrypted[room] && sent.evtType != event.EventEncrypted.Type {
			s.Errorf("the encrypted room %s got an unencrypted %s: %s", room, sent.evtType, sent.body)
		}
		s.sent = append(s.sent, sent)
		answer(200, map[string]any{"event_id": fmt.Sprintf("$%d", len(s.sent))})
	default:
		answer(404, map[string]any{"errcode": "M_NOT_FOUND"})
	}
}

// events lists the bodies of what the room got of this type.
func (s *callServer) events(room id.RoomID, evtType event.Type) (bodies []string) {
	s.lock.Lock()
	defer s.lock.Unlock()
	for _, sent := range s.sent {
		if sent.room == room && sent.evtType == evtType.Type {
			bodies = append(bodies, sent.body)
		}
	}
	return bodies
}

func (s *callServer) roomsMade() int {
	s.lock.Lock()
	defer s.lock.Unlock()
	return len(s.created)
}

func (s *callServer) set(change func()) {
	s.lock.Lock()
	defer s.lock.Unlock()
	change()
}

// readableCrypto stands in for the bridge's encryption: it makes an encrypted
// event whose ciphertext the tests can read.
type readableCrypto struct{ matrix.Crypto }

func (readableCrypto) Encrypt(_ context.Context, _ id.RoomID, _ event.Type, content *event.Content) error {
	plain, err := json.Marshal(content)
	*content = event.Content{Raw: map[string]any{"algorithm": id.AlgorithmMegolmV1, "body": string(plain)}}
	return err
}

// callBridge starts a bridge on the database in dir with encryption.default
// and require as given, and returns the owner's logins in the chat.
func callBridge(t *testing.T, s *callServer, dir string, encryption bool, logins ...networkid.UserLoginID) []*TeamsClient {
	t.Helper()
	ctx := context.Background()
	db, err := dbutil.NewWithDialect("file:"+filepath.Join(dir, "bridge.db")+"?_txlock=immediate", "sqlite3-fk-wal")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	cfg := &bridgeconfig.Config{
		Homeserver:   bridgeconfig.HomeserverConfig{Address: s.url, Domain: "example.com"},
		AppService:   bridgeconfig.AppserviceConfig{ASToken: "as", HSToken: "hs", UsernameTemplate: "teams_{{.}}", Bot: bridgeconfig.BotUserConfig{Username: "teamsbot"}},
		DoublePuppet: bridgeconfig.DoublePuppetConfig{Secrets: map[string]string{"example.com": "as_token:puppet"}},
		Encryption:   bridgeconfig.EncryptionConfig{Allow: true, Default: encryption, Require: encryption},
	}
	tc := &TeamsConnector{transport: matrixrtc.Transport{Type: "livekit", ServiceURL: "https://jwt.example.com"}}
	tc.Config.Calls.ElementCall = true
	mx := matrix.NewConnector(cfg)
	br := bridgev2.NewBridge("msteams", db, zerolog.Nop(), &bridgeconfig.BridgeConfig{}, mx, tc, commands.NewProcessor)
	br.BackgroundCtx = ctx
	mx.Crypto = readableCrypto{}
	br.Bot = mx.BotIntent()
	if err = errors.Join(br.DB.Upgrade(ctx), mx.StateStore.Upgrade(ctx)); err != nil {
		t.Fatal(err)
	}
	user, err := br.GetUserByMXID(ctx, callOwner)
	if err != nil {
		t.Fatal(err)
	}
	if portal, _ := br.DB.Portal.GetByMXID(ctx, callChat); portal == nil {
		err = errors.Join(
			br.DB.Portal.Insert(ctx, &database.Portal{BridgeID: br.ID, PortalKey: teamsid.MakePortalKey(aliceMRI, "", false), MXID: callChat, Name: "Project review", Metadata: &PortalMetadata{}}),
			br.DB.Ghost.Insert(ctx, &database.Ghost{ID: teamsid.MakeUserID(aliceMRI), Name: "Alice Example", NameSet: true, AvatarSet: true}),
			mx.StateStore.SetMembership(ctx, callChat, br.Bot.GetMXID(), event.MembershipJoin),
		)
	}
	if s.encrypted[callChat] {
		err = errors.Join(err, mx.StateStore.SetEncryptionEvent(ctx, callChat, &event.EncryptionEventContent{Algorithm: id.AlgorithmMegolmV1}))
	}
	if err != nil {
		t.Fatal(err)
	}
	var clients []*TeamsClient
	for _, login := range logins {
		if row, _ := br.DB.UserLogin.GetByID(ctx, login); row == nil {
			if err = br.DB.UserLogin.Insert(ctx, &database.UserLogin{BridgeID: br.ID, UserMXID: user.MXID, ID: login,
				Metadata: &UserLoginMetadata{UserMRI: string(login), SkypeToken: "skype", AuthToken: "aad", RefreshToken: "refresh"}}); err != nil {
				t.Fatal(err)
			}
		}
		loaded, err := br.GetExistingUserLoginByID(ctx, login)
		if err != nil {
			t.Fatal(err)
		}
		client := loaded.Client.(*TeamsClient)
		t.Cleanup(func() { _ = client.Client.Close() })
		clients = append(clients, client)
	}
	return clients
}

func chatPortal(t *testing.T, client *TeamsClient) *bridgev2.Portal {
	t.Helper()
	portal, err := client.Main.br.GetPortalByMXID(context.Background(), callChat)
	if err != nil || portal == nil {
		t.Fatalf("the chat's portal: %v", err)
	}
	return portal
}

func liveSince(minute int) *msteams.LiveMeeting {
	return &msteams.LiveMeeting{Initiator: aliceMRI, Started: time.Date(2026, 1, 1, 12, minute, 0, 0, time.UTC)}
}

const callRoom1 id.RoomID = "!call1:example.com"

func TestMeetingOfAnEncryptedChatRunsInItsCallRoom(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	s := newCallServer(t, true)
	client := callBridge(t, s, dir, true, bobMRI)[0]
	check := func(when string, members, links int) {
		t.Helper()
		if made := s.roomsMade(); made != 1 {
			t.Fatalf("%s: %d rooms made, want 1", when, made)
		}
		if got := len(s.events(callRoom1, matrixrtc.MemberEvent)); got != members {
			t.Errorf("%s: %d membership events in the call room, want %d", when, got, members)
		}
		got := s.events(callChat, event.EventEncrypted)
		if len(got) != links || !strings.Contains(got[len(got)-1], callRoom1.URI().MatrixToURL()) {
			t.Errorf("%s: the chat got %q, want %d links to the call room", when, got, links)
		}
	}

	client.syncLiveMeeting(ctx, chatPortal(t, client), liveSince(0))
	check("the meeting starts", 2, 1) // a refused delayed leave, then the membership
	req := s.created[0]
	if req["name"] != "Calls: Project review (not encrypted)" || fmt.Sprint(req["invite"]) != "["+callOwner.String()+"]" || req["preset"] != "private_chat" {
		t.Errorf("the call room was made as %v", req)
	}
	if s.encrypted[callRoom1] {
		t.Error("the call room is encrypted")
	}
	if got := s.events(callRoom1, matrixrtc.NotificationEvent); len(got) != 1 {
		t.Errorf("the call was announced %d times in its room, want once", len(got))
	}
	if got := s.events(callChat, matrixrtc.MemberEvent); len(got) != 0 {
		t.Errorf("the chat shows a call: %q", got)
	}
	if got := client.chatCallParticipants(ctx, aliceMRI); len(got) != 0 {
		t.Errorf("the call room's participants %q belong to the chat", got)
	}
	client.syncLiveMeeting(ctx, chatPortal(t, client), liveSince(0))
	check("the meeting is seen again", 2, 1)
	client.syncLiveMeeting(ctx, chatPortal(t, client), nil)
	check("the meeting ends", 3, 1)
	if len(client.liveCalls) != 0 {
		t.Error("the ended meeting is still shown")
	}

	client.syncLiveMeeting(ctx, chatPortal(t, client), liveSince(30))
	check("a second meeting starts", 5, 2)
	clients := callBridge(t, s, dir, true, bobMRI, "8:orgid:00000000-0000-0000-0000-00000000000c")
	clients[0].syncLiveMeeting(ctx, chatPortal(t, clients[0]), liveSince(30))
	check("the bridge restarted during it", 7, 2)
	clients[1].syncLiveMeeting(ctx, chatPortal(t, clients[1]), liveSince(30))
	check("the user's other login sees it too", 7, 2)
	if portal, err := clients[0].Main.callPortal(ctx, callRoom1); err != nil || portal == nil || portal.MXID != callChat {
		t.Errorf("the call room belongs to %+v (%v), want the chat", portal, err)
	}
}

func TestMeetingOfAnUnencryptedChatStaysInIt(t *testing.T) {
	ctx := context.Background()
	s := newCallServer(t, false)
	client := callBridge(t, s, t.TempDir(), false, bobMRI)[0]
	client.syncLiveMeeting(ctx, chatPortal(t, client), liveSince(0))
	if s.roomsMade() != 0 || len(s.events(callChat, matrixrtc.MemberEvent)) != 2 || len(s.events(callChat, matrixrtc.NotificationEvent)) != 1 {
		t.Errorf("%d rooms made, the chat got %+v; want the call in the chat", s.roomsMade(), s.sent)
	}
	if got := client.chatCallParticipants(ctx, aliceMRI); !slices.Equal(got, []string{aliceMRI}) {
		t.Errorf("participants %q, want them kept in the chat", got)
	}
}

func TestIncomingCallRingsInTheCallRoom(t *testing.T) {
	ctx := context.Background()
	s := newCallServer(t, true)
	client := callBridge(t, s, t.TempDir(), true, bobMRI)[0]
	roomID, err := client.callRoom(ctx, callChat)
	if err != nil || roomID != callRoom1 {
		t.Fatalf("call room %s: %v", roomID, err)
	}
	if _, err = client.ringInRoom(ctx, roomID, &msteams.IncomingCall{ThreadID: aliceMRI, From: aliceMRI}, nil); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		client.linkCallRoom(ctx, callChat, roomID, time.Time{})
	}
	ring := s.events(callRoom1, matrixrtc.NotificationEvent)
	if len(ring) != 1 || !strings.Contains(ring[0], `"ring"`) || !strings.Contains(ring[0], callOwner.String()) {
		t.Errorf("the call room got %q, want one ring for the user", ring)
	}
	if got := s.events(callChat, event.EventEncrypted); len(got) != 2 {
		t.Errorf("the chat got %q, want a link for each ringing call", got)
	}
}

func TestCallStartedInAnEncryptedChatIsRefused(t *testing.T) {
	ctx := context.Background()
	s := newCallServer(t, true)
	client := callBridge(t, s, t.TempDir(), true, bobMRI)[0]
	client.startBridgedCall(ctx, callChat, callOwner, "DEVICE", "$member")
	if len(client.liveCalls) != 0 || len(s.events(callChat, matrixrtc.MemberEvent)) != 0 {
		t.Errorf("calls %v, want none for the encrypted chat", client.liveCalls)
	}
	if got := s.events(callChat, event.EventEncrypted); len(got) != 1 || !strings.Contains(got[0], callRoom1.URI().MatrixToURL()) {
		t.Errorf("the chat got %q, want one notice with the call room", got)
	}
	live, err := client.startCallFromMatrix(ctx, callRoom1)
	if err != nil || live == nil || live.direct != aliceMRI {
		t.Errorf("a call started in the call room: %+v (%v), want one to the chat's other side", live, err)
	}
}

func TestCallRoomThatGotEncryptedCarriesNoCall(t *testing.T) {
	ctx := context.Background()
	s := newCallServer(t, true)
	client := callBridge(t, s, t.TempDir(), true, bobMRI)[0]
	client.syncLiveMeeting(ctx, chatPortal(t, client), liveSince(0))
	s.set(func() { s.encrypted[callRoom1] = true })
	client.startBridgedCall(ctx, callRoom1, callOwner, "DEVICE", "$member")
	if live := client.liveCalls[callRoom1]; live == nil || live.bridged != nil {
		t.Errorf("call %+v, want it shown and not bridged", live)
	}
	if got := s.events(callRoom1, event.EventEncrypted); len(got) != 1 || !strings.Contains(got[0], id.RoomID("!call2:example.com").URI().MatrixToURL()) {
		t.Errorf("the room got %q, want one notice with the room that replaces it", got)
	}
}

func TestOnlyCallRoomsGetUnencryptedNotices(t *testing.T) {
	ctx := context.Background()
	s := newCallServer(t, true)
	client := callBridge(t, s, t.TempDir(), true, bobMRI)[0]
	const plainRoom id.RoomID = "!plain:example.com"
	if err := client.Main.br.Matrix.(*matrix.Connector).StateStore.SetMembership(ctx, plainRoom, client.Main.br.Bot.GetMXID(), event.MembershipJoin); err != nil {
		t.Fatal(err)
	}
	user := client.UserLogin.User
	meeting, err := client.meetingRoom(ctx, user, msteams.MeetingCode{Code: "123", Passcode: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if again, err := client.meetingRoom(ctx, user, msteams.MeetingCode{Code: "123", Passcode: "x"}); err != nil || again != meeting || s.encrypted[meeting] {
		t.Errorf("rooms %s and %s (%v), encrypted %v; want one unencrypted room", meeting, again, err, s.encrypted[meeting])
	}
	for room, want := range map[id.RoomID]event.Type{meeting: event.EventMessage, callChat: event.EventEncrypted, plainRoom: event.EventEncrypted} {
		notice := &event.Content{Parsed: &event.MessageEventContent{MsgType: event.MsgNotice, Body: "someone waits in the lobby"}}
		if _, err := client.sendCallNotice(ctx, room, notice); err != nil {
			t.Error(err)
		}
		if got := s.events(room, want); len(got) != 1 {
			t.Errorf("%s got %q as %s, want the notice", room, got, want.Type)
		}
	}
	client.tellEncrypted(ctx, meeting)
	if got := s.events(meeting, event.EventMessage); len(got) != 2 {
		t.Errorf("the call room got %q, want it told unencrypted that an encrypted call isn't passed on", got)
	}
	bot := client.Main.br.Bot.(*matrix.ASIntent).Matrix()
	if _, err := client.sendCallEvent(ctx, bot, callChat, matrixrtc.NotificationEvent, map[string]any{}); !errors.Is(err, errEncryptedRoom) {
		t.Errorf("sending a call event to the encrypted chat: %v, want it refused", err)
	}
}

func TestUnreadableRoomStateStopsCalls(t *testing.T) {
	ctx := context.Background()
	s := newCallServer(t, true)
	client := callBridge(t, s, t.TempDir(), true, bobMRI)[0]
	s.set(func() { s.broken = true })
	if roomID, err := client.callRoom(ctx, callChat); err == nil || s.roomsMade() != 0 {
		t.Errorf("room %s, %d made; want an error and none", roomID, s.roomsMade())
	}
	if !client.Main.callsEncrypted(ctx, callChat) {
		t.Error("a room whose state can't be read counts as unencrypted")
	}
}

func TestEncryptedTrackEndsTheCall(t *testing.T) {
	for encryption, want := range map[livekit.Encryption_Type]bool{livekit.Encryption_NONE: false, livekit.Encryption_GCM: true, livekit.Encryption_CUSTOM: true} {
		bc, refused := newBridgedCall(context.Background()), false
		bc.refuse = func() { refused = true }
		if got := bc.refuseTrack(&livekit.TrackInfo{Encryption: encryption}); got != want || refused != want {
			t.Errorf("%s: kept away %v, call ended %v; want %v", encryption, got, refused, want)
		}
	}
}
