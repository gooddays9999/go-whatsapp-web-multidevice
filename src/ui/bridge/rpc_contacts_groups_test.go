package bridge

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/png"
	"strings"
	"testing"

	domainGroup "github.com/aldinokemal/go-whatsapp-web-multidevice/domains/group"
	domainUser "github.com/aldinokemal/go-whatsapp-web-multidevice/domains/user"
	bridgepb "github.com/aldinokemal/go-whatsapp-web-multidevice/proto"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/types"
)

func TestAddGroupMembersErrorSummaryIncludesParticipantReason(t *testing.T) {
	added, failed, detail := summarizeParticipantChanges(
		[]string{"15550000001", "15550000002"},
		[]domainGroup.ParticipantStatus{
			{Participant: "15550000001@s.whatsapp.net", Status: "success"},
			{Participant: "15550000002@s.whatsapp.net", Status: "error", ErrorCode: 429, Message: "Participant operation failed with code 429"},
		},
	)

	if len(added) != 1 || added[0] != "15550000001@s.whatsapp.net" {
		t.Fatalf("added = %#v, want successful participant", added)
	}
	if len(failed) != 1 || failed[0] != "15550000002@s.whatsapp.net" {
		t.Fatalf("failed = %#v, want failed participant", failed)
	}
	if !strings.Contains(detail, "429") || !strings.Contains(detail, "15550000002@s.whatsapp.net") {
		t.Fatalf("detail = %q, want participant and error code", detail)
	}
}

func TestRemoveGroupMembersErrorWhenBridgeReturnsNoParticipantResults(t *testing.T) {
	added, failed, detail := summarizeParticipantChanges([]string{"15550000001"}, nil)

	if len(added) != 0 {
		t.Fatalf("added = %#v, want none", added)
	}
	if len(failed) != 1 || failed[0] != "15550000001" {
		t.Fatalf("failed = %#v, want requested participant", failed)
	}
	if strings.TrimSpace(detail) == "" {
		t.Fatal("detail is empty, want explicit protocol error")
	}
}

func TestParticipantSummaryFindsMissingRequestByIdentityNotPosition(t *testing.T) {
	added, failed, detail := summarizeParticipantChanges(
		[]string{"15550000001", "15550000002"},
		[]domainGroup.ParticipantStatus{{Participant: "15550000002@s.whatsapp.net", Status: "success"}},
	)
	if len(added) != 1 || added[0] != "15550000002@s.whatsapp.net" {
		t.Fatalf("added = %#v, want second participant", added)
	}
	if len(failed) != 1 || failed[0] != "15550000001" {
		t.Fatalf("failed = %#v, want missing first participant", failed)
	}
	if !strings.Contains(detail, "15550000001") {
		t.Fatalf("detail = %q, want missing first participant", detail)
	}
}

func TestLegacyContactChatID(t *testing.T) {
	tests := []struct {
		name  string
		phone string
		want  string
	}{
		{name: "bare number", phone: "15812751827", want: "15812751827@c.us"},
		{name: "formatted number", phone: "+1 (581) 275-1827", want: "15812751827@c.us"},
		{name: "whatsmeow jid", phone: "15812751827@s.whatsapp.net", want: "15812751827@c.us"},
		{name: "legacy jid", phone: "15812751827@c.us", want: "15812751827@c.us"},
		{name: "group jid unchanged", phone: "120363123456789@g.us", want: "120363123456789@g.us"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := legacyContactChatID(tt.phone); got != tt.want {
				t.Fatalf("legacyContactChatID(%q) = %q, want %q", tt.phone, got, tt.want)
			}
		})
	}
}

func TestLegacyContactNumber(t *testing.T) {
	tests := []struct {
		name  string
		phone string
		want  string
	}{
		{name: "bare number", phone: "15812751827", want: "15812751827"},
		{name: "formatted number", phone: "+1 (581) 275-1827", want: "15812751827"},
		{name: "whatsmeow jid", phone: "15812751827@s.whatsapp.net", want: "15812751827"},
		{name: "legacy jid", phone: "15812751827@c.us", want: "15812751827"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := legacyContactNumber(tt.phone); got != tt.want {
				t.Fatalf("legacyContactNumber(%q) = %q, want %q", tt.phone, got, tt.want)
			}
		})
	}
}

func TestAddContactNames(t *testing.T) {
	tests := []struct {
		name          string
		number        string
		firstName     string
		lastName      string
		wantFirstName string
		wantFullName  string
	}{
		{name: "provided first and last", number: "15812751827", firstName: "Garrett", lastName: "Allen", wantFirstName: "Garrett", wantFullName: "Garrett Allen"},
		{name: "provided first only", number: "15812751827", firstName: "Garrett", wantFirstName: "Garrett", wantFullName: "Garrett"},
		{name: "dot last name ignored", number: "15812751827", firstName: "Garrett", lastName: ".", wantFirstName: "Garrett", wantFullName: "Garrett"},
		{name: "fallback from phone suffix", number: "15812751827", wantFirstName: "1827", wantFullName: "1827"},
		{name: "short number fallback", number: "123", wantFirstName: "123", wantFullName: "123"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotFirstName, gotFullName := addContactNames(tt.number, tt.firstName, tt.lastName)
			if gotFirstName != tt.wantFirstName || gotFullName != tt.wantFullName {
				t.Fatalf("addContactNames() = %q/%q, want %q/%q", gotFirstName, gotFullName, tt.wantFirstName, tt.wantFullName)
			}
		})
	}
}

func TestBuildAddContactPatch(t *testing.T) {
	jid := types.NewJID("15812751827", types.DefaultUserServer)
	patch := buildAddContactPatch(jid, types.EmptyJID, "Garrett", "Garrett Allen")

	if patch.Type != appstate.WAPatchCriticalUnblockLow {
		t.Fatalf("patch type = %q, want %q", patch.Type, appstate.WAPatchCriticalUnblockLow)
	}
	if len(patch.Mutations) != 1 {
		t.Fatalf("mutation count = %d, want 1", len(patch.Mutations))
	}
	mutation := patch.Mutations[0]
	if mutation.Version != 2 {
		t.Fatalf("mutation version = %d, want 2", mutation.Version)
	}
	if len(mutation.Index) != 2 || mutation.Index[0] != appstate.IndexContact || mutation.Index[1] != jid.String() {
		t.Fatalf("mutation index = %#v, want contact/%s", mutation.Index, jid.String())
	}
	action := mutation.Value.GetContactAction()
	if action == nil {
		t.Fatal("contact action is nil")
	}
	if action.GetFirstName() != "Garrett" || action.GetFullName() != "Garrett Allen" {
		t.Fatalf("contact action names = %q/%q", action.GetFirstName(), action.GetFullName())
	}
	if action.GetPnJID() != jid.String() {
		t.Fatalf("contact action pn jid = %q, want %q", action.GetPnJID(), jid.String())
	}
	if !action.GetSaveOnPrimaryAddressbook() {
		t.Fatal("saveOnPrimaryAddressbook = false, want true")
	}
	if action.GetLidJID() != "" {
		t.Fatalf("contact action lid jid = %q, want empty", action.GetLidJID())
	}
}

func TestBuildAddContactPatchWithLID(t *testing.T) {
	jid := types.NewJID("15812751827", types.DefaultUserServer)
	lidJID := types.NewJID("1234567890", types.HiddenUserServer)
	patch := buildAddContactPatch(jid, lidJID, "Garrett", "Garrett Allen")

	if len(patch.Mutations) != 2 {
		t.Fatalf("mutation count = %d, want 2", len(patch.Mutations))
	}
	contactAction := patch.Mutations[0].Value.GetContactAction()
	if contactAction == nil {
		t.Fatal("contact action is nil")
	}
	if contactAction.GetLidJID() != lidJID.String() {
		t.Fatalf("contact action lid jid = %q, want %q", contactAction.GetLidJID(), lidJID.String())
	}
	lidMutation := patch.Mutations[1]
	if lidMutation.Version != 2 {
		t.Fatalf("lid mutation version = %d, want 2", lidMutation.Version)
	}
	if len(lidMutation.Index) != 2 || lidMutation.Index[0] != appstate.IndexLIDContact || lidMutation.Index[1] != lidJID.String() {
		t.Fatalf("lid mutation index = %#v, want lid_contact/%s", lidMutation.Index, lidJID.String())
	}
	lidAction := lidMutation.Value.GetLidContactAction()
	if lidAction == nil {
		t.Fatal("lid contact action is nil")
	}
	if lidAction.GetFirstName() != "Garrett" || lidAction.GetFullName() != "Garrett Allen" {
		t.Fatalf("lid contact action names = %q/%q", lidAction.GetFirstName(), lidAction.GetFullName())
	}
}

type checkNumberUserUsecaseStub struct {
	domainUser.IUserUsecase
	isOnWhatsApp func(context.Context, domainUser.CheckRequest) (domainUser.CheckResponse, error)
}

func (s *checkNumberUserUsecaseStub) IsOnWhatsApp(ctx context.Context, request domainUser.CheckRequest) (domainUser.CheckResponse, error) {
	return s.isOnWhatsApp(ctx, request)
}

type joinGroupUsecaseStub struct {
	domainGroup.IGroupUsecase
	joinGroupWithLink    func(context.Context, domainGroup.JoinGroupWithLinkRequest) (string, error)
	getGroupInfoFromLink func(context.Context, domainGroup.GetGroupInfoFromLinkRequest) (domainGroup.GetGroupInfoFromLinkResponse, error)
}

func (s *joinGroupUsecaseStub) JoinGroupWithLink(ctx context.Context, request domainGroup.JoinGroupWithLinkRequest) (string, error) {
	return s.joinGroupWithLink(ctx, request)
}

func (s *joinGroupUsecaseStub) GetGroupInfoFromLink(ctx context.Context, request domainGroup.GetGroupInfoFromLinkRequest) (domainGroup.GetGroupInfoFromLinkResponse, error) {
	return s.getGroupInfoFromLink(ctx, request)
}

type unexpectedGroupListUserUsecaseStub struct {
	domainUser.IUserUsecase
	listCalls int
}

func (s *unexpectedGroupListUserUsecaseStub) MyListGroups(context.Context) (domainUser.MyListGroupsResponse, error) {
	s.listCalls++
	return domainUser.MyListGroupsResponse{}, errors.New("unexpected group list lookup")
}

func TestJoinGroupByLinkReturnsGroupNameWithoutListingGroups(t *testing.T) {
	const (
		inviteLink = "https://chat.whatsapp.com/BqRAIdEh12KGJgZ8Y7kh5L"
		groupJID   = "120363400001859555@g.us"
	)
	userUsecase := &unexpectedGroupListUserUsecaseStub{}
	svc := &Service{
		deps: Dependencies{
			GroupUsecase: &joinGroupUsecaseStub{
				joinGroupWithLink: func(_ context.Context, request domainGroup.JoinGroupWithLinkRequest) (string, error) {
					if request.Link != inviteLink {
						t.Fatalf("invite link = %q, want %q", request.Link, inviteLink)
					}
					return groupJID, nil
				},
				getGroupInfoFromLink: func(_ context.Context, request domainGroup.GetGroupInfoFromLinkRequest) (domainGroup.GetGroupInfoFromLinkResponse, error) {
					if request.Link != inviteLink {
						t.Fatalf("group info link = %q, want %q", request.Link, inviteLink)
					}
					return domainGroup.GetGroupInfoFromLinkResponse{GroupID: groupJID, Name: " The M Team "}, nil
				},
			},
			UserUsecase: userUsecase,
		},
		accountContextForTest: func(ctx context.Context, accountID string) (context.Context, error) {
			if accountID != "364" {
				t.Fatalf("account ID = %q, want 364", accountID)
			}
			return ctx, nil
		},
	}

	response, err := svc.JoinGroupByLink(context.Background(), &bridgepb.JoinGroupByLinkRequest{
		AccountId:  "364",
		InviteLink: inviteLink,
	})
	if err != nil {
		t.Fatalf("JoinGroupByLink returned error: %v", err)
	}
	if !response.GetSuccess() || response.GetGroupId() != groupJID || response.GetGroupName() != "The M Team" {
		t.Fatalf("response = %+v, want successful group ID and name", response)
	}
	if userUsecase.listCalls != 0 {
		t.Fatalf("MyListGroups calls = %d, want 0", userUsecase.listCalls)
	}
}

func TestJoinGroupByLinkKeepsSuccessWhenGroupNameLookupFails(t *testing.T) {
	const groupJID = "120363400001859555@g.us"
	for _, tc := range []struct {
		name string
		info domainGroup.GetGroupInfoFromLinkResponse
		err  error
	}{
		{name: "lookup failed", err: errors.New("metadata unavailable")},
		{name: "different group", info: domainGroup.GetGroupInfoFromLinkResponse{GroupID: "other@g.us", Name: "Wrong group"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := &Service{
				deps: Dependencies{GroupUsecase: &joinGroupUsecaseStub{
					joinGroupWithLink: func(context.Context, domainGroup.JoinGroupWithLinkRequest) (string, error) {
						return groupJID, nil
					},
					getGroupInfoFromLink: func(context.Context, domainGroup.GetGroupInfoFromLinkRequest) (domainGroup.GetGroupInfoFromLinkResponse, error) {
						return tc.info, tc.err
					},
				}},
				accountContextForTest: func(ctx context.Context, _ string) (context.Context, error) { return ctx, nil },
			}
			response, err := svc.JoinGroupByLink(context.Background(), &bridgepb.JoinGroupByLinkRequest{AccountId: "364", InviteLink: "https://chat.whatsapp.com/example"})
			if err != nil || !response.GetSuccess() || response.GetGroupId() != groupJID || response.GetGroupName() != "" {
				t.Fatalf("response = %+v, err = %v, want successful join without name", response, err)
			}
		})
	}
}

func TestCheckNumberReturnsErrorWhenSingleNumberCheckFails(t *testing.T) {
	svc := &Service{
		deps: Dependencies{
			UserUsecase: &checkNumberUserUsecaseStub{
				isOnWhatsApp: func(context.Context, domainUser.CheckRequest) (domainUser.CheckResponse, error) {
					return domainUser.CheckResponse{}, errors.New("rate-overlimit")
				},
			},
		},
		accountContextForTest: func(ctx context.Context, accountID string) (context.Context, error) {
			return ctx, nil
		},
	}

	_, err := svc.CheckNumber(context.Background(), &bridgepb.CheckNumberRequest{
		AccountId:    "101",
		PhoneNumbers: []string{"16618608584"},
	})

	if err == nil {
		t.Fatal("CheckNumber error = nil, want rate-overlimit")
	}
}

func TestBridgeGroupFromInfoIncludesResolvedAvatarURL(t *testing.T) {
	group := types.GroupInfo{
		JID:              types.NewJID("120363222", types.GroupServer),
		OwnerJID:         types.NewJID("628111", types.DefaultUserServer),
		GroupName:        types.GroupName{Name: "The M Team"},
		GroupTopic:       types.GroupTopic{Topic: "Hello"},
		ParticipantCount: 42,
	}
	got := bridgeGroupFromInfo(context.Background(), group, func(_ context.Context, jid types.JID) string {
		if jid != group.JID {
			t.Fatalf("resolver jid = %s, want %s", jid, group.JID)
		}
		return "https://pps.whatsapp.net/v/t61.24694-24/group.jpg?oh=token"
	})

	if got.GetAvatar() != "https://pps.whatsapp.net/v/t61.24694-24/group.jpg?oh=token" {
		t.Fatalf("avatar = %q, want resolved URL", got.GetAvatar())
	}
	if got.GetJid() != group.JID.String() || got.GetName() != "The M Team" || got.GetDescription() != "Hello" {
		t.Fatalf("group fields not preserved: %#v", got)
	}
}

func TestBridgeGroupFromInfoIncludesCommunityFields(t *testing.T) {
	parentJID := types.NewJID("120363111", types.GroupServer)
	group := types.GroupInfo{
		JID:               types.NewJID("120363222", types.GroupServer),
		GroupName:         types.GroupName{Name: "Community Sub Group"},
		GroupParent:       types.GroupParent{IsParent: true},
		GroupLinkedParent: types.GroupLinkedParent{LinkedParentJID: parentJID},
		GroupIsDefaultSub: types.GroupIsDefaultSub{IsDefaultSubGroup: true},
		GroupAnnounce:     types.GroupAnnounce{IsAnnounce: true},
		GroupLocked:       types.GroupLocked{IsLocked: true},
	}

	got := bridgeGroupFromInfo(context.Background(), group, nil)

	if !got.GetIsParent() {
		t.Fatal("is_parent = false, want true")
	}
	if got.GetLinkedParentJid() != parentJID.String() {
		t.Fatalf("linked_parent_jid = %q, want %q", got.GetLinkedParentJid(), parentJID.String())
	}
	if !got.GetIsDefaultSubGroup() {
		t.Fatal("is_default_sub_group = false, want true")
	}
	if !got.GetAnnounce() || !got.GetRestrict() {
		t.Fatalf("announce/restrict not preserved: %#v", got)
	}
}

func TestCommunityCreateGroupRequest(t *testing.T) {
	participant := types.NewJID("15812751827", types.DefaultUserServer)

	got := communityCreateGroupRequest("IMS Community", []types.JID{participant}, "")

	if got.Name != "IMS Community" {
		t.Fatalf("name = %q, want IMS Community", got.Name)
	}
	if len(got.Participants) != 1 || got.Participants[0] != participant {
		t.Fatalf("participants = %#v, want [%s]", got.Participants, participant)
	}
	if !got.IsParent {
		t.Fatal("IsParent = false, want true")
	}
	if got.DefaultMembershipApprovalMode != "request_required" {
		t.Fatalf("DefaultMembershipApprovalMode = %q, want request_required", got.DefaultMembershipApprovalMode)
	}
	if !got.LinkedParentJID.IsEmpty() {
		t.Fatalf("LinkedParentJID = %s, want empty", got.LinkedParentJID)
	}
}

func TestCommunitySubGroupCreateGroupRequest(t *testing.T) {
	parentJID := types.NewJID("120363111", types.GroupServer)
	participant := types.NewJID("15812751827", types.DefaultUserServer)

	got := communitySubGroupCreateGroupRequest("IMS Sub Group", parentJID, []types.JID{participant})

	if got.Name != "IMS Sub Group" {
		t.Fatalf("name = %q, want IMS Sub Group", got.Name)
	}
	if len(got.Participants) != 1 || got.Participants[0] != participant {
		t.Fatalf("participants = %#v, want [%s]", got.Participants, participant)
	}
	if got.IsParent {
		t.Fatal("IsParent = true, want false")
	}
	if got.LinkedParentJID != parentJID {
		t.Fatalf("LinkedParentJID = %s, want %s", got.LinkedParentJID, parentJID)
	}
}

func TestPrepareProfilePictureJPEG(t *testing.T) {
	src := image.NewRGBA(image.Rect(0, 0, 1200, 800))
	var input bytes.Buffer
	if err := png.Encode(&input, src); err != nil {
		t.Fatalf("encode png: %v", err)
	}

	output, err := prepareProfilePictureJPEG(input.Bytes())
	if err != nil {
		t.Fatalf("prepareProfilePictureJPEG() error = %v", err)
	}
	if len(output) == 0 {
		t.Fatal("prepareProfilePictureJPEG() returned empty output")
	}
	if len(output) > profilePictureMaxBytes {
		t.Fatalf("output size = %d, want <= %d", len(output), profilePictureMaxBytes)
	}

	got, format, err := image.Decode(bytes.NewReader(output))
	if err != nil {
		t.Fatalf("decode output: %v", err)
	}
	if format != "jpeg" {
		t.Fatalf("format = %q, want jpeg", format)
	}
	bounds := got.Bounds()
	if bounds.Dx() != bounds.Dy() {
		t.Fatalf("output dimensions = %dx%d, want square", bounds.Dx(), bounds.Dy())
	}
	if bounds.Dx() > profilePictureMaxDimension {
		t.Fatalf("output dimension = %d, want <= %d", bounds.Dx(), profilePictureMaxDimension)
	}
}

func TestPrepareProfilePictureJPEGRejectsInvalidImage(t *testing.T) {
	if _, err := prepareProfilePictureJPEG([]byte("not an image")); err == nil {
		t.Fatal("prepareProfilePictureJPEG() error = nil, want error")
	}
}

func TestShouldApplyUpdateGroupFieldAllowsExplicitEmptyValue(t *testing.T) {
	if !shouldApplyUpdateGroupField(true, "") {
		t.Fatal("explicit empty field should be applied")
	}
	if shouldApplyUpdateGroupField(false, "") {
		t.Fatal("implicit empty field should not be applied")
	}
	if !shouldApplyUpdateGroupField(false, "WA2") {
		t.Fatal("non-empty field should be applied for backward compatibility")
	}
}
