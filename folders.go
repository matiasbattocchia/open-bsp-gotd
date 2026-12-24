package main

import (
	"context"
	"maps"
	"slices"

	"github.com/gotd/td/tg"
)

// The account's chat folders, as WhatsApp's labels: a chat a folder names was
// put in it, one it names no more was taken out. A folder also takes chats by rule
// (all groups, all unread), which names none and says nothing.

// foldersKey is what the folders are kept under, among the chats' states.
const foldersKey = "default:folders"

// folder is one of the account's: its title, and the chats it names.
type folder struct {
	Title string   `json:"title"`
	Chats []string `json:"chats"`
}

func folderOf(class tg.DialogFilterClass) (id int, f folder, ok bool) {
	var named [][]tg.InputPeerClass
	switch filter := class.(type) {
	case *tg.DialogFilter:
		id, f.Title, named = filter.ID, filter.Title.Text, [][]tg.InputPeerClass{filter.PinnedPeers, filter.IncludePeers}
	case *tg.DialogFilterChatlist:
		id, f.Title, named = filter.ID, filter.Title.Text, [][]tg.InputPeerClass{filter.PinnedPeers, filter.IncludePeers}
	default:
		return 0, f, false // the list of every chat
	}
	for _, peers := range named {
		for _, peer := range peers {
			if chat := inputAddress(peer); chat != "" && !slices.Contains(f.Chats, chat) {
				f.Chats = append(f.Chats, chat)
			}
		}
	}
	return id, f, true
}

// inputAddress is the address of a chat a call names, "" for the account itself,
// which a folder names with no number.
func inputAddress(class tg.InputPeerClass) string {
	switch peer := class.(type) {
	case *tg.InputPeerUser:
		return userAddress(peer.UserID)
	case *tg.InputPeerChat:
		return groupAddress(peer.ChatID)
	case *tg.InputPeerChannel:
		return channelAddress(peer.ChannelID)
	case *tg.InputPeerUserFromMessage:
		return userAddress(peer.UserID)
	case *tg.InputPeerChannelFromMessage:
		return channelAddress(peer.ChannelID)
	}
	return ""
}

// foldersChanged is one folder changed, or Telegram saying to read them all.
func (r *run) foldersChanged(ctx context.Context, class tg.UpdateClass) error {
	state, err := r.chatState(ctx, foldersKey)
	if err != nil {
		return err
	}
	update, one := class.(*tg.UpdateDialogFilter)
	if !one || state.ReadAt == 0 {
		folders, err := r.m.readFolders(ctx, r.session, r.m.limited)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// the next read of the chat list tells what moved
			r.m.log.Warn("the chat folders are not read", "session", r.session.key(), "error", err)
			return nil
		}
		return r.foldersAre(ctx, folders)
	}
	folders := maps.Clone(state.Folders)
	if folders == nil {
		folders = map[int]folder{}
	}
	delete(folders, update.ID)
	if filter, kept := update.GetFilter(); kept {
		if id, f, ok := folderOf(filter); ok {
			folders[id] = f
		}
	}
	return r.foldersAre(ctx, folders)
}

// foldersAre keeps the folders as they now stand, and says which chats were put in
// them or taken out. The first ever read says nothing.
func (r *run) foldersAre(ctx context.Context, folders map[int]folder) error {
	state, err := r.chatState(ctx, foldersKey)
	if err != nil {
		return err
	}
	was, is, first := labels(state.Folders), labels(folders), state.ReadAt == 0
	state.Folders, state.ReadAt = folders, millis(r.m.now())
	r.change(foldersKey, state)
	if first {
		return nil
	}
	chats := maps.Clone(is)
	maps.Copy(chats, was)
	for _, chat := range sortedKeys(chats) {
		added, removed := diff(was[chat], is[chat])
		if len(added)+len(removed) == 0 {
			continue
		}
		if err := r.view(ctx, chat, roomView{Labels: &roomLabels{Added: added, Removed: removed}}, nil); err != nil {
			return err
		}
	}
	return nil
}

// labels are the folders each chat is in, by title.
func labels(folders map[int]folder) map[string][]string {
	in := make(map[string][]string)
	for _, id := range slices.Sorted(maps.Keys(folders)) {
		for _, chat := range folders[id].Chats {
			in[chat] = append(in[chat], folders[id].Title)
		}
	}
	return in
}

func (m *Manager) readFolders(ctx context.Context, session *Session, under calls) (map[int]folder, error) {
	api, err := session.api()
	if err != nil {
		return nil, err
	}
	var answer *tg.MessagesDialogFilters
	if err := under(ctx, session, familyChats, func(ctx context.Context) error {
		answer, err = api.MessagesGetDialogFilters(ctx)
		return err
	}); err != nil {
		return nil, err
	}
	folders := make(map[int]folder)
	for _, class := range answer.Filters {
		if id, f, ok := folderOf(class); ok {
			folders[id] = f
		}
	}
	return folders, nil
}
