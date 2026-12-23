package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/gotd/td/tg"
)

// Whom the account meets. Their name and @handle go out on the contacts feed the
// first time a process hears them in a chat its rule admits, and when they change.
// Their profile, what Telegram says of them beyond their messages (their about
// text, their picture and who is shown it), is read the first time the account
// meets them, again when their picture changes, and whenever a consumer asks, and
// goes out as the same feed's `extra.profile`: every field, so a read replaces the
// one before it whole.
//
// The account's own profile is read the same way, and said as the `profile` word:
// on its first connect in a process, daily, and when Telegram says it changed.

const (
	// PROFILE_TRIES bounds the reads of one person that keep failing.
	PROFILE_TRIES = 3
	// OWN_PROFILE_EVERY is how long the account's own profile goes unread with
	// nothing said of it, OWN_PROFILE_RETRY the wait after a read that failed.
	OWN_PROFILE_EVERY = 24 * time.Hour
	OWN_PROFILE_RETRY = 10 * time.Minute
)

// PROFILE_TICK is the wait between two people: Telegram answers of one person at a
// time, and asking about everybody at once is a burst it throttles.
var PROFILE_TICK = 3 * time.Second

// ProfileData is a person's profile as the contacts feed carries it. Visibility
// is absent when they have no picture.
type ProfileData struct {
	About      string             `json:"about"`
	PictureID  string             `json:"picture_id"`
	Picture    string             `json:"picture"`
	Visibility *pictureVisibility `json:"visibility,omitempty"`
	ReadAt     string             `json:"read_at"`
}

// metPerson is what the process last heard of somebody.
type metPerson struct {
	name, username, photo string
}

// profileQueue is a session's people: those met in this process, and those whose
// profile waits to be read.
type profileQueue struct {
	mu      sync.Mutex
	met     map[string]metPerson
	waiting []string
	tries   map[string]int
	// The account's own profile is due now.
	own chan struct{}
}

// here answers whether the account met the person in this process, in a chat its
// rule admitted: nobody else is met.
func (q *profileQueue) here(address string) (metPerson, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	person, met := q.met[address]
	return person, met
}

func (q *profileQueue) meet(address string, person metPerson) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.met == nil {
		q.met = make(map[string]metPerson)
	}
	q.met[address] = person
}

// wait puts a person in line for a read, once.
func (q *profileQueue) wait(address string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, waiting := range q.waiting {
		if waiting == address {
			return
		}
	}
	q.waiting = append(q.waiting, address)
}

func (q *profileQueue) next() (address string, ok bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.waiting) == 0 {
		return "", false
	}
	address, q.waiting = q.waiting[0], q.waiting[1:]
	return address, true
}

// failed notes a read that failed, answering whether it is to be tried again.
func (q *profileQueue) failed(address string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.tries == nil {
		q.tries = make(map[string]int)
	}
	q.tries[address]++
	return q.tries[address] < PROFILE_TRIES
}

// photoOf is the id of somebody's picture as an update names them, known false
// when it says nothing of it.
func photoOf(user *tg.User) (id string, known bool) {
	if user == nil || (user.Min && !user.ApplyMinPhoto) {
		return "", false
	}
	if photo, ok := user.Photo.(*tg.UserProfilePhoto); ok {
		return strconv.FormatInt(photo.PhotoID, 10), true
	}
	return "", true
}

// meets is the account meeting whoever wrote to it, or whomever it wrote to.
func (r *run) meets(ctx context.Context, sender, chat string, message int) error {
	who := sender
	if who == r.session.Address {
		who = chat
	}
	if !positive(who) || who == r.session.ownChat() {
		return nil // a channel, or a group
	}
	id, _ := strconv.ParseInt(who, 10, 64)
	user := r.users[id]
	if user != nil && user.Min {
		if err := r.session.peers.seenIn(ctx, who, chat, message); err != nil {
			return err
		}
	}
	known, found, err := r.session.peers.get(ctx, who)
	if err != nil || !found {
		return err
	}
	before, met := r.here(who)
	now := metPerson{name: known.name, username: known.username, photo: before.photo}
	photo, seen := photoOf(user)
	if seen {
		now.photo = photo
	}
	if met && now == before {
		return nil
	}
	if ok, err := r.m.admitsPerson(ctx, r.session, who, true); err != nil || !ok {
		return err
	}
	if (now.name != before.name || now.username != before.username) && (now.name != "" || now.username != "") {
		r.contact(personLine(who, now.name, now.username))
	}
	due := false
	if !met {
		read, picture, err := r.m.store.profileRead(ctx, r.session.key().String(), who)
		if err != nil {
			return err
		}
		due = !read || (seen && picture != photo)
	} else {
		due = now.photo != before.photo
	}
	r.meet(who, now)
	if due {
		r.then = append(r.then, func() { r.session.people.wait(who) })
	}
	return nil
}

// here is whom the account met, in this run or before it in the process.
func (r *run) here(who string) (metPerson, bool) {
	for up := r; up != nil; up = up.parent {
		if person, met := up.met[who]; met {
			return person, true
		}
	}
	return r.session.people.here(who)
}

func (r *run) meet(who string, person metPerson) {
	if r.met == nil {
		r.met = make(map[string]metPerson)
	}
	r.met[who] = person
}

func personLine(address, name, username string) WebhookContact {
	return WebhookContact{Address: address, Extra: map[string]any{"name": name, "username": username}}
}

// admitsPerson judges a person's line on the contacts feed, a name or a profile.
// Somebody whose direct chat is on ignore never passes; else somebody the account
// met in a chat the rule admitted, in this process or read since, passes, and
// anybody else passes as the direct chat with them does. Not for the account
// itself, whose profile is the profile word, which always passes.
func (m *Manager) admitsPerson(ctx context.Context, session *Session, address string, met bool) (bool, error) {
	verdict, err := m.judgeChat(ctx, session, sighting{chat: address, kind: chatDirect, line: lineTraffic})
	switch {
	case err != nil:
		return false, fmt.Errorf("%w: %w", errUnjudged, err)
	case verdict == refuseIgnored:
		return false, nil
	case verdict.admits() || met:
		return true, nil
	}
	if _, here := session.people.here(address); here {
		return true, nil
	}
	read, _, err := m.store.profileRead(ctx, session.key().String(), address)
	return read, err
}

// renamed is Telegram saying somebody goes by another name or @handle.
func (r *run) renamed(ctx context.Context, update *tg.UpdateUserName) error {
	if update.UserID == r.session.userID.Load() {
		r.then = append(r.then, r.session.people.ownDue)
		return nil
	}
	who := userAddress(update.UserID)
	known, found, err := r.session.peers.get(ctx, who)
	if err != nil || !found {
		return err
	}
	known.name = personName(&tg.User{FirstName: update.FirstName, LastName: update.LastName})
	known.username = handleOf("", update.Usernames)
	if err := r.session.peers.put(ctx, who, known); err != nil {
		return err
	}
	if ok, err := r.m.admitsPerson(ctx, r.session, who, false); err != nil || !ok {
		return err
	}
	if before, met := r.here(who); met {
		before.name, before.username = known.name, known.username
		r.meet(who, before)
	}
	r.contact(personLine(who, known.name, known.username))
	return nil
}

// personChanged is Telegram saying somebody changed without saying what: the
// account's own profile is read again now, and that of somebody it read before is
// in line. One it never read is none of its business.
func (r *run) personChanged(ctx context.Context, id int64) error {
	if id == r.session.userID.Load() {
		r.then = append(r.then, r.session.people.ownDue)
		return nil
	}
	who := userAddress(id)
	read, _, err := r.m.store.profileRead(ctx, r.session.key().String(), who)
	if err != nil || !read {
		return err
	}
	r.then = append(r.then, func() { r.session.people.wait(who) })
	return nil
}

// ownDue asks for the account's own profile to be read now.
func (q *profileQueue) ownDue() {
	select {
	case q.own <- struct{}{}:
	default:
	}
}

// readProfiles reads the people waiting, one a tick, until ctx ends.
func (m *Manager) readProfiles(ctx context.Context, session *Session) {
	for sleep(ctx, PROFILE_TICK) == nil {
		if m.limits.flooded(session.Address, familyPeople) > 0 {
			continue
		}
		who, ok := session.people.next()
		if !ok {
			continue
		}
		// judged again as it leaves the line: the rule may have changed since
		admitted, err := m.admitsPerson(ctx, session, who, false)
		if err != nil {
			session.people.wait(who)
			continue
		}
		if !admitted {
			continue
		}
		if _, err := m.postProfile(ctx, session, who); err != nil && ctx.Err() == nil {
			var limited *rateLimited
			if errors.As(err, &limited) || errors.Is(err, errNotConnected) || session.people.failed(who) {
				session.people.wait(who)
			}
			m.log.Warn("a profile is not read", "session", session.key(), "error", err)
		}
	}
}

// postProfile reads a person's profile and says it on the contacts feed, noting it
// as read, in one write.
func (m *Manager) postProfile(ctx context.Context, session *Session, who string) (ProfileData, error) {
	profile, _, media, err := m.readProfile(ctx, session, who)
	if err != nil {
		return profile, err
	}
	r := m.newRun(session, nil, nil)
	r.contact(WebhookContact{Address: who, Extra: map[string]any{"profile": profile}}, media...)
	r.writes = append(r.writes, func(ctx context.Context, tx *sql.Tx) error {
		return saveProfileRead(ctx, tx, session.key().String(), who, m.now(), profile)
	})
	if err := r.write(ctx, nil); err != nil {
		return profile, err
	}
	profile.Picture = pictureAnswered(session, profile.Picture)
	return profile, nil
}

// pictureAnswered is a picture as a read answers it to the consumer that asked. One a
// push session's receiver has yet to be handed has no uri it could open, and is answered
// as none: the profile that is posted brings it.
func pictureAnswered(session *Session, picture string) string {
	if !session.pulls() && isKept(picture) {
		return ""
	}
	return picture
}

// readProfile asks Telegram for a person's profile, the account's own when who is
// its number. A picture is named, and fetched when it is asked for; one a push
// session's receiver has already is named as the receiver does, and not handed over
// again while Telegram shows the same.
func (m *Manager) readProfile(ctx context.Context, session *Session, who string) (ProfileData, *tg.User, []StreamMedium, error) {
	var profile ProfileData
	api, err := session.api()
	if err != nil {
		return profile, nil, nil, err
	}
	var input tg.InputUserClass = &tg.InputUserSelf{}
	if who != session.Address {
		if input, err = session.peers.person(ctx, who); err != nil {
			return profile, nil, nil, err
		}
	} else {
		who = session.ownChat()
	}
	var full *tg.UsersUserFull
	if err := m.limited(ctx, session, familyPeople, func(ctx context.Context) (err error) {
		full, err = api.UsersGetFullUser(ctx, input)
		return err
	}); err != nil {
		return profile, nil, nil, err
	}
	if err := session.peers.meet(ctx, full.Users, full.Chats); err != nil {
		return profile, nil, nil, err
	}
	var user *tg.User
	for _, class := range full.Users {
		if one, ok := class.(*tg.User); ok && one.ID == full.FullUser.ID {
			user = one
		}
	}
	profile = ProfileData{About: full.FullUser.About, ReadAt: stamp(m.now())}
	if user == nil {
		return profile, nil, nil, nil
	}
	photo, ok := user.Photo.(*tg.UserProfilePhoto)
	if !ok {
		return profile, user, nil, nil
	}
	seen := visibilityOf(user, photo)
	profile.PictureID, profile.Visibility = strconv.FormatInt(photo.PhotoID, 10), &seen
	if !session.pulls() {
		person := who
		if who == session.ownChat() {
			person = session.Address
		}
		if uri, err := m.store.pictureHeld(ctx, session.key().String(), person, profile.PictureID); err != nil {
			return profile, nil, nil, err
		} else if uri != "" {
			profile.Picture = uri
			return profile, user, nil, nil
		}
	}
	picture := StreamMedium{ID: randomID(), MimeType: "image/jpeg", Name: who + ".jpg", Source: mediumSource{
		Kind: sourceProfile, ID: photo.PhotoID, DC: photo.DCID, Peer: who,
	}}
	profile.Picture = picture.uri()
	return profile, user, []StreamMedium{picture}, nil
}

// watchOwnProfile says the account's own profile: once connected, daily, and when
// Telegram says it changed, until ctx ends.
func (m *Manager) watchOwnProfile(ctx context.Context, session *Session) {
	people := &session.people
	wait := time.Duration(0)
	if at := session.ownRead.Load(); at != 0 {
		wait = max(0, OWN_PROFILE_EVERY-m.now().Sub(fromMillis(at)))
	}
	for {
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-people.own:
			timer.Stop()
		case <-timer.C:
		}
		if err := m.postOwnProfile(ctx, session); err != nil {
			if ctx.Err() == nil {
				m.log.Warn("the account's own profile is not read", "session", session.key(), "error", err)
			}
			wait = OWN_PROFILE_RETRY
			continue
		}
		wait = OWN_PROFILE_EVERY
	}
}

func (m *Manager) postOwnProfile(ctx context.Context, session *Session) error {
	profile, user, media, err := m.readProfile(ctx, session, session.Address)
	if err != nil {
		return err
	}
	if user != nil {
		session.learnSelf(user)
	}
	r := m.newRun(session, nil, nil)
	r.say(session.word("profile", map[string]any{"profile": profile}), media...)
	r.writes = append(r.writes, func(ctx context.Context, tx *sql.Tx) error {
		return saveProfileRead(ctx, tx, session.key().String(), session.Address, m.now(), profile)
	})
	if err := r.write(ctx, nil); err != nil {
		return err
	}
	session.ownRead.Store(millis(m.now()))
	return nil
}

// profileRead answers whether a person's profile was ever read, and the picture
// they had then.
func (s *Store) profileRead(ctx context.Context, session, person string) (read bool, picture string, err error) {
	err = s.DB.QueryRowContext(ctx, `
		select picture_id from bridge_profiles where session = $1 and person = $2`, session, person).Scan(&picture)
	if errors.Is(err, sql.ErrNoRows) {
		return false, "", nil
	}
	if err != nil {
		return false, "", fmt.Errorf("read what is known of a profile: %w", err)
	}
	return true, picture, nil
}

// pictureHeld is the uri a push session's receiver gave a person's picture, "" when it
// was not handed the one Telegram shows now.
func (s *Store) pictureHeld(ctx context.Context, session, person, picture string) (uri string, err error) {
	err = s.DB.QueryRowContext(ctx, `
		select picture from bridge_profiles where session = $1 and person = $2 and picture_id = $3`,
		session, person, picture).Scan(&uri)
	if errors.Is(err, sql.ErrNoRows) || isKept(uri) {
		return "", nil
	}
	return uri, err
}

// saveProfileRead notes a person's profile as read, with the picture it named: a push
// session's is told the receiver's uri once it has it (Outbox.settle).
func saveProfileRead(ctx context.Context, db execer, session, person string, at time.Time, profile ProfileData) error {
	_, err := db.ExecContext(ctx, `
		insert into bridge_profiles (session, person, read_at, picture_id, picture) values ($1, $2, $3, $4, $5)
		on conflict (session, person) do update set
			read_at = excluded.read_at, picture_id = excluded.picture_id, picture = excluded.picture`,
		session, person, millis(at), profile.PictureID, profile.Picture)
	return err
}
