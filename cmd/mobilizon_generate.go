package cmd

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/CommonsHub/chb/providers/mobilizon"
	"github.com/yuin/goldmark"
	"github.com/yuin/goldmark/extension"
	gmhtml "github.com/yuin/goldmark/renderer/html"
)

// Which of our events go to Mobilizon, and how they look there. Everything
// here is offline: it reads the upcoming events from `chb calendars sync`,
// the group and our Luma events as last pulled, and what we published
// before, and writes the plan to providers/mobilizon/pending/events.json for
// `chb mobilizon push`.
//
// An event is identified by its Luma URL. It is also what Mobilizon sends
// people to for registering (joinOptions EXTERNAL), so an event posted by
// hand with the same Luma link is recognised as the same event.
//
// Only events from a public calendar (visibility "public" in calendars.json,
// e.g. our Luma calendar) are published. Room calendars also carry events
// with a Luma link, hosted by others; those stay off our group.

// MobilizonPublished is what we remember about one event we pushed.
type MobilizonPublished struct {
	EventID     string `json:"eventId"`
	MobilizonID string `json:"mobilizonId"`
	UUID        string `json:"uuid"`
	Title       string `json:"title"`
	BeginsOn    string `json:"beginsOn"`
	EndsOn      string `json:"endsOn,omitempty"`
	Hash        string `json:"hash"`
	CoverImage  string `json:"coverImage,omitempty"`
	PictureUUID string `json:"pictureUuid,omitempty"`
	Draft       bool   `json:"draft,omitempty"`
	Cancelled   bool   `json:"cancelled,omitempty"`
}

// MobilizonPublishedFile is providers/mobilizon/published.json, keyed by Luma URL.
type MobilizonPublishedFile struct {
	Events map[string]MobilizonPublished `json:"events"`
}

// MobilizonAction is one step of the plan.
type MobilizonAction struct {
	Action      string             `json:"action"` // create | update | cancel
	Key         string             `json:"key"`    // the Luma URL
	EventID     string             `json:"eventId,omitempty"`
	MobilizonID string             `json:"mobilizonId,omitempty"`
	UUID        string             `json:"uuid,omitempty"`
	Reason      string             `json:"reason,omitempty"`
	Title       string             `json:"title"`
	Description string             `json:"description,omitempty"`
	BeginsOn    string             `json:"beginsOn"`
	EndsOn      string             `json:"endsOn,omitempty"`
	AllDay      bool               `json:"allDay,omitempty"`
	Address     *mobilizon.Address `json:"address,omitempty"`
	CoverImage  string             `json:"coverImage,omitempty"`
	Tags        []string           `json:"tags,omitempty"`
	Category    string             `json:"category,omitempty"`
	Hash        string             `json:"hash,omitempty"`
}

// MobilizonSkip is an event we leave alone, with the reason.
type MobilizonSkip struct {
	Title    string `json:"title"`
	BeginsOn string `json:"beginsOn"`
	Reason   string `json:"reason"`
	UUID     string `json:"uuid,omitempty"`
}

// MobilizonPendingFile is providers/mobilizon/pending/events.json.
type MobilizonPendingFile struct {
	GeneratedAt string            `json:"generatedAt"`
	Instance    string            `json:"instance"`
	Group       string            `json:"group"`
	GroupID     string            `json:"groupId"`
	Actions     []MobilizonAction `json:"actions"`
	Skipped     []MobilizonSkip   `json:"skipped,omitempty"`
}

// MobilizonGenerate writes the plan for the next push.
func MobilizonGenerate(args []string) error {
	if HasFlag(args, "--help", "-h", "help") {
		printMobilizonHelp()
		return nil
	}
	pending, err := generateMobilizonPending(DataDir(), time.Now())
	if err != nil {
		return err
	}
	fmt.Printf("  %s✓%s Mobilizon: %s\n", Fmt.Green, Fmt.Reset, summarizeMobilizonPending(pending))
	if len(pending.Actions) > 0 {
		fmt.Printf("  %s↪ Next: chb mobilizon push --dry-run%s\n", Fmt.Dim, Fmt.Reset)
	}
	return nil
}

func summarizeMobilizonPending(p *MobilizonPendingFile) string {
	counts := map[string]int{}
	for _, a := range p.Actions {
		counts[a.Action]++
	}
	if len(p.Actions) == 0 {
		return "up to date"
	}
	var parts []string
	for _, action := range []string{"create", "update", "cancel"} {
		if counts[action] > 0 {
			parts = append(parts, fmt.Sprintf("%d to %s", counts[action], action))
		}
	}
	return strings.Join(parts, ", ")
}

// mobilizonPlanInput is everything the plan is made from.
type mobilizonPlanInput struct {
	Events []FullEvent // our upcoming events
	Remote []mobilizon.Event
	// RemoteComplete: the pull was logged in, so drafts are listed too.
	RemoteComplete bool
	Published      map[string]MobilizonPublished
	CoveredMonths  map[string]bool // months we have event data for ("2026-10")
	// PublicCalendars are the calendar slugs whose events we publish.
	PublicCalendars map[string]bool
	// Luma holds our events from the Luma API, keyed by Luma URL; nil when
	// LUMA_API_KEY is not set.
	Luma map[string]MobilizonLumaEvent
	Now  time.Time
}

func generateMobilizonPending(dataDir string, now time.Time) (*MobilizonPendingFile, error) {
	var remote MobilizonEventsFile
	if err := mobilizon.ReadJSON(mobilizon.EventsPath(dataDir), &remote); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("no Mobilizon data yet. Run `chb mobilizon pull` first")
		}
		return nil, err
	}
	published, err := loadMobilizonPublished(dataDir)
	if err != nil {
		return nil, err
	}
	lumaEvents, err := loadMobilizonLuma(dataDir)
	if err != nil {
		return nil, err
	}
	pending := planMobilizon(mobilizonPlanInput{
		Events:          loadUpcomingFullEvents(dataDir),
		Remote:          remote.Group.Events,
		RemoteComplete:  remote.Authenticated,
		Published:       published.Events,
		CoveredMonths:   mobilizonCoveredMonths(dataDir),
		PublicCalendars: mobilizonPublicCalendars(),
		Luma:            lumaEvents,
		Now:             now,
	})
	pending.GeneratedAt = now.UTC().Format(time.RFC3339)
	pending.Instance = remote.Instance
	pending.Group = remote.Group.PreferredUsername
	pending.GroupID = remote.Group.ID
	return pending, mobilizon.WriteJSON(mobilizon.PendingPath(dataDir), pending)
}

// mobilizonPublicCalendars is MOBILIZON_CALENDARS (comma-separated slugs)
// when set, else every calendar with visibility "public".
func mobilizonPublicCalendars() map[string]bool {
	if raw := strings.TrimSpace(os.Getenv("MOBILIZON_CALENDARS")); raw != "" {
		out := map[string]bool{}
		for _, slug := range strings.Split(raw, ",") {
			if slug = strings.TrimSpace(slug); slug != "" {
				out[slug] = true
			}
		}
		return out
	}
	return publicCalendarSlugs()
}

func loadMobilizonPublished(dataDir string) (*MobilizonPublishedFile, error) {
	file := &MobilizonPublishedFile{}
	if err := mobilizon.ReadJSON(mobilizon.PublishedPath(dataDir), file); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if file.Events == nil {
		file.Events = map[string]MobilizonPublished{}
	}
	return file, nil
}

// mobilizonCoveredMonths lists the months ("2026-10") we have event data for.
// An event we published only counts as gone from Luma when its month was
// synced; otherwise a narrow `calendars sync` would cancel everything else.
func mobilizonCoveredMonths(dataDir string) map[string]bool {
	months := map[string]bool{}
	paths, _ := filepath.Glob(filepath.Join(dataDir, "[0-9][0-9][0-9][0-9]", "[0-9][0-9]", stewardsDirName, "events.json"))
	for _, p := range paths {
		monthDir := filepath.Dir(filepath.Dir(p))
		months[filepath.Base(filepath.Dir(monthDir))+"-"+filepath.Base(monthDir)] = true
	}
	return months
}

func planMobilizon(in mobilizonPlanInput) *MobilizonPendingFile {
	pending := &MobilizonPendingFile{Actions: []MobilizonAction{}}
	remoteByURL := map[string]mobilizon.Event{}
	remoteByID := map[string]mobilizon.Event{}
	for _, e := range in.Remote {
		if key := mobilizonEventKey(e.ExternalParticipationURL); key != "" {
			remoteByURL[key] = e
		}
		remoteByID[e.ID] = e
	}
	// An empty listing more likely means a bad pull than a group whose
	// events were all deleted: don't conclude anything from it. Otherwise
	// an event we pushed and can't find was deleted on Mobilizon: public
	// events are listed to anyone, drafts only when logged in.
	remoteKnown := len(in.Remote) > 0
	deletedOnMobilizon := func(pub MobilizonPublished) bool {
		_, onMobilizon := remoteByID[pub.MobilizonID]
		return !onMobilizon && remoteKnown && (in.RemoteComplete || !pub.Draft)
	}

	present := map[string]bool{}
	for _, ev := range in.Events {
		key := mobilizonEventKey(ev.URL)
		if key == "" || parseEventTimeBrussels(ev.StartAt).Before(in.Now) {
			continue
		}
		present[key] = true
		lumaEv, haveLuma := in.Luma[key]
		pub, wasPublished := in.Published[key]

		if reason := mobilizonIneligible(ev, lumaEv, haveLuma, in.PublicCalendars); reason != "" {
			if wasPublished && !pub.Cancelled && !deletedOnMobilizon(pub) {
				pending.Actions = append(pending.Actions, mobilizonCancel(key, pub, "no longer public: "+reason))
			} else {
				pending.Skipped = append(pending.Skipped, MobilizonSkip{
					Title: strings.TrimSpace(ev.Name), BeginsOn: mobilizonTime(ev.StartAt), Reason: reason,
				})
			}
			continue
		}

		var lumaPtr *MobilizonLumaEvent
		if haveLuma {
			lumaPtr = &lumaEv
		}
		action := mobilizonActionFor(ev, lumaPtr)

		if wasPublished {
			remote, onMobilizon := remoteByID[pub.MobilizonID]
			action.MobilizonID, action.UUID = pub.MobilizonID, pub.UUID
			switch {
			case deletedOnMobilizon(pub):
				action.Action, action.MobilizonID, action.UUID = "create", "", ""
				action.Reason = "deleted on Mobilizon"
			case pub.Cancelled:
				action.Action, action.Reason = "update", "back on Luma"
			case pub.Hash != action.Hash:
				action.Action, action.Reason = "update", "changed on Luma"
			case onMobilizon && mobilizonEditedByHand(remote, pub) != "":
				action.Action, action.Reason = "update", "edited on Mobilizon ("+mobilizonEditedByHand(remote, pub)+"), restoring Luma's"
			default:
				continue
			}
			pending.Actions = append(pending.Actions, action)
			continue
		}
		if e, ok := remoteByURL[key]; ok {
			action.Action, action.MobilizonID, action.UUID = "update", e.ID, e.UUID
			action.Reason = "already on Mobilizon with this Luma link"
			pending.Actions = append(pending.Actions, action)
			continue
		}
		if e := findMobilizonLookalike(in.Remote, action); e != nil {
			pending.Skipped = append(pending.Skipped, MobilizonSkip{
				Title: action.Title, BeginsOn: action.BeginsOn, UUID: e.UUID,
				Reason: fmt.Sprintf("posted by hand as %q", e.Title),
			})
			continue
		}
		action.Action = "create"
		pending.Actions = append(pending.Actions, action)
	}

	for key, pub := range in.Published {
		if present[key] || pub.Cancelled || deletedOnMobilizon(pub) {
			continue
		}
		begins, err := time.Parse(time.RFC3339, pub.BeginsOn)
		if err != nil || begins.Before(in.Now) || !in.CoveredMonths[begins.In(BrusselsTZ()).Format("2006-01")] {
			continue
		}
		pending.Actions = append(pending.Actions, mobilizonCancel(key, pub, "no longer on Luma"))
	}

	sort.SliceStable(pending.Actions, func(i, j int) bool { return pending.Actions[i].BeginsOn < pending.Actions[j].BeginsOn })
	return pending
}

func mobilizonCancel(key string, pub MobilizonPublished, reason string) MobilizonAction {
	return MobilizonAction{
		Action: "cancel", Key: key, EventID: pub.EventID, MobilizonID: pub.MobilizonID, UUID: pub.UUID,
		Title: pub.Title, BeginsOn: pub.BeginsOn, Reason: reason,
	}
}

// mobilizonIneligible says why an event with a Luma link is not ours to
// publish, or "" when it is.
func mobilizonIneligible(ev FullEvent, lumaEv MobilizonLumaEvent, haveLuma bool, publicCalendars map[string]bool) string {
	if !publicCalendars[ev.CalendarSource] {
		if ev.CalendarSource == "" {
			return "not from a public calendar"
		}
		return fmt.Sprintf("calendar %q is not public", ev.CalendarSource)
	}
	if haveLuma && lumaEv.Visibility != "" && lumaEv.Visibility != "public" {
		return "Luma visibility " + lumaEv.Visibility
	}
	return ""
}

// mobilizonEditedByHand compares the event on Mobilizon with what we pushed
// and names what someone changed there, or "".
func mobilizonEditedByHand(remote mobilizon.Event, pub MobilizonPublished) string {
	var changed []string
	// Unescaped and to the minute: a difference in how Mobilizon stores a
	// value must not read as an edit, or every hourly run would update.
	if strings.TrimSpace(html.UnescapeString(remote.Title)) != strings.TrimSpace(pub.Title) {
		changed = append(changed, "title")
	}
	if !sameMobilizonTime(remote.BeginsOn, pub.BeginsOn) || (pub.EndsOn != "" && !sameMobilizonTime(remote.EndsOn, pub.EndsOn)) {
		changed = append(changed, "time")
	}
	if remote.Status == "CANCELLED" {
		changed = append(changed, "cancelled")
	}
	return strings.Join(changed, ", ")
}

func sameMobilizonTime(a, b string) bool {
	ta, errA := time.Parse(time.RFC3339, a)
	tb, errB := time.Parse(time.RFC3339, b)
	if errA != nil || errB != nil {
		return a == b
	}
	return ta.Truncate(time.Minute).Equal(tb.Truncate(time.Minute))
}

// mobilizonEventKey normalises a Luma event URL (lu.ma or luma.com) to
// "https://luma.com/<slug>"; anything else yields "".
func mobilizonEventKey(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return ""
	}
	host := strings.TrimPrefix(strings.ToLower(u.Hostname()), "www.")
	if host != "luma.com" && host != "lu.ma" {
		return ""
	}
	slug := strings.Trim(u.Path, "/")
	if slug == "" || strings.Contains(slug, "/") {
		return ""
	}
	return "https://luma.com/" + slug
}

// mobilizonActionFor maps one of our events. lumaEv, from the Luma API, gives
// the full description and the tags when we have it.
func mobilizonActionFor(ev FullEvent, lumaEv *MobilizonLumaEvent) MobilizonAction {
	key := mobilizonEventKey(ev.URL)
	tags := mobilizonTags(ev.Tags)
	markdown := ""
	if lumaEv != nil {
		markdown = lumaEv.DescriptionMD
		if len(lumaEv.Tags) > 0 {
			tags = lumaEv.Tags
		}
	}
	title := strings.TrimSpace(ev.Name)
	a := MobilizonAction{
		Key:         key,
		EventID:     ev.ID,
		Title:       title,
		Description: mobilizonDescription(ev.Description, markdown, key),
		BeginsOn:    mobilizonTime(ev.StartAt),
		EndsOn:      mobilizonTime(ev.EndAt),
		AllDay:      ev.AllDay,
		Address:     mobilizonAddress(ev.Location),
		CoverImage:  ev.CoverImage,
		Tags:        tags,
		Category:    mobilizonCategory(tags, title),
	}
	if ev.AllDay {
		a.BeginsOn, a.EndsOn = mobilizonAllDayRange(ev.StartAt, ev.EndAt)
	}
	a.Hash = hashMobilizonAction(a)
	return a
}

func mobilizonTime(value string) string {
	if value == "" {
		return ""
	}
	t := parseEventTimeBrussels(value)
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

// mobilizonAllDayRange maps an all-day event (midnight to the exclusive
// midnight after its last day, in Brussels) to a range that ends on its last
// day (23:59), so Mobilizon doesn't show one day too many. Times are hidden
// anyway.
func mobilizonAllDayRange(startAt, endAt string) (string, string) {
	start := parseEventTimeBrussels(startAt)
	if start.IsZero() {
		return "", ""
	}
	end := parseEventTimeBrussels(endAt)
	if end.IsZero() || !end.After(start) {
		end = start.AddDate(0, 0, 1)
	}
	end = end.Add(-time.Minute)
	return start.UTC().Format(time.RFC3339), end.UTC().Format(time.RFC3339)
}

var mobilizonMarkdown = goldmark.New(
	goldmark.WithExtensions(extension.Linkify, extension.Strikethrough),
	// Raw HTML in the source is escaped (no WithUnsafe); single newlines
	// are line breaks, as they look on Luma.
	goldmark.WithRendererOptions(gmhtml.WithHardWraps()),
)

// mobilizonDescription is the HTML description: the full Markdown from the
// Luma API when we have it, else our plain-text description from the
// calendar feed. Both end with the link to Luma. Descriptions from the feed
// are often cut short ("…"), which the closing line accounts for.
func mobilizonDescription(text, markdown, lumaURL string) string {
	var b strings.Builder
	truncated := false
	if markdown = strings.TrimSpace(markdown); markdown != "" {
		var buf bytes.Buffer
		if err := mobilizonMarkdown.Convert([]byte(markdown), &buf); err == nil {
			b.WriteString(strings.TrimSpace(buf.String()) + "\n")
		} else {
			markdown = ""
		}
	}
	if markdown == "" {
		for _, para := range regexp.MustCompile(`\n\s*\n`).Split(strings.TrimSpace(text), -1) {
			if para = strings.TrimSpace(para); para == "" {
				continue
			}
			lines := strings.Split(para, "\n")
			for i := range lines {
				lines[i] = html.EscapeString(strings.TrimSpace(lines[i]))
			}
			b.WriteString("<p>" + strings.Join(lines, "<br>") + "</p>\n")
		}
		trimmed := strings.TrimSpace(text)
		truncated = strings.HasSuffix(trimmed, "…") || strings.HasSuffix(trimmed, "...")
	}
	link := fmt.Sprintf(`<a href="%s">%s</a>`, html.EscapeString(lumaURL), html.EscapeString(lumaURL))
	if truncated {
		b.WriteString("<p>Full description and registration on Luma: " + link + "</p>")
	} else {
		b.WriteString("<p>Registration on Luma: " + link + "</p>")
	}
	return b.String()
}

var hubAddress = mobilizon.Address{
	Description: "Commons Hub Brussels",
	Street:      "51 Rue de la Madeleine - Magdalenasteenweg",
	PostalCode:  "1000",
	Locality:    "Brussels",
	Country:     "Belgium",
	Geom:        "4.3552039;50.8449817",
	Timezone:    "Europe/Brussels",
}

var postalLocality = regexp.MustCompile(`^(\d{4})\s+(.+)$`)

// mobilizonAddress maps a Luma location ("Place, Street 1, 1000 City,
// Country") to a Mobilizon address. The hub gets its exact address and map
// pin; elsewhere we fill what the text gives us.
func mobilizonAddress(location string) *mobilizon.Address {
	location = strings.TrimSpace(location)
	if location == "" {
		return nil
	}
	lower := strings.ToLower(location)
	if strings.Contains(lower, "madeleine 51") || strings.Contains(lower, "51 rue de la madeleine") {
		addr := hubAddress
		return &addr
	}
	parts := strings.Split(location, ",")
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}
	addr := &mobilizon.Address{Description: parts[0], Timezone: "Europe/Brussels"}
	for i, p := range parts[1:] {
		if m := postalLocality.FindStringSubmatch(p); m != nil {
			addr.PostalCode, addr.Locality = m[1], m[2]
			if rest := parts[i+2:]; len(rest) > 0 {
				addr.Country = rest[len(rest)-1]
			}
			break
		}
		if addr.Street == "" {
			addr.Street = p
		}
	}
	return addr
}

// mobilizonTags reads tag names from the event's tags, which come either as
// strings or as {name} objects.
func mobilizonTags(raw json.RawMessage) []string {
	if len(raw) == 0 {
		return nil
	}
	var names []string
	if json.Unmarshal(raw, &names) == nil {
		return names
	}
	// A failed decode leaves zero values behind: start again.
	names = nil
	var objects []struct {
		Name string `json:"name"`
	}
	if json.Unmarshal(raw, &objects) == nil {
		for _, o := range objects {
			if o.Name != "" {
				names = append(names, o.Name)
			}
		}
	}
	return names
}

// mobilizonCategories maps words in an event's tags or title to one of
// Mobilizon's categories. The first category with a match wins, so the
// specific ones come before the broad ones (LEARNING, COMMUNITY).
var mobilizonCategories = []struct {
	Category string
	Words    []string
}{
	{"MUSIC", []string{"music", "concert", "jam", "dj", "choir"}},
	{"FILM_MEDIA", []string{"film", "movie", "screening", "cinema", "documentary", "podcast"}},
	{"THEATRE", []string{"theatre", "theater", "improv"}},
	{"COMEDY", []string{"comedy", "stand up", "standup"}},
	{"PERFORMING_VISUAL_ARTS", []string{"performance", "dance", "dancing"}},
	{"ARTS", []string{"art", "arts", "exhibition", "expo", "vernissage", "gallery", "drawing", "painting"}},
	{"PHOTOGRAPHY", []string{"photo", "photography"}},
	{"BOOK_CLUBS", []string{"book", "book club", "reading"}},
	{"CRAFTS", []string{"craft", "crafts", "repair", "repair cafe", "sewing", "knitting", "diy"}},
	{"FOOD_DRINK", []string{"food", "dinner", "lunch", "brunch", "breakfast", "potluck", "cooking", "tasting"}},
	{"HEALTH", []string{"health", "yoga", "meditation", "breathwork", "wellbeing"}},
	{"SPORTS", []string{"sport", "sports", "running"}},
	{"OUTDOORS_ADVENTURE", []string{"hike", "hiking", "outdoor", "outdoors"}},
	{"GAMES", []string{"game", "games", "boardgame", "board game", "quiz"}},
	{"FAMILY_EDUCATION", []string{"kids", "children", "family"}},
	{"LANGUAGE_CULTURE", []string{"language", "language exchange", "culture"}},
	{"SCIENCE_TECH", []string{"tech", "technology", "ai", "hackathon", "blockchain", "web3", "crypto", "bitcoin", "ethereum", "nostr", "coding", "developer", "developers", "open source", "software"}},
	{"MOVEMENTS_POLITICS", []string{"politics", "activism", "democracy", "policy"}},
	{"CAUSES", []string{"climate", "sustainability", "solidarity", "fundraiser"}},
	{"BUSINESS", []string{"business", "startup", "entrepreneurs", "founders"}},
	{"NETWORKING", []string{"networking", "meetup", "apero"}},
	{"PARTY", []string{"party", "celebration", "festival"}},
	{"LEARNING", []string{"workshop", "talk", "lecture", "conference", "course", "class", "training", "seminar", "masterclass", "webinar", "learning"}},
	{"COMMUNITY", []string{"community", "assembly", "commons", "gathering"}},
}

var accentFolder = strings.NewReplacer("é", "e", "è", "e", "ê", "e", "ë", "e", "à", "a", "â", "a", "ç", "c", "ô", "o", "î", "i", "ï", "i", "ü", "u", "û", "u")

// mobilizonCategory picks the category from the tags first, then the title.
// MEETING, Mobilizon's default, when nothing matches.
func mobilizonCategory(tags []string, title string) string {
	for _, text := range []string{strings.Join(tags, " , "), title} {
		norm := " " + nonAlnum.ReplaceAllString(accentFolder.Replace(strings.ToLower(text)), " ") + " "
		for _, c := range mobilizonCategories {
			for _, w := range c.Words {
				if strings.Contains(norm, " "+w+" ") || strings.Contains(norm, " "+w+"s ") {
					return c.Category
				}
			}
		}
	}
	return "MEETING"
}

func hashMobilizonAction(a MobilizonAction) string {
	data, _ := json.Marshal([]interface{}{a.Title, a.Description, a.BeginsOn, a.EndsOn, a.Address, a.CoverImage, a.Tags, a.Category, a.AllDay})
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:8])
}

var nonAlnum = regexp.MustCompile(`[^a-z0-9]+`)

func normaliseMobilizonTitle(s string) string {
	s = regexp.MustCompile(`\[[A-Za-z]{2}\]`).ReplaceAllString(strings.ToLower(s), "")
	return strings.TrimSpace(nonAlnum.ReplaceAllString(s, " "))
}

// findMobilizonLookalike finds a group event at the same time with a title
// that contains ours (or the other way round), e.g. one posted by hand.
func findMobilizonLookalike(remote []mobilizon.Event, a MobilizonAction) *mobilizon.Event {
	want := normaliseMobilizonTitle(a.Title)
	begins, err := time.Parse(time.RFC3339, a.BeginsOn)
	if err != nil || want == "" {
		return nil
	}
	for i, e := range remote {
		t, err := time.Parse(time.RFC3339, e.BeginsOn)
		if err != nil || !t.Equal(begins) {
			continue
		}
		have := normaliseMobilizonTitle(e.Title)
		if have != "" && (strings.Contains(have, want) || strings.Contains(want, have)) {
			return &remote[i]
		}
	}
	return nil
}
