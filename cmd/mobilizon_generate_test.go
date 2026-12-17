package cmd

import (
	"strings"
	"testing"
	"time"

	"github.com/CommonsHub/chb/luma"
	"github.com/CommonsHub/chb/providers/mobilizon"
)

var mobilizonNow = time.Date(2026, 9, 26, 12, 0, 0, 0, time.UTC)

func lumaEvent(slug, name, start string) FullEvent {
	return FullEvent{
		ID:             "evt-" + slug + "@events.lu.ma",
		Name:           name,
		Description:    "First line\nsecond line\n\nMore <soon>…",
		StartAt:        start,
		EndAt:          start[:11] + "23:00:00+02:00",
		Location:       "Commons Hub Brussels, Rue de la Madeleine 51, 1000 Bruxelles, Belgium",
		URL:            "https://luma.com/" + slug,
		CalendarSource: "luma",
	}
}

// planFor plans with the Luma calendar as the only public one.
func planFor(events []FullEvent, remote []mobilizon.Event, published map[string]MobilizonPublished, covered map[string]bool) *MobilizonPendingFile {
	return planMobilizon(mobilizonPlanInput{
		Events: events, Remote: remote, Published: published, CoveredMonths: covered,
		PublicCalendars: map[string]bool{"luma": true}, Now: mobilizonNow,
	})
}

func actionsByKey(p *MobilizonPendingFile) map[string]MobilizonAction {
	out := map[string]MobilizonAction{}
	for _, a := range p.Actions {
		out[a.Key] = a
	}
	return out
}

func TestPlanMobilizonCreatesUpcomingLumaEvents(t *testing.T) {
	events := []FullEvent{
		lumaEvent("new1", "Potluck", "2026-10-02T12:30:00+02:00"),
		lumaEvent("past", "Yesterday", "2026-09-25T12:30:00+02:00"),
		{ID: "g1", Name: "Google only", StartAt: "2026-10-03T10:00:00+02:00", URL: "https://example.org/x", CalendarSource: "google"},
	}
	p := planFor(events, nil, nil, nil)
	if len(p.Actions) != 1 || p.Actions[0].Action != "create" || p.Actions[0].Key != "https://luma.com/new1" {
		t.Fatalf("want one create for new1, got %+v", p.Actions)
	}
	a := p.Actions[0]
	if a.BeginsOn != "2026-10-02T10:30:00Z" {
		t.Errorf("beginsOn = %s, want UTC", a.BeginsOn)
	}
	if a.Address == nil || a.Address.Geom != hubAddress.Geom {
		t.Errorf("hub location should map to the hub address, got %+v", a.Address)
	}
}

func TestPlanMobilizonUpdatesOnlyWhenChanged(t *testing.T) {
	ev := lumaEvent("same", "Talk", "2026-10-02T18:00:00+02:00")
	published := map[string]MobilizonPublished{
		"https://luma.com/same": {MobilizonID: "7", UUID: "u7", Hash: mobilizonActionFor(ev, nil).Hash},
	}
	if p := planFor([]FullEvent{ev}, nil, published, nil); len(p.Actions) != 0 {
		t.Fatalf("unchanged event should not be planned, got %+v", p.Actions)
	}
	ev.Name = "Talk (moved)"
	p := planFor([]FullEvent{ev}, nil, published, nil)
	if len(p.Actions) != 1 || p.Actions[0].Action != "update" || p.Actions[0].MobilizonID != "7" {
		t.Fatalf("want update of 7, got %+v", p.Actions)
	}
}

func TestPlanMobilizonAdoptsEventWithSameLumaLink(t *testing.T) {
	ev := lumaEvent("abc", "Walk", "2026-10-02T16:00:00+02:00")
	remote := []mobilizon.Event{{ID: "9", UUID: "u9", Title: "Walk", ExternalParticipationURL: "https://lu.ma/abc"}}
	a := actionsByKey(planFor([]FullEvent{ev}, remote, nil, nil))["https://luma.com/abc"]
	if a.Action != "update" || a.MobilizonID != "9" {
		t.Fatalf("want update of the existing event, got %+v", a)
	}
}

func TestPlanMobilizonSkipsEventPostedByHand(t *testing.T) {
	ev := lumaEvent("did", "Digital Independence Day", "2026-10-04T12:00:00+02:00")
	remote := []mobilizon.Event{{ID: "1", UUID: "u1", Title: "[EN] Digital Independence Day", BeginsOn: "2026-10-04T10:00:00Z", ExternalParticipationURL: "https://luma.com/other"}}
	p := planFor([]FullEvent{ev}, remote, nil, nil)
	if len(p.Actions) != 0 || len(p.Skipped) != 1 || p.Skipped[0].UUID != "u1" {
		t.Fatalf("want the event skipped, got actions %+v skipped %+v", p.Actions, p.Skipped)
	}
}

func TestPlanMobilizonCancelsOnlyWithinSyncedMonths(t *testing.T) {
	published := map[string]MobilizonPublished{
		"https://luma.com/gone":    {MobilizonID: "1", UUID: "u1", Title: "Gone", BeginsOn: "2026-10-09T10:30:00Z"},
		"https://luma.com/later":   {MobilizonID: "2", UUID: "u2", Title: "Later", BeginsOn: "2027-03-05T10:30:00Z"},
		"https://luma.com/over":    {MobilizonID: "3", UUID: "u3", Title: "Over", BeginsOn: "2026-09-01T10:30:00Z"},
		"https://luma.com/already": {MobilizonID: "4", UUID: "u4", Title: "Already", BeginsOn: "2026-10-10T10:30:00Z", Cancelled: true},
	}
	p := planFor(nil, nil, published, map[string]bool{"2026-10": true, "2026-09": true})
	if len(p.Actions) != 1 || p.Actions[0].Action != "cancel" || p.Actions[0].MobilizonID != "1" {
		t.Fatalf("want only 'gone' cancelled, got %+v", p.Actions)
	}
}

func TestMobilizonEventKey(t *testing.T) {
	cases := map[string]string{
		"https://lu.ma/abc":          "https://luma.com/abc",
		"https://www.luma.com/abc/":  "https://luma.com/abc",
		"https://luma.com/abc?tk=1":  "https://luma.com/abc",
		"https://luma.com/event/x/y": "",
		"https://example.org/abc":    "",
		"":                           "",
	}
	for in, want := range cases {
		if got := mobilizonEventKey(in); got != want {
			t.Errorf("mobilizonEventKey(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestMobilizonAddressElsewhere(t *testing.T) {
	a := mobilizonAddress("Smart cooperative, Rue Coenraets 72, 1060 Saint-Gilles, Belgium")
	want := mobilizon.Address{Description: "Smart cooperative", Street: "Rue Coenraets 72", PostalCode: "1060", Locality: "Saint-Gilles", Country: "Belgium", Timezone: "Europe/Brussels"}
	if a == nil || *a != want {
		t.Fatalf("got %+v, want %+v", a, want)
	}
	if mobilizonAddress("") != nil {
		t.Error("empty location should give no address")
	}
}

func TestMobilizonDescription(t *testing.T) {
	got := mobilizonDescription("First line\nsecond line\n\nMore <soon>…", "", "https://luma.com/x")
	for _, want := range []string{
		"<p>First line<br>second line</p>",
		"<p>More &lt;soon&gt;…</p>",
		`Full description and registration on Luma: <a href="https://luma.com/x">`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("description missing %q:\n%s", want, got)
		}
	}
	if full := mobilizonDescription("Complete.", "", "https://luma.com/x"); !strings.Contains(full, "<p>Registration on Luma:") {
		t.Errorf("complete description should only point to registration:\n%s", full)
	}
}

func TestMobilizonDraftsToPublish(t *testing.T) {
	published := &MobilizonPublishedFile{Events: map[string]MobilizonPublished{
		"https://luma.com/a": {MobilizonID: "1", Draft: true},
		"https://luma.com/b": {MobilizonID: "2", Draft: true},
		"https://luma.com/c": {MobilizonID: "3"},
	}}
	got := mobilizonDraftsToPublish(published, []MobilizonAction{{Key: "https://luma.com/b"}})
	if len(got) != 1 || got[0].MobilizonID != "1" || got[0].Action != "publish" {
		t.Fatalf("want publish of a only, got %+v", got)
	}
}

func TestPlanMobilizonPublishesOnlyPublicCalendars(t *testing.T) {
	ours := lumaEvent("ours", "Ours", "2026-10-02T18:00:00+02:00")
	partner := lumaEvent("partner", "Partner event", "2026-10-03T18:00:00+02:00")
	partner.CalendarSource = "ostrom"
	wasOurs := lumaEvent("moved", "Moved to a room calendar", "2026-10-04T18:00:00+02:00")
	wasOurs.CalendarSource = "google"
	published := map[string]MobilizonPublished{
		"https://luma.com/moved": {MobilizonID: "8", UUID: "u8", Title: "Moved to a room calendar", BeginsOn: "2026-10-04T16:00:00Z"},
	}
	p := planFor([]FullEvent{ours, partner, wasOurs}, nil, published, nil)
	got := actionsByKey(p)
	if len(got) != 2 || got["https://luma.com/ours"].Action != "create" || got["https://luma.com/moved"].Action != "cancel" {
		t.Fatalf("want create ours and cancel moved, got %+v", p.Actions)
	}
	if !strings.HasPrefix(got["https://luma.com/moved"].Reason, "no longer public") {
		t.Errorf("cancel reason = %q", got["https://luma.com/moved"].Reason)
	}
	if len(p.Skipped) != 1 || p.Skipped[0].Title != "Partner event" || !strings.Contains(p.Skipped[0].Reason, `"ostrom" is not public`) {
		t.Fatalf("want the partner event skipped, got %+v", p.Skipped)
	}
}

func TestPlanMobilizonUsesLumaAPI(t *testing.T) {
	public := lumaEvent("pub", "Public", "2026-10-02T18:00:00+02:00")
	members := lumaEvent("mem", "Members only", "2026-10-03T18:00:00+02:00")
	in := mobilizonPlanInput{
		Events:          []FullEvent{public, members},
		PublicCalendars: map[string]bool{"luma": true},
		Luma: map[string]MobilizonLumaEvent{
			"https://luma.com/pub": {URL: "https://luma.com/pub", Visibility: "public", DescriptionMD: "**Full** text\nwith a [link](https://example.org)", Tags: []string{"Workshop"}},
			"https://luma.com/mem": {URL: "https://luma.com/mem", Visibility: "members-only"},
		},
		Now: mobilizonNow,
	}
	p := planMobilizon(in)
	if len(p.Actions) != 1 || len(p.Skipped) != 1 || p.Skipped[0].Reason != "Luma visibility members-only" {
		t.Fatalf("want one create and the members-only event skipped, got %+v / %+v", p.Actions, p.Skipped)
	}
	a := p.Actions[0]
	for _, want := range []string{"<strong>Full</strong> text<br>", `<a href="https://example.org">link</a>`, "<p>Registration on Luma:"} {
		if !strings.Contains(a.Description, want) {
			t.Errorf("description missing %q:\n%s", want, a.Description)
		}
	}
	if strings.Contains(a.Description, "Full description and registration") {
		t.Errorf("full description should not say it is cut short:\n%s", a.Description)
	}
	if a.Category != "LEARNING" || len(a.Tags) != 1 || a.Tags[0] != "Workshop" {
		t.Errorf("want Luma tags and LEARNING, got tags %v category %s", a.Tags, a.Category)
	}
}

func TestMobilizonDescriptionEscapesRawHTML(t *testing.T) {
	got := mobilizonDescription("", "<script>alert(1)</script>\n\nhi", "https://luma.com/x")
	if strings.Contains(got, "<script>") {
		t.Fatalf("raw HTML must not pass through:\n%s", got)
	}
}

func TestPlanMobilizonNoticesChangesOnMobilizon(t *testing.T) {
	ev := lumaEvent("talk", "Talk", "2026-10-02T18:00:00+02:00")
	a := mobilizonActionFor(ev, nil)
	pub := MobilizonPublished{MobilizonID: "7", UUID: "u7", Title: a.Title, BeginsOn: a.BeginsOn, EndsOn: a.EndsOn, Hash: a.Hash}
	published := map[string]MobilizonPublished{a.Key: pub}
	other := mobilizon.Event{ID: "99", UUID: "u99", Title: "Someone else's", BeginsOn: "2026-11-01T10:00:00Z"}
	same := mobilizon.Event{ID: "7", UUID: "u7", Title: a.Title, BeginsOn: a.BeginsOn, EndsOn: a.EndsOn, Status: "CONFIRMED"}

	if p := planFor([]FullEvent{ev}, []mobilizon.Event{other, same}, published, nil); len(p.Actions) != 0 {
		t.Fatalf("in step with Mobilizon: want nothing, got %+v", p.Actions)
	}

	edited := same
	edited.Title, edited.BeginsOn = "Talk (edited)", "2026-10-02T17:00:00Z"
	got := actionsByKey(planFor([]FullEvent{ev}, []mobilizon.Event{other, edited}, published, nil))[a.Key]
	if got.Action != "update" || got.MobilizonID != "7" || !strings.Contains(got.Reason, "edited on Mobilizon (title, time)") {
		t.Fatalf("edited by hand: want an update restoring Luma's, got %+v", got)
	}

	got = actionsByKey(planFor([]FullEvent{ev}, []mobilizon.Event{other}, published, nil))[a.Key]
	if got.Action != "create" || got.MobilizonID != "" || got.Reason != "deleted on Mobilizon" {
		t.Fatalf("deleted: want it created again, got %+v", got)
	}

	if p := planFor([]FullEvent{ev}, nil, published, nil); len(p.Actions) != 0 {
		t.Fatalf("empty listing: want no conclusion, got %+v", p.Actions)
	}

	draft := map[string]MobilizonPublished{a.Key: func() MobilizonPublished { d := pub; d.Draft = true; return d }()}
	if p := planFor([]FullEvent{ev}, []mobilizon.Event{other}, draft, nil); len(p.Actions) != 0 {
		t.Fatalf("draft missing from a public listing: want nothing, got %+v", p.Actions)
	}
	in := mobilizonPlanInput{Events: []FullEvent{ev}, Remote: []mobilizon.Event{other}, RemoteComplete: true, Published: draft, PublicCalendars: map[string]bool{"luma": true}, Now: mobilizonNow}
	if got := actionsByKey(planMobilizon(in))[a.Key]; got.Action != "create" {
		t.Fatalf("draft missing from a logged-in listing: want it created again, got %+v", got)
	}
}

func TestPlanMobilizonDoesNotCancelWhatIsGone(t *testing.T) {
	published := map[string]MobilizonPublished{
		"https://luma.com/gone": {MobilizonID: "1", UUID: "u1", Title: "Gone", BeginsOn: "2026-10-09T10:30:00Z"},
	}
	remote := []mobilizon.Event{{ID: "99", Title: "Other"}}
	if p := planFor(nil, remote, published, map[string]bool{"2026-10": true}); len(p.Actions) != 0 {
		t.Fatalf("deleted on Mobilizon and gone from Luma: nothing to cancel, got %+v", p.Actions)
	}
}

func TestMobilizonAllDay(t *testing.T) {
	ev := lumaEvent("fair", "Commons Fair", "2026-10-10T00:00:00+02:00")
	ev.AllDay = true
	ev.EndAt = "2026-10-12T00:00:00+02:00"
	a := mobilizonActionFor(ev, nil)
	if !a.AllDay || a.BeginsOn != "2026-10-09T22:00:00Z" || a.EndsOn != "2026-10-11T21:59:00Z" {
		t.Fatalf("two-day event: got allDay=%v %s → %s", a.AllDay, a.BeginsOn, a.EndsOn)
	}
	ev.EndAt = ""
	if a := mobilizonActionFor(ev, nil); a.EndsOn != "2026-10-10T21:59:00Z" {
		t.Fatalf("no end: want the end of the day, got %s", a.EndsOn)
	}
}

func TestMobilizonCategory(t *testing.T) {
	cases := []struct {
		tags  []string
		title string
		want  string
	}{
		{[]string{"Workshop"}, "Regen finance", "LEARNING"},
		{nil, "Bitcoin meetup", "SCIENCE_TECH"},
		{nil, "Potluck & Apéro", "FOOD_DRINK"},
		{nil, "Apéro des voisins", "NETWORKING"},
		{[]string{"Concerts"}, "Workshop", "MUSIC"},
		{nil, "Commons Hub monthly assembly", "COMMUNITY"},
		{nil, "Board meeting", "MEETING"},
		{nil, "Startup pitch night", "BUSINESS"},
	}
	for _, c := range cases {
		if got := mobilizonCategory(c.tags, c.title); got != c.want {
			t.Errorf("mobilizonCategory(%v, %q) = %s, want %s", c.tags, c.title, got, c.want)
		}
	}
}

func TestMobilizonLumaEventKeepsOnlyPublicDetails(t *testing.T) {
	var entry luma.CalendarEntry
	entry.Event = luma.Event{APIID: "evt-1", URL: "https://lu.ma/secret", Visibility: "private", Name: "Private dinner", DescriptionMD: "Guests only"}
	got := mobilizonLumaEventFrom(entry)
	if got.URL != "https://luma.com/secret" || got.Visibility != "private" || got.Name != "" || got.DescriptionMD != "" {
		t.Fatalf("private event should keep only URL and visibility, got %+v", got)
	}
	entry.Event = luma.Event{APIID: "evt-2", URL: "open-day", Visibility: "public", Name: "Open day", DescriptionMD: "Come"}
	entry.Tags = []byte(`[{"api_id":"t1","name":"Community"}]`)
	got = mobilizonLumaEventFrom(entry)
	if got.URL != "https://luma.com/open-day" || got.DescriptionMD != "Come" || len(got.Tags) != 1 || got.Tags[0] != "Community" {
		t.Fatalf("public event from a bare slug: got %+v", got)
	}
}

func TestMobilizonEditedByHandIgnoresStorageDifferences(t *testing.T) {
	pub := MobilizonPublished{Title: "Potluck & Apéro", BeginsOn: "2026-10-02T16:00:00Z", EndsOn: "2026-10-02T21:59:00Z"}
	remote := mobilizon.Event{Title: "Potluck &amp; Apéro", BeginsOn: "2026-10-02T16:00:00Z", EndsOn: "2026-10-02T21:59:00.000000Z", Status: "CONFIRMED"}
	if got := mobilizonEditedByHand(remote, pub); got != "" {
		t.Fatalf("same event stored differently read as edited: %s", got)
	}
}
