package cmd

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/CommonsHub/chb/luma"
	"github.com/CommonsHub/chb/providers/mobilizon"
)

// MobilizonEventsFile is the on-disk shape of providers/mobilizon/events.json.
type MobilizonEventsFile struct {
	PulledAt string `json:"pulledAt"`
	Instance string `json:"instance"`
	// Authenticated is true when the pull was logged in, so the list
	// includes drafts: an event we pushed that is missing from it was
	// deleted on Mobilizon.
	Authenticated bool            `json:"authenticated,omitempty"`
	Group         mobilizon.Group `json:"group"`
}

// MobilizonLumaFile is providers/mobilizon/luma.json: our upcoming events as
// the Luma API returns them. The calendar feed cuts descriptions short and
// says nothing about visibility; the API has both.
type MobilizonLumaFile struct {
	PulledAt string               `json:"pulledAt"`
	Events   []MobilizonLumaEvent `json:"events"`
}

// MobilizonLumaEvent is one Luma event. Only public events keep their name,
// description and tags: the file is part of the public data.
type MobilizonLumaEvent struct {
	URL           string   `json:"url"`
	APIID         string   `json:"apiId"`
	Visibility    string   `json:"visibility"`
	Name          string   `json:"name,omitempty"`
	DescriptionMD string   `json:"descriptionMd,omitempty"`
	Tags          []string `json:"tags,omitempty"`
}

// MobilizonPull mirrors the group's events into providers/mobilizon/events.json
// and, when LUMA_API_KEY is set, our upcoming Luma events into luma.json.
// It logs in when credentials are set, so drafts the account can see are
// included; otherwise it reads the public listing.
func MobilizonPull(args []string) error {
	if HasFlag(args, "--help", "-h", "help") {
		printMobilizonHelp()
		return nil
	}
	sl := NewStatusLine("Mobilizon")
	summary, err := pullMobilizon(DataDir(), sl.SetSubtask)
	if err != nil {
		sl.Final(StepMark(err, nil), "error: "+err.Error())
		return err
	}
	sl.Final(StepMark(nil, nil), summary)
	fmt.Printf("  %s↪ Next: chb mobilizon generate%s\n", Fmt.Dim, Fmt.Reset)
	return nil
}

// pullMobilizon fetches the group and our Luma events and returns a one-line
// summary. A failing Luma API keeps the previous luma.json and only warns.
func pullMobilizon(dataDir string, progress func(string)) (string, error) {
	cfg := loadMobilizonConfig()
	client := mobilizon.NewClient(cfg.URL)
	if cfg.Email != "" && cfg.Password != "" {
		progress("logging in")
		if err := client.Login(cfg.Email, cfg.Password); err != nil {
			return "", err
		}
	}
	progress("fetching @" + cfg.Group)
	group, err := pullMobilizonGroup(client, cfg.Group)
	if err != nil {
		return "", err
	}
	summary := fmt.Sprintf("@%s: %s", cfg.Group, Pluralize(len(group.Events), "event", ""))

	progress("fetching Luma events")
	n, err := pullMobilizonLuma(dataDir, time.Now())
	switch {
	case err != nil:
		Warnf("Luma API: %v (keeping the previous %s)", err, mobilizon.LumaFile)
	case n >= 0:
		summary += fmt.Sprintf(", Luma: %s", Pluralize(n, "upcoming event", ""))
	}
	return summary, nil
}

func pullMobilizonGroup(client *mobilizon.Client, username string) (*mobilizon.Group, error) {
	group, err := client.GroupEvents(username)
	if err != nil {
		return nil, err
	}
	file := MobilizonEventsFile{
		PulledAt:      time.Now().UTC().Format(time.RFC3339),
		Instance:      client.BaseURL,
		Authenticated: client.LoggedIn(),
		Group:         *group,
	}
	return group, mobilizon.WriteJSON(mobilizon.EventsPath(DataDir()), file)
}

// pullMobilizonLuma writes luma.json from the Luma API and returns how many
// upcoming events it holds, or -1 when LUMA_API_KEY is not set. Without a key
// the file is removed, so a stale one can't speak for the calendar.
func pullMobilizonLuma(dataDir string, now time.Time) (int, error) {
	path := mobilizon.LumaPath(dataDir)
	if !luma.HasAPIKey() {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return -1, err
		}
		return -1, nil
	}
	entries, err := luma.GetAllCalendarEvents("", now.UTC().Format(time.RFC3339), "")
	if err != nil {
		return 0, err
	}
	file := MobilizonLumaFile{PulledAt: now.UTC().Format(time.RFC3339), Events: []MobilizonLumaEvent{}}
	for _, entry := range entries {
		if ev := mobilizonLumaEventFrom(entry); ev.URL != "" {
			file.Events = append(file.Events, ev)
		}
	}
	return len(file.Events), mobilizon.WriteJSON(path, file)
}

func mobilizonLumaEventFrom(entry luma.CalendarEntry) MobilizonLumaEvent {
	ev := entry.Event
	key := mobilizonEventKey(ev.URL)
	if key == "" && ev.URL != "" && !strings.Contains(ev.URL, "/") {
		// The API may give the bare slug.
		key = mobilizonEventKey("https://luma.com/" + ev.URL)
	}
	out := MobilizonLumaEvent{URL: key, APIID: ev.APIID, Visibility: strings.ToLower(strings.TrimSpace(ev.Visibility))}
	if out.Visibility != "public" {
		return out
	}
	out.Name = ev.Name
	out.DescriptionMD = ev.DescriptionMD
	out.Tags = mobilizonTags(entry.Tags)
	if len(out.Tags) == 0 {
		out.Tags = mobilizonTags(ev.Tags)
	}
	return out
}

// loadMobilizonLuma reads luma.json, keyed by Luma URL. Nil when absent.
func loadMobilizonLuma(dataDir string) (map[string]MobilizonLumaEvent, error) {
	var file MobilizonLumaFile
	if err := mobilizon.ReadJSON(mobilizon.LumaPath(dataDir), &file); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	out := make(map[string]MobilizonLumaEvent, len(file.Events))
	for _, ev := range file.Events {
		out[ev.URL] = ev
	}
	return out, nil
}
