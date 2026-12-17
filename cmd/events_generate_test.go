package cmd

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestFormatEventTimeBrusselsHardcodesBrusselsOffset(t *testing.T) {
	utc := time.Date(2026, 7, 1, 17, 0, 0, 0, time.UTC)
	if got := formatEventTimeBrussels(utc); got != "2026-07-01T19:00:00+02:00" {
		t.Fatalf("formatEventTimeBrussels() = %q", got)
	}
}

func TestParseEventTimeBrusselsHardcodesBrusselsOffset(t *testing.T) {
	got := parseEventTimeBrussels("2026-01-01T12:00:00Z")
	if got.Location().String() != TIMEZONE {
		t.Fatalf("location = %q, want %q", got.Location(), TIMEZONE)
	}
	if got.Format(time.RFC3339) != "2026-01-01T13:00:00+01:00" {
		t.Fatalf("time = %s", got.Format(time.RFC3339))
	}
}

func TestGenerateEventsWritesLatestMarkdown(t *testing.T) {
	dataDir := t.TempDir()
	t.Setenv("DATA_DIR", dataDir)

	eventsDir := filepath.Join(dataDir, "2099", "01", stewardsDirName)
	if err := os.MkdirAll(eventsDir, 0755); err != nil {
		t.Fatalf("mkdir events dir: %v", err)
	}
	eventsJSON := `{
	  "month": "2099-01",
	  "events": [{
	    "id": "evt-1",
	    "name": "Future Brussels Event",
	    "description": "A generated event.",
	    "startAt": "2099-01-10T19:00:00+01:00",
	    "endAt": "2099-01-10T21:00:00+01:00",
	    "location": "Commons Hub Brussels",
	    "url": "https://example.com/event"
	  }]
	}`
	if err := os.WriteFile(filepath.Join(eventsDir, "events.json"), []byte(eventsJSON), 0644); err != nil {
		t.Fatalf("write events fixture: %v", err)
	}

	if err := GenerateEvents(nil); err != nil {
		t.Fatalf("GenerateEvents: %v", err)
	}

	mdPath := filepath.Join(dataDir, "latest", stewardsDirName, "events.md")
	data, err := os.ReadFile(mdPath)
	if err != nil {
		t.Fatalf("expected latest generated events.md: %v", err)
	}
	if !strings.Contains(string(data), "Future Brussels Event") {
		t.Fatalf("events.md missing event:\n%s", data)
	}
	if _, err := os.Stat(filepath.Join(dataDir, stewardsDirName)); !os.IsNotExist(err) {
		t.Fatalf("GenerateEvents should not create DATA_DIR/generated, got err=%v", err)
	}
}

func TestGenerateEventsWritesLatestJSONFromSameUpcomingSetAsMarkdown(t *testing.T) {
	dataDir := t.TempDir()
	t.Setenv("DATA_DIR", dataDir)

	eventsDir := filepath.Join(dataDir, "2099", "02", stewardsDirName)
	if err := os.MkdirAll(eventsDir, 0755); err != nil {
		t.Fatalf("mkdir events dir: %v", err)
	}
	eventsJSON := `{
	  "month": "2099-02",
	  "events": [{
	    "id": "evt-with-url",
	    "name": "Future Event With URL",
	    "startAt": "2099-02-10T19:00:00+01:00",
	    "url": "https://example.com/event"
	  }, {
	    "id": "evt-without-url",
	    "name": "Future Event Without URL",
	    "startAt": "2099-02-11T19:00:00+01:00"
	  }]
	}`
	if err := os.WriteFile(filepath.Join(eventsDir, "events.json"), []byte(eventsJSON), 0644); err != nil {
		t.Fatalf("write events fixture: %v", err)
	}

	if err := GenerateEvents(nil); err != nil {
		t.Fatalf("GenerateEvents: %v", err)
	}

	latestData, err := os.ReadFile(filepath.Join(dataDir, "latest", stewardsDirName, "events.json"))
	if err != nil {
		t.Fatalf("read latest events.json: %v", err)
	}
	var latest LatestEventsFile
	if err := json.Unmarshal(latestData, &latest); err != nil {
		t.Fatalf("parse latest events.json: %v", err)
	}
	if latest.Count != 2 || len(latest.Events) != 2 {
		t.Fatalf("latest events.json count=%d len=%d, want 2; payload=%s", latest.Count, len(latest.Events), latestData)
	}

	mdData, err := os.ReadFile(filepath.Join(dataDir, "latest", stewardsDirName, "events.md"))
	if err != nil {
		t.Fatalf("read events.md: %v", err)
	}
	md := string(mdData)
	for _, want := range []string{"Future Event With URL", "Future Event Without URL"} {
		if !strings.Contains(md, want) {
			t.Fatalf("events.md missing %q:\n%s", want, md)
		}
	}
}

func TestDedupeFullEventsMatchesSameURLOnSameDayDespiteDifferentTimes(t *testing.T) {
	luma := FullEvent{ID: "evt-1@events.luma.com", URL: "https://luma.com/commons-vzr0", StartAt: "2026-10-16T14:00:00+02:00", EndAt: "2026-10-16T17:20:00+02:00", CoverImage: "https://images.lumacdn.com/x.png", Description: "The real event"}
	booking := FullEvent{ID: "abc@google.com", URL: "https://luma.com/commons-vzr0", StartAt: "2026-10-16T14:00:00+02:00", EndAt: "2026-10-16T18:00:00+02:00", Description: "Room booking"}
	nextWeek := FullEvent{ID: "def@google.com", URL: "https://luma.com/commons-vzr0", StartAt: "2026-10-23T14:00:00+02:00", EndAt: "2026-10-23T18:00:00+02:00"}
	noURL := FullEvent{ID: "ghi@google.com", StartAt: "2026-10-16T14:00:00+02:00", EndAt: "2026-10-16T18:00:00+02:00"}

	got := dedupeFullEvents([]FullEvent{booking, luma, nextWeek, noURL})
	if len(got) != 3 {
		t.Fatalf("got %d events, want 3 (booking folded into the Luma event)", len(got))
	}
	if got[0].ID != luma.ID {
		t.Fatalf("kept %q, want the Luma record with the cover", got[0].ID)
	}
}

func TestDedupeFullEventsKeepsThePublicCalendar(t *testing.T) {
	orig := publicCalendarSlugs
	publicCalendarSlugs = func() map[string]bool { return map[string]bool{"luma": true} }
	t.Cleanup(func() { publicCalendarSlugs = orig })

	luma := FullEvent{ID: "evt-1@events.lu.ma", URL: "https://luma.com/x", StartAt: "2026-10-16T14:00:00+02:00", Description: "Short", CalendarSource: "luma"}
	room := FullEvent{ID: "abc@google.com", URL: "https://luma.com/x", StartAt: "2026-10-16T14:00:00+02:00", Description: "A much longer description", CalendarSource: "google"}
	for _, order := range [][]FullEvent{{luma, room}, {room, luma}} {
		got := dedupeFullEvents(order)
		if len(got) != 1 || got[0].ID != room.ID || got[0].CalendarSource != "luma" {
			t.Fatalf("want the richer record, from the public calendar; got %+v", got)
		}
	}
}
