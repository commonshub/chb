// Package mobilizon is the Mobilizon target: we pull the events of one group
// and push our public calendar events into it.
//
// Files, all under DATA_DIR/latest/providers/mobilizon/:
//
//	events.json          the group's events, as the API returned them (pull)
//	luma.json            our upcoming Luma events from the Luma API, when
//	                     LUMA_API_KEY is set: full descriptions and visibility (pull)
//	pending/events.json  what the next push will create, update or cancel (generate)
//	published.json       what we pushed: Mobilizon IDs and content hashes (push)
package mobilizon

import (
	"encoding/json"
	"os"
	"path/filepath"

	"github.com/CommonsHub/chb/providers"
)

const (
	Source        = "mobilizon"
	EventsFile    = "events.json"
	LumaFile      = "luma.json"
	PendingFile   = "events.json"
	PublishedFile = "published.json"
)

type SourceProvider struct{}

func (SourceProvider) Name() string {
	return Source
}

func (SourceProvider) Files() []providers.File {
	return []providers.File{
		{Name: EventsFile, Description: "Events of the Mobilizon group, as last pulled.", Private: false},
		{Name: LumaFile, Description: "Our upcoming public Luma events, from the Luma API: full descriptions, visibility and tags.", Private: false},
		{Name: "pending/" + PendingFile, Description: "Creates, updates and cancellations for the next push.", Private: false},
		{Name: PublishedFile, Description: "Events we published: Mobilizon IDs and content hashes.", Private: false},
	}
}

// Path returns DATA_DIR/latest/providers/mobilizon/<elems...>.
func Path(dataDir string, elems ...string) string {
	parts := append([]string{dataDir, "latest", "providers", Source}, elems...)
	return filepath.Join(parts...)
}

func EventsPath(dataDir string) string    { return Path(dataDir, EventsFile) }
func LumaPath(dataDir string) string      { return Path(dataDir, LumaFile) }
func PendingPath(dataDir string) string   { return Path(dataDir, "pending", PendingFile) }
func PublishedPath(dataDir string) string { return Path(dataDir, PublishedFile) }

// ReadJSON decodes path into v. A missing file leaves v untouched and
// returns os.ErrNotExist so callers can tell "never pulled" from "empty".
func ReadJSON(path string, v interface{}) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, v)
}

func WriteJSON(path string, v interface{}) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	// Write then rename: `chb mobilizon push --yes` gives up on a hung
	// instance by exiting, which must not leave published.json half
	// written.
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	if _, err := tmp.Write(append(data, '\n')); err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	if err := os.Chmod(tmp.Name(), 0644); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	return os.Rename(tmp.Name(), path)
}
