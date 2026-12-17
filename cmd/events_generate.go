package cmd

// events_generate.go owns the *generate* side of the events pipeline: reading
// in-memory parsed ICS events (handed over by events_sync.go after fetching)
// and producing every derived artifact under stewards/ — events.json per
// month, public.ics, yearly aggregates, events.csv, and the human-facing
// markdown summaries. All timezone normalisation to Europe/Brussels and
// AllDay handling live here. Sync code in events_sync.go must not write to
// stewards/. See docs/philosophy.md.

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/CommonsHub/chb/ical"
	"github.com/CommonsHub/chb/og"
)

// ── Generated event types ───────────────────────────────────────────────────

// FullEvent is the rich event structure written to events.json
type FullEvent struct {
	ID              string            `json:"id"`
	Name            string            `json:"name"`
	Description     string            `json:"description,omitempty"`
	StartAt         string            `json:"startAt"`
	EndAt           string            `json:"endAt,omitempty"`
	AllDay          bool              `json:"allDay,omitempty"`
	Timezone        string            `json:"timezone,omitempty"`
	Location        string            `json:"location,omitempty"`
	URL             string            `json:"url,omitempty"`
	CoverImage      string            `json:"coverImage,omitempty"`
	CoverImageLocal string            `json:"coverImageLocal,omitempty"`
	Source          string            `json:"source"`
	CalendarSource  string            `json:"calendarSource,omitempty"`
	Tags            json.RawMessage   `json:"tags,omitempty"`
	Guests          json.RawMessage   `json:"guests,omitempty"`
	LumaData        json.RawMessage   `json:"lumaData,omitempty"`
	Metadata        EventMetadata     `json:"metadata"`
	TicketSales     *EventTicketSales `json:"ticketSales,omitempty"`
}

// EventTicketSales summarises transactions tagged with this event. Populated
// during `chb generate` after transactions are regenerated — see
// enrichEventsWithTicketSales. Tickets for a given event can be sold months
// before (or after) the event date, so the enrichment walks every month.
type EventTicketSales struct {
	TxCount      int                `json:"txCount"`
	RefundCount  int                `json:"refundCount,omitempty"`
	Gross        map[string]float64 `json:"gross"`                  // currency → sum of CREDIT amounts
	Net          map[string]float64 `json:"net"`                    // currency → gross + signed DEBIT/refunds
	FirstTx      string             `json:"firstTx,omitempty"`      // earliest tx date (YYYY-MM-DD)
	LastTx       string             `json:"lastTx,omitempty"`       // latest tx date (YYYY-MM-DD)
	Transactions []EventTicketTx    `json:"transactions,omitempty"` // raw refs, ordered by date
}

// EventTicketTx is a lightweight pointer to a transaction from EventTicketSales.
// Keeps the full tx out of events.json — consumers needing more can look it up
// in <YYYY>/<MM>/generated/transactions.json by ID.
type EventTicketTx struct {
	ID       string  `json:"id"`
	Provider string  `json:"provider"`
	Date     string  `json:"date"`
	Amount   float64 `json:"amount"`
	Currency string  `json:"currency"`
	Type     string  `json:"type"`
}

type EventMetadata struct {
	Host          *string  `json:"host,omitempty"`
	Attendance    *int     `json:"attendance,omitempty"`
	FridgeIncome  *float64 `json:"fridgeIncome,omitempty"`
	RentalIncome  *float64 `json:"rentalIncome,omitempty"`
	TicketsSold   *int     `json:"ticketsSold,omitempty"`
	TicketRevenue *float64 `json:"ticketRevenue,omitempty"`
	Note          *string  `json:"note,omitempty"`
}

type FullEventsFile struct {
	Month       string      `json:"month"`
	GeneratedAt string      `json:"generatedAt"`
	Events      []FullEvent `json:"events"`
}

// ── Per-run generate state ──────────────────────────────────────────────────

type newEventInfo struct {
	name           string
	startAt        string
	metadataSource string
}

type monthResult struct {
	yearMonth   string
	totalEvents int
	newEvents   []newEventInfo
}

// eventSyncRunCache is the per-`chb calendars sync` run cache for OG image
// metadata. It's used during the generate phase (image enrichment) even
// though the command is named "sync" — the cache lives as long as a single
// invocation of the calendars-sync command.
type eventSyncRunCache struct {
	dataDir string
	og      *eventOGCache
	dirty   bool
	debug   bool
}

type eventOGCache struct {
	Version   int                         `json:"version"`
	UpdatedAt string                      `json:"updatedAt"`
	Entries   map[string]eventOGCacheItem `json:"entries"`
}

type eventOGCacheItem struct {
	Title               *string `json:"title,omitempty"`
	Description         *string `json:"description,omitempty"`
	ImageURL            *string `json:"imageUrl,omitempty"`
	FinalURL            *string `json:"finalUrl,omitempty"`
	ContentType         *string `json:"contentType,omitempty"`
	HTMLTitle           *string `json:"htmlTitle,omitempty"`
	StatusCode          *int    `json:"statusCode,omitempty"`
	ErrorKind           *string `json:"errorKind,omitempty"`
	ErrorMessage        *string `json:"errorMessage,omitempty"`
	CloudflareChallenge bool    `json:"cloudflareChallenge,omitempty"`
	CheckedAt           string  `json:"checkedAt"`
}

type ogFetchTask struct {
	EventID string
	Name    string
	URL     string
	Domain  string
}

type ogFetchResult struct {
	URL    string
	Result og.FetchResult
}

const eventOGCacheVersion = 3

var (
	eventOGPositiveTTL = 30 * 24 * time.Hour
)

func newEventSyncRunCache(dataDir string, debug bool) *eventSyncRunCache {
	return &eventSyncRunCache{
		dataDir: dataDir,
		og:      loadEventOGCache(dataDir),
		debug:   debug,
	}
}

func (c *eventSyncRunCache) save() {
	if c == nil || !c.dirty {
		return
	}
	if err := saveEventOGCache(c.dataDir, c.og); err == nil {
		c.dirty = false
	}
}

func (c *eventSyncRunCache) getOGResult(eventURL string) og.FetchResult {
	if c == nil || c.og == nil {
		return og.FetchDetailed(eventURL)
	}
	now := time.Now().UTC()
	if entry, ok := c.og.Entries[eventURL]; ok {
		if !eventOGCacheEntryHasMeta(entry) {
			delete(c.og.Entries, eventURL)
			c.dirty = true
		} else {
			if checkedAt, err := time.Parse(time.RFC3339, entry.CheckedAt); err == nil {
				ttl := eventOGPositiveTTL
				if now.Sub(checkedAt) < ttl {
					return eventOGCacheEntryResult(eventURL, entry)
				}
			}
		}
	}

	result := c.fetchOGResult(eventURL)
	c.storeOGResult(eventURL, result)
	return result
}

func (c *eventSyncRunCache) getCachedOGResult(eventURL string) (og.FetchResult, bool) {
	if c == nil || c.og == nil {
		return og.FetchResult{}, false
	}
	now := time.Now().UTC()
	entry, ok := c.og.Entries[eventURL]
	if !ok {
		return og.FetchResult{}, false
	}
	if !eventOGCacheEntryHasMeta(entry) {
		delete(c.og.Entries, eventURL)
		c.dirty = true
		return og.FetchResult{}, false
	}
	checkedAt, err := time.Parse(time.RFC3339, entry.CheckedAt)
	if err != nil {
		return og.FetchResult{}, false
	}
	if now.Sub(checkedAt) >= eventOGPositiveTTL {
		return og.FetchResult{}, false
	}
	return eventOGCacheEntryResult(eventURL, entry), true
}

func (c *eventSyncRunCache) storeOGResult(eventURL string, result og.FetchResult) {
	if c == nil || c.og == nil {
		return
	}
	if !shouldCacheOGResult(result) {
		if _, ok := c.og.Entries[eventURL]; ok {
			delete(c.og.Entries, eventURL)
			c.og.Version = eventOGCacheVersion
			c.og.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
			c.dirty = true
		}
		return
	}
	now := time.Now().UTC()
	entry := eventOGCacheItem{CheckedAt: now.Format(time.RFC3339)}
	setEventOGCacheEntryResult(&entry, result)
	c.og.Entries[eventURL] = entry
	c.og.Version = eventOGCacheVersion
	c.og.UpdatedAt = now.Format(time.RFC3339)
	c.dirty = true
}

func eventOGCacheEntryHasMeta(entry eventOGCacheItem) bool {
	return entry.ImageURL != nil && *entry.ImageURL != ""
}

func shouldCacheOGResult(result og.FetchResult) bool {
	return strings.TrimSpace(result.ErrorKind) == "" && strings.TrimSpace(result.Meta.Image) != ""
}

func eventOGCacheEntryResult(eventURL string, entry eventOGCacheItem) og.FetchResult {
	result := og.FetchResult{URL: eventURL}
	if entry.Title != nil {
		result.Meta.Title = *entry.Title
	}
	if entry.Description != nil {
		result.Meta.Description = *entry.Description
	}
	if entry.ImageURL != nil {
		result.Meta.Image = *entry.ImageURL
	}
	if entry.FinalURL != nil {
		result.FinalURL = *entry.FinalURL
	}
	if entry.ContentType != nil {
		result.ContentType = *entry.ContentType
	}
	if entry.HTMLTitle != nil {
		result.HTMLTitle = *entry.HTMLTitle
	}
	if entry.StatusCode != nil {
		result.StatusCode = *entry.StatusCode
	}
	if entry.ErrorKind != nil {
		result.ErrorKind = *entry.ErrorKind
	}
	if entry.ErrorMessage != nil {
		result.ErrorMessage = *entry.ErrorMessage
	}
	result.CloudflareChallenge = entry.CloudflareChallenge
	if result.FinalURL == "" {
		result.FinalURL = eventURL
	}
	return result
}

func setEventOGCacheEntryResult(entry *eventOGCacheItem, result og.FetchResult) {
	if entry == nil {
		return
	}
	if result.Meta.Title != "" {
		title := result.Meta.Title
		entry.Title = &title
	}
	if result.Meta.Description != "" {
		desc := result.Meta.Description
		entry.Description = &desc
	}
	if result.Meta.Image != "" {
		image := result.Meta.Image
		entry.ImageURL = &image
	}
	if result.FinalURL != "" {
		finalURL := result.FinalURL
		entry.FinalURL = &finalURL
	}
	if result.ContentType != "" {
		contentType := result.ContentType
		entry.ContentType = &contentType
	}
	if result.HTMLTitle != "" {
		htmlTitle := result.HTMLTitle
		entry.HTMLTitle = &htmlTitle
	}
	if result.StatusCode != 0 {
		statusCode := result.StatusCode
		entry.StatusCode = &statusCode
	}
	if result.ErrorKind != "" {
		errorKind := result.ErrorKind
		entry.ErrorKind = &errorKind
	}
	if result.ErrorMessage != "" {
		errorMessage := result.ErrorMessage
		entry.ErrorMessage = &errorMessage
	}
	entry.CloudflareChallenge = result.CloudflareChallenge
}

func eventOGCachePath(dataDir string) string {
	return filepath.Join(dataDir, "latest", stewardsDirName, "cache", "event-og-images.json")
}

func loadEventOGCache(dataDir string) *eventOGCache {
	cache := &eventOGCache{
		Version: eventOGCacheVersion,
		Entries: map[string]eventOGCacheItem{},
	}
	data, err := os.ReadFile(eventOGCachePath(dataDir))
	if err != nil {
		return cache
	}
	if json.Unmarshal(data, cache) != nil || cache.Entries == nil {
		cache.Entries = map[string]eventOGCacheItem{}
	}
	return cache
}

func saveEventOGCache(dataDir string, cache *eventOGCache) error {
	if cache == nil {
		return nil
	}
	if cache.Entries == nil {
		cache.Entries = map[string]eventOGCacheItem{}
	}
	cache.Version = eventOGCacheVersion
	if cache.UpdatedAt == "" {
		cache.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	}
	path := eventOGCachePath(dataDir)
	data, err := json.MarshalIndent(cache, "", "  ")
	if err != nil {
		return err
	}
	return writeDataFile(path, data)
}

func (c *eventSyncRunCache) prefetchOGResults(label string, tasks []ogFetchTask, maxWorkers int) map[string]og.FetchResult {
	results := map[string]og.FetchResult{}
	if len(tasks) == 0 {
		return results
	}

	grouped := map[string][]ogFetchTask{}
	var domains []string
	for _, task := range tasks {
		if result, ok := c.getCachedOGResult(task.URL); ok {
			results[task.URL] = result
			continue
		}
		domain := task.Domain
		if domain == "" {
			domain = "<unknown>"
		}
		if _, ok := grouped[domain]; !ok {
			domains = append(domains, domain)
		}
		grouped[domain] = append(grouped[domain], task)
	}

	if len(grouped) == 0 {
		return results
	}

	sort.Strings(domains)
	workerCount := maxWorkers
	if len(domains) < workerCount {
		workerCount = len(domains)
	}
	if workerCount < 1 {
		workerCount = 1
	}
	pending := 0
	for _, domain := range domains {
		pending += len(grouped[domain])
	}
	domainCh := make(chan []ogFetchTask)
	resultCh := make(chan ogFetchResult, pending)

	var wg sync.WaitGroup
	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for domainTasks := range domainCh {
				for _, task := range domainTasks {
					resultCh <- ogFetchResult{URL: task.URL, Result: c.fetchOGResult(task.URL)}
				}
			}
		}()
	}

	for _, domain := range domains {
		domainCh <- grouped[domain]
	}
	close(domainCh)
	wg.Wait()
	close(resultCh)

	for res := range resultCh {
		c.storeOGResult(res.URL, res.Result)
		results[res.URL] = res.Result
	}

	return results
}

func describeOGImageIssue(result og.FetchResult) string {
	targetURL := strings.TrimSpace(result.FinalURL)
	if targetURL == "" {
		targetURL = strings.TrimSpace(result.URL)
	}
	logSuffix := ""
	if result.DebugLogPath != "" {
		logSuffix = fmt.Sprintf(" (see %s)", result.DebugLogPath)
	}
	switch {
	case result.ErrorKind != "":
		return fmt.Sprintf("failed to fetch metadata from %s: %s%s", targetURL, result.ErrorMessage, logSuffix)
	case result.CloudflareChallenge:
		return fmt.Sprintf("fetched %s but got a Cloudflare challenge page instead of event metadata%s", targetURL, logSuffix)
	case result.ContentType != "" && !strings.Contains(strings.ToLower(result.ContentType), "html"):
		return fmt.Sprintf("fetched %s but got non-HTML content (%s)%s", targetURL, result.ContentType, logSuffix)
	case result.Meta.Image == "":
		if result.HTMLTitle != "" {
			return fmt.Sprintf("fetched %s but found no og:image meta tag (HTML title: %q)%s", targetURL, result.HTMLTitle, logSuffix)
		}
		return fmt.Sprintf("fetched %s but found no og:image meta tag%s", targetURL, logSuffix)
	default:
		return fmt.Sprintf("no og:image for %s%s", targetURL, logSuffix)
	}
}

func (c *eventSyncRunCache) fetchOGResult(eventURL string) og.FetchResult {
	if c != nil && c.debug {
		return og.FetchDetailedWithOptions(eventURL, og.FetchOptions{Debug: true})
	}
	return og.FetchDetailed(eventURL)
}

func eventHostFromURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return strings.ToLower(u.Hostname())
}

// ── Generate entry point ────────────────────────────────────────────────────

// generateCalendarsForMonths takes the in-memory parsed room events fetched by
// CalendarsSync and produces every derived calendar artifact:
//
//   - stewards/calendars/public.ics per month
//   - stewards/events.json per month (with OG image enrichment)
//   - yearly events.json and events.csv aggregates
//   - latest/<tier>/events.md and rooms.md
//
// It returns the number of newly-seen events across all processed months.
func generateCalendarsForMonths(
	dataDir string,
	eventsByMonth map[string][]roomEvent,
	sortedMonths []string,
	force bool,
	runCache *eventSyncRunCache,
	diagnostics *calendarSyncDiagnostics,
) int {
	// Save public.ics per month (events with URLs only)
	for _, ym := range sortedMonths {
		parts := strings.SplitN(ym, "-", 2)
		year, month := parts[0], parts[1]

		var icsEvents []ical.Event
		for _, re := range eventsByMonth[ym] {
			icsEvents = append(icsEvents, re.event)
		}
		content := ical.WrapICS(icsEvents, "-//Commons Hub Brussels//Public Calendar Events//EN")
		writeTiersSame(dataDir, year, month, filepath.Join("calendars", "public.ics"), []byte(content))
	}

	// Process each month (og:image scraping, events.json generation)
	newEventCount := 0
	for _, ym := range sortedMonths {
		parts := strings.SplitN(ym, "-", 2)
		year, month := parts[0], parts[1]

		r, err := processMonthFromRooms(dataDir, year, month, eventsByMonth[ym], force, runCache, diagnostics)
		if err != nil {
			diagnostics.Error("generate month failed", "%s-%s: %v", year, month, err)
			continue
		}
		if r != nil {
			newEventCount += len(r.newEvents)
		}
	}

	// Generate yearly aggregates
	years := map[string]bool{}
	for _, ym := range sortedMonths {
		parts := strings.SplitN(ym, "-", 2)
		years[parts[0]] = true
	}
	for year := range years {
		generateYearlyEvents(dataDir, year)
		generateYearlyCSV(dataDir, year)
	}

	// Generate the latest/ aggregates. events.json and events.md are both
	// upcoming-event projections of the same per-month data, so they MUST be
	// regenerated together — otherwise a `chb calendars sync` refreshes
	// latest/events.md but leaves latest/events.json stale (showing whatever was
	// upcoming the last time `chb generate` ran). Neither carries ticket-sales
	// enrichment, so generating events.json here is equivalent to `chb generate`.
	generateLatestEventsGo(dataDir)
	generateMarkdownFiles(dataDir)

	return newEventCount
}

// ── Per-month processing ────────────────────────────────────────────────────

func processMonthFromRooms(dataDir, year, month string, roomEvents []roomEvent, force bool, runCache *eventSyncRunCache, diagnostics *calendarSyncDiagnostics) (*monthResult, error) {
	monthPath := filepath.Join(dataDir, year, month)
	label := fmt.Sprintf("%s-%s", year, month)

	// Load existing event IDs to detect new ones
	existingIDs := map[string]bool{}
	existingMetadata := map[string]EventMetadata{}
	existingEvents := map[string]FullEvent{}
	existingPath := filepath.Join(monthPath, stewardsDirName, "events.json")
	if data, err := os.ReadFile(existingPath); err == nil {
		var ef FullEventsFile
		if json.Unmarshal(data, &ef) == nil {
			for _, e := range ef.Events {
				existingIDs[e.ID] = true
				existingMetadata[e.ID] = e.Metadata
				existingEvents[e.ID] = e
			}
		}
	}

	// Check if we can skip (same event count, not forced, and existing records are already enriched)
	if !force && len(existingIDs) == len(roomEvents) && len(existingIDs) > 0 && !existingEventsNeedRefresh(existingEvents) {
		fmt.Printf("  %s: %s, unchanged\n", label, Pluralize(len(roomEvents), "public event", ""))
		return nil, nil
	}

	needsOGFetch := 0
	needsCoverSync := 0
	var ogTasks []ogFetchTask
	for _, re := range roomEvents {
		eventURL := re.url
		if eventURL == "" {
			continue
		}
		eventID := re.event.UID
		existing := existingEvents[eventID]
		if existing.CoverImage == "" || eventNeedsOGRefresh(existing) {
			needsOGFetch++
			ogTasks = append(ogTasks, ogFetchTask{
				EventID: eventID,
				Name:    re.event.Summary,
				URL:     eventURL,
				Domain:  eventHostFromURL(eventURL),
			})
		}
		if existing.CoverImage != "" && existing.CoverImageLocal == "" {
			needsCoverSync++
		}
	}
	ogResults := map[string]og.FetchResult{}
	if len(ogTasks) > 0 {
		ogResults = runCache.prefetchOGResults(label, ogTasks, 4)
	}

	processedIDs := map[string]bool{}
	var newEvents []newEventInfo
	var fullEvents []FullEvent
	processed := 0

	for _, re := range roomEvents {
		icsEv := re.event
		eventID := icsEv.UID
		name := icsEv.Summary
		eventURL := re.url
		location := icsEv.Location

		// If location is a URL, use default address instead
		if location != "" && (strings.HasPrefix(location, "http://") || strings.HasPrefix(location, "https://")) {
			location = "Commons Hub Brussels, Rue de la Madeleine 51, 1000 Bruxelles, Belgium"
		}

		// Skip events without a URL (these are regular bookings, not public events)
		if eventURL == "" {
			continue
		}
		processed++

		startAt := formatEventTimeBrussels(icsEv.Start)
		endAt := ""
		if !icsEv.End.IsZero() {
			endAt = formatEventTimeBrussels(icsEv.End)
		}

		// Enrich from cached/full OG metadata
		var coverImage, coverImageLocal string
		description := icsEv.Description
		// Preserve existing cover image if already synced
		if existing, ok := existingEvents[eventID]; ok {
			coverImage = existing.CoverImage
			coverImageLocal = existing.CoverImageLocal
			if description == "" {
				description = existing.Description
			}
		}
		ogResult, ok := ogResults[eventURL]
		if !ok {
			ogResult = runCache.getOGResult(eventURL)
		}
		meta := ogResult.Meta
		if coverImage == "" && meta.Image != "" {
			coverImage = meta.Image
		}
		if coverImage == "" {
			diagnostics.Warn("missing og:image", "%s %s: %s", label, eventID, describeOGImageIssue(ogResult))
		}
		description = chooseEventDescription(description, meta.Description)
		name = chooseEventTitle(name, meta.Title)

		if processedIDs[eventID] {
			continue
		}
		processedIDs[eventID] = true

		// Preserve existing metadata
		metadata := existingMetadata[eventID]

		// Default location if not set
		if location == "" {
			location = "Commons Hub Brussels, Rue de la Madeleine 51, 1000 Bruxelles, Belgium"
		}

		fullEvents = append(fullEvents, FullEvent{
			ID:              eventID,
			Name:            name,
			Description:     description,
			StartAt:         startAt,
			EndAt:           endAt,
			AllDay:          icsEv.AllDay,
			Location:        location,
			URL:             eventURL,
			CoverImage:      coverImage,
			CoverImageLocal: coverImageLocal,
			Source:          "calendar",
			CalendarSource:  re.roomSlug,
			Metadata:        metadata,
		})
	}

	// Dedup events sharing URL + start + end (e.g. a manually-added Google
	// Calendar entry alongside the same event imported from Luma). Keep the
	// record with a cover image and the longest description.
	fullEvents = dedupeFullEvents(fullEvents)

	runEventProcessors(dataDir, year, month, fullEvents)

	// Track new events from dedup survivors so we don't announce a duplicate
	// that was discarded.
	for _, e := range fullEvents {
		if !existingIDs[e.ID] {
			newEvents = append(newEvents, newEventInfo{e.Name, e.StartAt, e.CalendarSource})
		}
	}

	// Sort by start date
	sort.Slice(fullEvents, func(i, j int) bool {
		return fullEvents[i].StartAt < fullEvents[j].StartAt
	})

	// Write events.json
	ef := FullEventsFile{
		Month:       fmt.Sprintf("%s-%s", year, month),
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		Events:      fullEvents,
	}
	writeTiers(dataDir, year, month, "events.json", tierJSON(ef, eventsFileForAudience))
	fmt.Printf("  %s: %s, %s, %s pending, %d new, wrote %d\n",
		label, Pluralize(len(roomEvents), "public event", ""), Pluralize(needsOGFetch, "page fetch", "page fetches"), Pluralize(needsCoverSync, "cover", ""), len(newEvents), len(fullEvents))

	return &monthResult{
		yearMonth:   fmt.Sprintf("%s-%s", year, month),
		totalEvents: len(fullEvents),
		newEvents:   newEvents,
	}, nil
}

func existingEventsNeedRefresh(existingEvents map[string]FullEvent) bool {
	type dupKey struct{ url, start, end string }
	seen := map[dupKey]bool{}
	for _, existing := range existingEvents {
		if eventNeedsOGRefresh(existing) || !isAllowedPublicEventURL(existing.URL) {
			return true
		}
		k := dupKey{existing.URL, existing.StartAt, existing.EndAt}
		if seen[k] {
			// Duplicate event sharing URL + start + end already on disk —
			// trigger a refresh so dedupeFullEvents can collapse it.
			return true
		}
		seen[k] = true
	}
	return false
}

func eventNeedsOGRefresh(existing FullEvent) bool {
	return existing.CoverImage == "" || looksLikeThinEventDescription(existing.Description)
}

func chooseEventTitle(icsTitle, ogTitle string) string {
	if strings.TrimSpace(icsTitle) != "" {
		return icsTitle
	}
	return strings.TrimSpace(ogTitle)
}

// dedupeFullEvents collapses events that describe the same thing — for
// instance, the same Luma event imported via its public ICS feed and also
// added manually to a Google Calendar. Two records match when they share a
// URL and start on the same day: the room booking behind a Luma event
// routinely starts earlier (setup) or ends later (teardown) than the event
// itself, so exact times are not required. Records without a URL only match
// on identical times. The "best" record wins: prefer one with a cover image,
// then the longer description; ties go to the first.
func dedupeFullEvents(events []FullEvent) []FullEvent {
	type key struct{ url, start, end string }
	idxByKey := map[key]int{}
	out := make([]FullEvent, 0, len(events))
	for _, e := range events {
		k := key{e.URL, e.StartAt, e.EndAt}
		if e.URL != "" && len(e.StartAt) >= 10 {
			k = key{e.URL, e.StartAt[:10], ""}
		}
		if idx, ok := idxByKey[k]; ok {
			// The richer record wins, but the merged event keeps the public
			// calendar it came from: a Luma event that is also in a room
			// calendar is still one of our public events.
			kept, other := out[idx], e
			if isRicherEvent(e, out[idx]) {
				kept, other = e, out[idx]
			}
			if kept.CalendarSource != other.CalendarSource && !calendarIsPublic(kept.CalendarSource) && calendarIsPublic(other.CalendarSource) {
				kept.CalendarSource = other.CalendarSource
			}
			out[idx] = kept
			continue
		}
		idxByKey[k] = len(out)
		out = append(out, e)
	}
	return out
}

func isRicherEvent(candidate, current FullEvent) bool {
	candHasCover := candidate.CoverImage != "" || candidate.CoverImageLocal != ""
	currHasCover := current.CoverImage != "" || current.CoverImageLocal != ""
	if candHasCover != currHasCover {
		return candHasCover
	}
	return len(candidate.Description) > len(current.Description)
}

func chooseEventDescription(icsDescription, ogDescription string) string {
	icsDescription = strings.TrimSpace(icsDescription)
	ogDescription = strings.TrimSpace(ogDescription)
	if ogDescription == "" {
		return icsDescription
	}
	if icsDescription == "" || looksLikeThinEventDescription(icsDescription) {
		return ogDescription
	}
	return icsDescription
}

func looksLikeThinEventDescription(desc string) bool {
	desc = strings.TrimSpace(strings.ToLower(desc))
	if desc == "" {
		return true
	}
	return strings.HasPrefix(desc, "get up-to-date information at:")
}

// ── Yearly aggregates + CSV ─────────────────────────────────────────────────

func generateYearlyEvents(dataDir, year string) {
	yearPath := filepath.Join(dataDir, year)
	if _, err := os.Stat(yearPath); os.IsNotExist(err) {
		return
	}

	monthDirs, _ := os.ReadDir(yearPath)
	var allEvents []FullEvent

	for _, d := range monthDirs {
		if !d.IsDir() || len(d.Name()) != 2 {
			continue
		}
		eventsPath := filepath.Join(yearPath, d.Name(), stewardsDirName, "events.json")
		data, err := os.ReadFile(eventsPath)
		if err != nil {
			continue
		}
		var ef FullEventsFile
		if json.Unmarshal(data, &ef) == nil {
			allEvents = append(allEvents, ef.Events...)
		}
	}

	sort.Slice(allEvents, func(i, j int) bool {
		return allEvents[i].StartAt < allEvents[j].StartAt
	})

	ef := FullEventsFile{
		Month:       year,
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		Events:      allEvents,
	}
	writeTiers(dataDir, year, "", "events.json", tierJSON(ef, eventsFileForAudience))
}

func generateYearlyCSV(dataDir, year string) {
	yearPath := filepath.Join(dataDir, year)
	eventsPath := filepath.Join(yearPath, stewardsDirName, "events.json")
	data, err := os.ReadFile(eventsPath)
	if err != nil {
		return
	}

	var ef FullEventsFile
	if json.Unmarshal(data, &ef) != nil {
		return
	}

	headers := "Event ID,Calendar Source,Date,Time,Event Name,Host,Attendance,Tickets Sold,Ticket Revenue (EUR),Fridge Income (EUR),Rental Income (EUR),Location,URL,Note"
	var rows []string
	for _, e := range ef.Events {
		t := parseEventTimeBrussels(e.StartAt)
		dateStr := t.Format("02/01/2006")
		timeStr := t.Format("15:04")

		host := ""
		attendance := ""
		ticketsSold := ""
		ticketRevenue := ""
		fridgeIncome := ""
		rentalIncome := ""
		note := ""
		if e.Metadata.Host != nil {
			host = *e.Metadata.Host
		}
		if e.Metadata.Attendance != nil {
			attendance = fmt.Sprintf("%d", *e.Metadata.Attendance)
		}
		if e.Metadata.TicketsSold != nil {
			ticketsSold = fmt.Sprintf("%d", *e.Metadata.TicketsSold)
		}
		if e.Metadata.TicketRevenue != nil {
			ticketRevenue = fmt.Sprintf("%.2f", *e.Metadata.TicketRevenue)
		}
		if e.Metadata.FridgeIncome != nil {
			fridgeIncome = fmt.Sprintf("%.2f", *e.Metadata.FridgeIncome)
		}
		if e.Metadata.RentalIncome != nil {
			rentalIncome = fmt.Sprintf("%.2f", *e.Metadata.RentalIncome)
		}
		if e.Metadata.Note != nil {
			note = *e.Metadata.Note
		}

		rows = append(rows, strings.Join([]string{
			csvEscape(e.ID),
			csvEscape(e.CalendarSource),
			csvEscape(dateStr),
			csvEscape(timeStr),
			csvEscape(e.Name),
			csvEscape(host),
			csvEscape(attendance),
			csvEscape(ticketsSold),
			csvEscape(ticketRevenue),
			csvEscape(fridgeIncome),
			csvEscape(rentalIncome),
			csvEscape(e.Location),
			csvEscape(e.URL),
			csvEscape(note),
		}, ","))
	}

	csvContent := headers + "\n" + strings.Join(rows, "\n") + "\n"
	payload := tierPayload{
		Stewards: []byte(csvContent),
		Members:  []byte(csvContent),
		Public:   []byte(eventsCSVForAudience(csvContent, AudiencePublic)),
		Legacy:   []byte(csvContent),
	}
	writeTiers(dataDir, year, "", "events.csv", payload)
	// latest/events.csv is the current year's sheet (year files no longer
	// mirror to latest/ on their own).
	if year == time.Now().In(BrusselsTZ()).Format("2006") {
		writeTiers(dataDir, "latest", "", "events.csv", payload)
	}
}

func csvEscape(s string) string {
	if strings.ContainsAny(s, ",\"\n") {
		return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
	}
	return s
}

// ── Markdown summaries ──────────────────────────────────────────────────────

func generateMarkdownFiles(dataDir string) {
	generateEventsMd(dataDir)
	generateRoomsMd(dataDir)
}

func loadUpcomingFullEvents(dataDir string) []FullEvent {
	now := time.Now().In(BrusselsTZ())
	var events []FullEvent

	if _, err := os.Stat(dataDir); os.IsNotExist(err) {
		return events
	}

	yearDirs, _ := os.ReadDir(dataDir)
	for _, yd := range yearDirs {
		if !yd.IsDir() || len(yd.Name()) != 4 {
			continue
		}
		yearPath := filepath.Join(dataDir, yd.Name())
		monthDirs, _ := os.ReadDir(yearPath)
		for _, md := range monthDirs {
			if !md.IsDir() || len(md.Name()) != 2 {
				continue
			}
			eventsPath := filepath.Join(yearPath, md.Name(), stewardsDirName, "events.json")
			data, err := os.ReadFile(eventsPath)
			if err != nil {
				continue
			}
			var ef FullEventsFile
			if json.Unmarshal(data, &ef) != nil {
				continue
			}
			for _, e := range ef.Events {
				t := parseEventTimeBrussels(e.StartAt)
				if t.After(now) || t.Equal(now) {
					events = append(events, e)
				}
			}
		}
	}

	events = dedupeFullEvents(events)
	sort.Slice(events, func(i, j int) bool {
		return events[i].StartAt < events[j].StartAt
	})
	return events
}

func generateEventsMd(dataDir string) {
	events := loadUpcomingFullEvents(dataDir)
	baseURL := "https://commonshub.brussels"

	var eventsMarkdown string
	if len(events) == 0 {
		eventsMarkdown = fmt.Sprintf("No upcoming events found. Check our [website](%s) for the latest updates.", baseURL)
	} else {
		var parts []string
		for _, e := range events {
			t := parseEventTimeBrussels(e.StartAt)

			lines := []string{fmt.Sprintf("### %s", e.Name), ""}
			lines = append(lines, fmt.Sprintf("- **Date**: %s", FormatDateLong(t)))

			if !e.AllDay {
				startTime := FormatTimeBrussels(t)
				if e.EndAt != "" {
					endT := parseEventTimeBrussels(e.EndAt)
					if !endT.IsZero() {
						lines = append(lines, fmt.Sprintf("- **Time**: %s - %s (Brussels time)", startTime, FormatTimeBrussels(endT)))
					} else {
						lines = append(lines, fmt.Sprintf("- **Time**: %s (Brussels time)", startTime))
					}
				} else {
					lines = append(lines, fmt.Sprintf("- **Time**: %s (Brussels time)", startTime))
				}
			}

			if e.Location != "" && !strings.Contains(strings.ToLower(e.Location), "commons hub") {
				lines = append(lines, fmt.Sprintf("- **Location**: %s", e.Location))
			} else {
				lines = append(lines, "- **Location**: Commons Hub Brussels, Rue de la Madeleine 51, 1000 Brussels")
			}

			if e.URL != "" {
				lines = append(lines, fmt.Sprintf("- **Link**: [Event page](%s)", e.URL))
			}

			desc := TruncateDescription(e.Description, 200)
			if desc != "" {
				lines = append(lines, "", desc)
			}

			parts = append(parts, strings.Join(lines, "\n"))
		}
		eventsMarkdown = strings.Join(parts, "\n\n---\n\n")
	}

	icsLine := ""

	content := fmt.Sprintf(`# Upcoming Events at Commons Hub Brussels

> Events and community gatherings at Commons Hub Brussels, Rue de la Madeleine 51, 1000 Brussels.

This file is automatically generated. Last updated: %s

%s## Upcoming Events

%s

---

## Host Your Own Event

Want to host an event at Commons Hub Brussels? [Contact us](%s/contact) or [book a room](%s/rooms).
`, time.Now().UTC().Format(time.RFC3339), icsLine, eventsMarkdown, baseURL, baseURL)

	writeTiersSame(dataDir, "latest", "", "events.md", []byte(content))
}

func formatEventTimeBrussels(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.In(BrusselsTZ()).Format(time.RFC3339)
}

func parseEventTimeBrussels(value string) time.Time {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}
	}
	if t, err := time.Parse(time.RFC3339, value); err == nil {
		return t.In(BrusselsTZ())
	}
	if t, err := time.Parse(time.RFC3339Nano, value); err == nil {
		return t.In(BrusselsTZ())
	}
	if t, err := time.Parse("2006-01-02T15:04:05.000Z", value); err == nil {
		return t.In(BrusselsTZ())
	}
	if t, err := time.ParseInLocation("2006-01-02T15:04:05", value, BrusselsTZ()); err == nil {
		return t.In(BrusselsTZ())
	}
	return time.Time{}
}

// Token fine print, verbatim from the website's src/lib/token-terms.ts
// (commonshub/commonshub.brussels). Paying with tokens is not the euro
// service (VAT): it must appear wherever chb publishes a token price.
const (
	tokenTermsRooms     = "Rooms booked with tokens: only when capacity is idle, subject to community activities, without cleaning or stewarding."
	tokenTermsCoworking = "Contributor coworking (with tokens): use an available desk when capacity is idle; no guaranteed desk, no advance reservation, subject to community activities."
)

func generateRoomsMd(dataDir string) {
	rooms, err := LoadRooms()
	if err != nil || len(rooms) == 0 {
		return
	}

	baseURL := "https://commonshub.brussels"

	var parts []string
	for _, room := range rooms {
		lines := []string{
			fmt.Sprintf("### %s", room.Name),
			"",
			room.Description,
			"",
			fmt.Sprintf("- **Capacity**: Up to %d people", room.Capacity),
		}

		if room.PricePerHour > 0 {
			lines = append(lines, fmt.Sprintf("- **Price**: %.0f EUR/hour + VAT", room.PricePerHour))
			if room.TokensPerHour != float64(int(room.TokensPerHour)) {
				lines = append(lines, fmt.Sprintf("- **Token price**: %.1f CHT/hour", room.TokensPerHour))
			} else {
				lines = append(lines, fmt.Sprintf("- **Token price**: %.0f CHT/hour", room.TokensPerHour))
			}
			lines = append(lines, "  - "+tokenTermsRooms)
		}

		if room.MembershipReq {
			lines = append(lines, "- **Access**: Members only")
		}

		if len(room.Features) > 0 {
			lines = append(lines, fmt.Sprintf("- **Features**: %s", strings.Join(room.Features, ", ")))
		}

		if len(room.IdealFor) > 0 {
			lines = append(lines, fmt.Sprintf("- **Ideal for**: %s", strings.Join(room.IdealFor, ", ")))
		}

		lines = append(lines, fmt.Sprintf("- **Details**: [%s](%s/rooms/%s)", room.Name, baseURL, room.Slug))

		if room.Calendar != "" || room.GoogleCalendarID != nil {
			lines = append(lines, fmt.Sprintf("- **Calendar (ICS)**: [%s.ics](%s/rooms/%s.ics)", room.Slug, baseURL, room.Slug))
		}

		parts = append(parts, strings.Join(lines, "\n"))
	}

	roomsMarkdown := strings.Join(parts, "\n\n---\n\n")

	content := fmt.Sprintf(`# Rooms at Commons Hub Brussels

> Versatile spaces for events, workshops, meetings, and community gatherings at Rue de la Madeleine 51, 1000 Brussels.

This file is automatically generated. Last updated: %s

## Available Spaces

%s

---

## Booking

Rooms can be booked by visiting the individual room pages above and filling out the booking form. Members can also pay with Commons Hub Tokens (CHT).

### Paying with tokens

Paying with tokens is not the euro service:

- %s
- %s

For questions about bookings, contact us at hello@commonshub.brussels or visit [commonshub.brussels/contact](%s/contact).
`, time.Now().UTC().Format(time.RFC3339), roomsMarkdown, tokenTermsRooms, tokenTermsCoworking, baseURL)

	writeTiersSame(dataDir, "latest", "", "rooms.md", []byte(content))
}
