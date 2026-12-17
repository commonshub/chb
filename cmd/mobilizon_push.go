package cmd

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"strings"
	"time"

	"github.com/CommonsHub/chb/providers/mobilizon"
)

// MobilizonPush applies providers/mobilizon/pending/events.json. It is the
// only command that writes to Mobilizon.
func MobilizonPush(args []string) error {
	if HasFlag(args, "--help", "-h", "help") {
		printMobilizonHelp()
		return nil
	}
	dryRun, draft, assumeYes := HasFlag(args, "--dry-run"), HasFlag(args, "--draft"), HasFlag(args, "--yes", "-y")
	if !assumeYes || dryRun {
		_, err := runMobilizonPush(DataDir(), dryRun, draft, assumeYes, false)
		return err
	}
	// --yes is the unattended form, as in the hourly cron line. A host
	// without the credentials (a mirror, or prod before they are set) skips,
	// so the line can sit in the cron before anyone configures Mobilizon;
	// and a slow or hung instance cannot hold up the steps after it.
	if !loadMobilizonConfig().configured() {
		fmt.Println("  Mobilizon push skipped: MOBILIZON_EMAIL and MOBILIZON_PASSWORD are not set (chb setup).")
		return nil
	}
	return runWithTimeout("Mobilizon push", mobilizonPushTimeout, func() error {
		_, err := runMobilizonPush(DataDir(), false, draft, true, false)
		return err
	})
}

// loadMobilizonPushPlan reads the plan and adds a publish step for drafts
// waiting to go live (unless draft mode).
func loadMobilizonPushPlan(dataDir string, draft bool) (*MobilizonPendingFile, *MobilizonPublishedFile, []MobilizonAction, error) {
	var pending MobilizonPendingFile
	if err := mobilizon.ReadJSON(mobilizon.PendingPath(dataDir), &pending); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil, nil, fmt.Errorf("nothing planned yet. Run `chb mobilizon pull` and `chb mobilizon generate` first")
		}
		return nil, nil, nil, err
	}
	published, err := loadMobilizonPublished(dataDir)
	if err != nil {
		return nil, nil, nil, err
	}
	actions := pending.Actions
	if !draft {
		actions = append(actions, mobilizonDraftsToPublish(published, actions)...)
	}
	return &pending, published, actions, nil
}

// runMobilizonPush applies the plan and returns a one-line summary. quiet,
// inside `chb push`, drops the per-event status lines: that step has its own,
// and failures go to its diagnostics.
func runMobilizonPush(dataDir string, dryRun, draft, assumeYes, quiet bool) (string, error) {
	p, published, actions, err := loadMobilizonPushPlan(dataDir, draft)
	if err != nil {
		return "", err
	}
	pending := *p

	printMobilizonPlan(&pending, actions, draft)
	if len(actions) == 0 {
		return "nothing to push", nil
	}
	if dryRun {
		fmt.Printf("\n  %s↪ Re-run without --dry-run to apply.%s\n\n", Fmt.Dim, Fmt.Reset)
		return Pluralize(len(actions), "change", "") + " planned (dry run)", nil
	}
	if !assumeYes {
		if !isInteractiveTTY() {
			fmt.Printf("\n  %sRefusing to write without --yes on a non-interactive shell.%s\n\n", Fmt.Yellow, Fmt.Reset)
			return "not applied (needs --yes)", nil
		}
		fmt.Printf("\n  %sApply %s on %s @%s?%s [y/N] ", Fmt.Bold, Pluralize(len(actions), "change", ""), pending.Instance, pending.Group, Fmt.Reset)
		resp, _ := bufio.NewReader(os.Stdin).ReadString('\n')
		if r := strings.TrimSpace(strings.ToLower(resp)); r != "y" && r != "yes" {
			fmt.Println("  Aborted.")
			return "aborted", nil
		}
	}

	cfg := loadMobilizonConfig()
	if err := cfg.requireCredentials(); err != nil {
		return "", err
	}
	if pending.Instance != "" && strings.TrimRight(cfg.URL, "/") != pending.Instance {
		return "", fmt.Errorf("the plan is for %s but MOBILIZON_URL is %s. Pull and generate again", pending.Instance, cfg.URL)
	}
	client := mobilizon.NewClient(cfg.URL)
	if err := client.Login(cfg.Email, cfg.Password); err != nil {
		return "", err
	}
	actorID, err := client.LoggedPersonID()
	if err != nil {
		return "", err
	}

	fmt.Println()
	failed := 0
	for _, a := range actions {
		var sl *StatusLine
		if quiet {
			Progress(fmt.Sprintf("%s %s", a.Action, a.Title))
		} else {
			sl = NewStatusLine(fmt.Sprintf("%s %s", a.Action, a.Title))
		}
		pub, err := applyMobilizonAction(client, a, published.Events[a.Key], actorID, pending.GroupID, draft, sl)
		if err != nil {
			failed++
			if quiet {
				Warnf("Mobilizon: %s %q: %v", a.Action, a.Title, err)
			}
			sl.Final(StepMark(err, nil), "error: "+err.Error())
			continue
		}
		published.Events[a.Key] = pub
		if err := mobilizon.WriteJSON(mobilizon.PublishedPath(dataDir), published); err != nil {
			sl.Final(StepMark(err, nil), "error: "+err.Error())
			return "", err
		}
		sl.Final(StepMark(nil, nil), strings.TrimRight(cfg.URL, "/")+"/events/"+pub.UUID)
	}

	// Refresh the mirror and the plan, so the next push starts from what
	// Mobilizon now holds. Failed actions stay in the plan.
	if _, err := pullMobilizonGroup(client, cfg.Group); err != nil {
		Warnf("could not refresh the Mobilizon mirror: %v", err)
	} else if next, err := generateMobilizonPending(dataDir, time.Now()); err != nil {
		Warnf("could not refresh the Mobilizon plan: %v", err)
	} else {
		fmt.Printf("\n  Mobilizon: %s\n", summarizeMobilizonPending(next))
	}
	applied := Pluralize(len(actions)-failed, "change", "") + " applied"
	if failed > 0 {
		return applied, fmt.Errorf("%s failed", Pluralize(failed, "change", ""))
	}
	return applied, nil
}

// mobilizonDraftsToPublish adds a publish step for events we created as
// drafts and have no other change for.
func mobilizonDraftsToPublish(published *MobilizonPublishedFile, planned []MobilizonAction) []MobilizonAction {
	inPlan := map[string]bool{}
	for _, a := range planned {
		inPlan[a.Key] = true
	}
	var out []MobilizonAction
	for key, pub := range published.Events {
		if !pub.Draft || pub.Cancelled || inPlan[key] {
			continue
		}
		out = append(out, MobilizonAction{
			Action: "publish", Key: key, EventID: pub.EventID, MobilizonID: pub.MobilizonID, UUID: pub.UUID,
			Title: pub.Title, BeginsOn: pub.BeginsOn, Reason: "draft",
		})
	}
	return out
}

func printMobilizonPlan(p *MobilizonPendingFile, actions []MobilizonAction, draft bool) {
	f := Fmt
	fmt.Printf("\n  %sMobilizon @%s%s  %s\n", f.Bold, p.Group, f.Reset, p.Instance)
	if len(actions) == 0 {
		fmt.Printf("  Nothing to push.\n")
	}
	if len(actions) > 0 {
		fmt.Printf("\n  %s%-8s %-17s %-50s %s%s\n", f.Dim, "ACTION", "WHEN", "TITLE", "NOTE", f.Reset)
		for _, a := range actions {
			action := a.Action
			if action == "create" && draft {
				action = "draft"
			}
			fmt.Printf("  %-8s %-17s %-50s %s%s%s\n", action, formatMobilizonWhen(a.BeginsOn), clip(a.Title, 50), f.Dim, a.Reason, f.Reset)
		}
	}
	if len(p.Skipped) > 0 {
		fmt.Printf("\n  %sSkipped%s\n", f.Dim, f.Reset)
		for _, s := range p.Skipped {
			fmt.Printf("  %s%-17s %-50s %s%s\n", f.Dim, formatMobilizonWhen(s.BeginsOn), clip(s.Title, 50), s.Reason, f.Reset)
		}
	}
}

func formatMobilizonWhen(value string) string {
	t, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return value
	}
	return t.In(BrusselsTZ()).Format("Mon 02 Jan 15:04")
}

func clip(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n-1]) + "…"
}

func applyMobilizonAction(client *mobilizon.Client, a MobilizonAction, pub MobilizonPublished, actorID, groupID string, draft bool, sl *StatusLine) (MobilizonPublished, error) {
	switch a.Action {
	case "cancel":
		// Every update resends the picture: one without it removes the cover.
		_, err := client.UpdateEvent(a.MobilizonID, mobilizon.EventInput{Status: "CANCELLED", PictureMediaUUID: pub.PictureUUID})
		pub.Cancelled = true
		return pub, err
	case "publish":
		published := false
		_, err := client.UpdateEvent(a.MobilizonID, mobilizon.EventInput{Draft: &published, PictureMediaUUID: pub.PictureUUID})
		pub.Draft = false
		return pub, err
	}

	in := mobilizon.EventInput{
		Title:                    a.Title,
		Description:              a.Description,
		BeginsOn:                 a.BeginsOn,
		EndsOn:                   a.EndsOn,
		Address:                  a.Address,
		ExternalParticipationURL: a.Key,
		Tags:                     a.Tags,
		Status:                   "CONFIRMED",
		Category:                 a.Category,
		Timezone:                 "Europe/Brussels",
		AllDay:                   a.AllDay,
		OrganizerActorID:         actorID,
		AttributedToID:           groupID,
	}
	if a.Action == "create" || !draft {
		// Creating: draft or not as asked. Updating: publish unless --draft,
		// which leaves the draft state as it is.
		d := draft
		in.Draft = &d
	}

	pictureUUID := pub.PictureUUID
	if a.Action == "create" {
		// A new event gets its own upload: the media of an event that was
		// deleted on Mobilizon may be gone with it.
		pictureUUID = ""
	}
	if a.CoverImage != "" && (a.CoverImage != pub.CoverImage || pictureUUID == "") {
		sl.SetSubtask("uploading cover")
		if id, err := uploadMobilizonCover(client, actorID, a.CoverImage, a.Title); err != nil {
			Warnf("%s: cover not uploaded: %v", a.Title, err)
		} else {
			pictureUUID = id
		}
	}
	in.PictureMediaUUID = pictureUUID

	var ev *mobilizon.Event
	var err error
	if a.Action == "create" {
		sl.SetSubtask("creating")
		ev, err = client.CreateEvent(in)
	} else {
		sl.SetSubtask("updating")
		ev, err = client.UpdateEvent(a.MobilizonID, in)
	}
	if err != nil {
		return pub, err
	}
	return MobilizonPublished{
		EventID:     a.EventID,
		MobilizonID: ev.ID,
		UUID:        ev.UUID,
		Title:       a.Title,
		BeginsOn:    a.BeginsOn,
		EndsOn:      a.EndsOn,
		Hash:        a.Hash,
		CoverImage:  a.CoverImage,
		PictureUUID: pictureUUID,
		Draft:       ev.Draft,
	}, nil
}

// coverHTTP fetches cover images. Bounded, so a slow image host can't stall
// an unattended push.
var coverHTTP = &http.Client{Timeout: 60 * time.Second}

func uploadMobilizonCover(client *mobilizon.Client, actorID, imageURL, title string) (string, error) {
	resp, err := coverHTTP.Get(imageURL)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("HTTP %d fetching %s", resp.StatusCode, imageURL)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 10<<20))
	if err != nil {
		return "", err
	}
	ext := ".jpg"
	switch ct := resp.Header.Get("Content-Type"); {
	case strings.Contains(ct, "png"):
		ext = ".png"
	case strings.Contains(ct, "webp"):
		ext = ".webp"
	case strings.Contains(ct, "avif"):
		ext = ".avif"
	}
	name := strings.TrimSuffix(path.Base(strings.SplitN(imageURL, "?", 2)[0]), path.Ext(imageURL)) + ext
	return client.UploadMedia(actorID, name, title, data)
}

// mobilizonPushReady says whether `chb push` has Mobilizon work to look at:
// credentials are set and a plan exists.
func mobilizonPushReady(dataDir string) bool {
	if !loadMobilizonConfig().configured() {
		return false
	}
	_, err := os.Stat(mobilizon.PendingPath(dataDir))
	return err == nil
}

// mobilizonPushPreview is the Mobilizon line of `chb push`'s confirmation:
// the target and how many changes the push would make.
func mobilizonPushPreview() (string, int) {
	dataDir := DataDir()
	if !mobilizonPushReady(dataDir) {
		return "", 0
	}
	pending, _, actions, err := loadMobilizonPushPlan(dataDir, false)
	if err != nil {
		return "", 0
	}
	return fmt.Sprintf("%s @%s", pending.Instance, pending.Group), len(actions)
}

// pushMobilizonTarget is the Mobilizon step of `chb push` (and so of
// `chb sync`): it applies the plan `chb generate` refreshed.
func pushMobilizonTarget(args []string, dryRun, verbose bool) error {
	dataDir := DataDir()
	if !mobilizonPushReady(dataDir) {
		return nil
	}
	diag := BeginStepDiagnostics("Mobilizon")
	sl := NewStatusLine("Mobilizon")
	SetActiveStatusLine(sl)
	var summary string
	push := func() error {
		return runWithTimeout("Mobilizon push", mobilizonPushTimeout, func() error {
			var err error
			// The confirmation of `chb push` covered these changes.
			summary, err = runMobilizonPush(dataDir, dryRun, HasFlag(args, "--draft"), true, true)
			return err
		})
	}
	var err error
	if verbose {
		err = push()
	} else {
		restore := silenceStdout()
		err = push()
		restore()
	}
	SetActiveStatusLine(nil)
	if err != nil {
		diag.Errors = append(diag.Errors, err.Error())
	}
	EndStepDiagnostics()
	if summary == "" && err != nil {
		summary = "error: " + truncErr(err)
	}
	sl.Final(StepMark(err, diag), summary)
	return err
}
