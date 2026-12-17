package cmd

import (
	"fmt"
	"os"
	"time"
)

// Mobilizon is a target: `pull` mirrors the group's events, `generate` plans
// what our public Luma events need on Mobilizon, `push` applies that plan.
// See docs/mobilizon.md.

const (
	defaultMobilizonURL   = "https://mobilizon.be"
	defaultMobilizonGroup = "commonshub_bxl"
)

type mobilizonConfig struct {
	URL      string
	Group    string
	Email    string
	Password string
}

func loadMobilizonConfig() mobilizonConfig {
	cfg := mobilizonConfig{
		URL:      os.Getenv("MOBILIZON_URL"),
		Group:    os.Getenv("MOBILIZON_GROUP"),
		Email:    os.Getenv("MOBILIZON_EMAIL"),
		Password: os.Getenv("MOBILIZON_PASSWORD"),
	}
	if cfg.URL == "" {
		cfg.URL = defaultMobilizonURL
	}
	if cfg.Group == "" {
		cfg.Group = defaultMobilizonGroup
	}
	return cfg
}

// configured: `chb pull`, `chb push` and `chb mobilizon push --yes` only
// touch Mobilizon on a host with the group's credentials.
func (c mobilizonConfig) configured() bool {
	return c.Email != "" && c.Password != ""
}

// mobilizonProviderPull is the Mobilizon row of `chb pull`. Mobilizon being
// down is not a reason to stop the other providers: it warns and goes on.
func mobilizonProviderPull(args []string) (string, error) {
	if !loadMobilizonConfig().configured() {
		return "skipped (MOBILIZON_EMAIL not set)", nil
	}
	summary, err := pullMobilizon(DataDir(), Progress)
	if err != nil {
		Warnf("Mobilizon pull: %v", err)
		return "error: " + truncErr(err), nil
	}
	return summary, nil
}

// mobilizonPushTimeout bounds the Mobilizon step of `chb push`: cover
// uploads for a first run of many events take longer than the usual step.
const mobilizonPushTimeout = 5 * time.Minute

func (c mobilizonConfig) requireCredentials() error {
	if c.Email == "" || c.Password == "" {
		return fmt.Errorf("MOBILIZON_EMAIL and MOBILIZON_PASSWORD are not set.\n\n" +
			"Set them with `chb setup` (or in the environment) for an account that is an\n" +
			"admin of the group, then re-run.")
	}
	return nil
}

// Mobilizon dispatches `chb mobilizon <verb>`.
func Mobilizon(args []string) error {
	if len(args) == 0 || HasFlag(args[:1], "--help", "-h", "help") {
		printMobilizonHelp()
		return nil
	}
	switch args[0] {
	case "pull":
		return MobilizonPull(args[1:])
	case "generate":
		return MobilizonGenerate(args[1:])
	case "pending":
		return MobilizonPush(append([]string{"--dry-run"}, args[1:]...))
	case "push":
		return MobilizonPush(args[1:])
	default:
		return fmt.Errorf("unknown subcommand %q\n\nExample:\n  chb mobilizon pull\n  chb mobilizon push --dry-run\n\n(run with --help for all options)", args[0])
	}
}

func printMobilizonHelp() {
	f := Fmt
	fmt.Printf(`
%schb mobilizon%s — Publish our public Luma events to a Mobilizon group

%sUSAGE%s
  %schb mobilizon pull%s              Mirror the group's events
  %schb mobilizon generate%s          Plan creates, updates and cancellations (offline)
  %schb mobilizon pending%s           Show the plan (same as push --dry-run)
  %schb mobilizon push%s [options]    Apply the plan

%sPUSH OPTIONS%s
  %s--dry-run%s           Show what would change, write nothing
  %s--draft%s             Create new events as drafts, to review them in Mobilizon first
  %s--yes, -y%s           Don't ask for confirmation
  %s--help, -h%s          Show this help

%sCONFIGURATION%s (settings/config.env or environment)
  MOBILIZON_EMAIL, MOBILIZON_PASSWORD   an admin of the group (chb setup); with
                                         them set, chb pull pulls the group too
  MOBILIZON_URL                          default %s
  MOBILIZON_GROUP                        default %s
  MOBILIZON_CALENDARS                    calendars to publish (comma-separated
                                         slugs); default: every public calendar
  LUMA_API_KEY                           full descriptions and visibility from Luma

%sEXAMPLES%s
  %schb calendars sync && chb mobilizon pull && chb mobilizon generate%s
  %schb mobilizon push --draft%s        first run: review the drafts in Mobilizon
  %schb mobilizon push --yes%s          unattended (the hourly cron): skips without
                                     credentials, gives up after 5 minutes
`,
		f.Bold, f.Reset,
		f.Bold, f.Reset,
		f.Cyan, f.Reset, f.Cyan, f.Reset, f.Cyan, f.Reset, f.Cyan, f.Reset,
		f.Bold, f.Reset,
		f.Yellow, f.Reset, f.Yellow, f.Reset, f.Yellow, f.Reset, f.Yellow, f.Reset,
		f.Bold, f.Reset,
		defaultMobilizonURL, defaultMobilizonGroup,
		f.Bold, f.Reset,
		f.Cyan, f.Reset, f.Cyan, f.Reset, f.Cyan, f.Reset,
	)
}
