# Mobilizon

`chb mobilizon` publishes our public Luma events to a Mobilizon group, so they
reach the fediverse without anyone posting them twice. Registration stays on
Luma: every Mobilizon event links to it (`joinOptions: EXTERNAL`).

Mobilizon is a target, like Odoo and Nostr: pull its state, plan the changes
offline, preview, then push.

```
chb calendars sync          # our events, from the Luma calendar feed
chb mobilizon pull          # the group's events → providers/mobilizon/events.json
chb mobilizon generate      # the plan → providers/mobilizon/pending/events.json
chb mobilizon push --dry-run
chb mobilizon push          # asks before writing; --yes when unattended
```

`chb generate` refreshes the plan too, once `chb mobilizon pull` has run.

## Hourly

The prod cron line runs `chb pull && chb images sync && chb generate && chb odoo sync --local --yes`.
With `MOBILIZON_EMAIL` and `MOBILIZON_PASSWORD` set, `chb pull` pulls the
group (a failure there warns and lets the other providers go on) and
`chb generate` refreshes the plan. Nothing is pushed until the line has a
push step:

```
chb pull && chb images sync && chb generate \
  && { chb mobilizon push --yes || true; } \
  && chb odoo sync --local --yes
```

`chb mobilizon push --yes` is safe to add before the credentials are set:
without them it prints "skipped" and exits 0. With them it applies the plan
and gives up after 5 minutes on a slow or hung instance. The `|| true` keeps
a Mobilizon failure from stopping the Odoo sync; the error stays in the cron
log. A broader `chb push --yes` would push Mobilizon too, but also Odoo
journals and Nostr: that is a separate decision.

Before setting the credentials on the host (`chb setup`), do a first run by
hand: `chb mobilizon push --draft`, check the drafts in Mobilizon, then
`chb mobilizon push`.

## Configuration

In `settings/config.env` or the environment. `chb setup` lists
`MOBILIZON_EMAIL`, `MOBILIZON_PASSWORD` and `LUMA_API_KEY` and saves them
there; the others are set by hand.

| Variable | |
| --- | --- |
| `MOBILIZON_EMAIL`, `MOBILIZON_PASSWORD` | an account that is an admin of the group; needed for push |
| `MOBILIZON_URL` | default `https://mobilizon.be` |
| `MOBILIZON_GROUP` | default `commonshub_bxl` |
| `MOBILIZON_CALENDARS` | the calendars to publish, comma-separated slugs. Default: every calendar with `"visibility": "public"` in `calendars.json` |
| `LUMA_API_KEY` | optional: full descriptions, visibility and tags from the Luma API |

## Which events

Only events from a public calendar: in the default `calendars.json` that is
the Luma calendar. Room calendars (Google) also hold events with a Luma link,
hosted by others; they are listed under "Skipped" and never published. An
event that is in both keeps the public calendar as its source.

With `LUMA_API_KEY`, `chb mobilizon pull` also reads our upcoming events from
the Luma API into `providers/mobilizon/luma.json`. An event Luma marks
members-only or private is skipped, and cancelled if we had published it.
For non-public events the file keeps only the URL and the visibility.

## What gets planned

Only upcoming events from the Luma calendar. An event is identified by its
Luma URL, which is also the registration link on Mobilizon.

| Situation | Plan |
| --- | --- |
| Not published yet | `create` |
| Published, changed on Luma since | `update` |
| Published, edited on Mobilizon by hand (title, time, or cancelled) | `update`: Luma is the source, its version is restored |
| Published, deleted on Mobilizon | `create` again |
| Published, no longer public (calendar or Luma visibility) | `cancel` |
| On Mobilizon already with the same Luma link (e.g. posted by hand) | `update`, and from then on we own it |
| On Mobilizon at the same time with a matching title but no Luma link | skipped: posted by hand, left alone |
| Published, gone from Luma, still in the future | `cancel` (status CANCELLED, not deleted) |

A cancellation needs the event's month in the local data, so a narrow
`calendars sync` can't cancel everything outside it.

An event counts as deleted on Mobilizon when it is missing from the pulled
list. Drafts are only listed to a logged-in pull, so a draft missing from an
anonymous pull is not concluded deleted. An empty list is taken as a bad
pull, never as "everything was deleted". To stop us restoring an event, take
it off Luma (or off the public calendar).

`providers/mobilizon/published.json` remembers what we pushed: the Mobilizon
ID, a hash of the content and the uploaded cover. Delete an entry to have the
event created again.

## Drafts

`chb mobilizon push --draft` creates new events as drafts, to check them in
the Mobilizon interface first. The next push without `--draft` publishes them.

## Mapping

| Mobilizon | From the event |
| --- | --- |
| `title` | name |
| `description` | the Luma API's Markdown as HTML when we have it (raw HTML escaped), else the feed's text as HTML paragraphs; then the Luma link. Feed descriptions are cut short, so the link then says the full text is on Luma |
| `beginsOn` / `endsOn` | start / end, in UTC. All-day events end on their last day and hide their times (`showStartTime`/`showEndTime` false) |
| `physicalAddress` | the hub's address and map pin when the location is the hub; otherwise place, street, postcode, city and country from the location text |
| `picture` | the cover image, uploaded again only when it changes |
| `externalParticipationUrl` | the Luma URL |
| `tags` | the event's tags (from the Luma API when we have it), when it has any |
| `category` | from words in the tags, then the title (workshop → `LEARNING`, concert → `MUSIC`, …; see `mobilizonCategories`). `MEETING` when nothing matches |
