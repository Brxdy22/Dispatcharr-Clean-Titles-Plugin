<img src="logo.png" alt="" width="96">

# Clean Titles

A plugin for [Dispatcharr](https://github.com/Dispatcharr/Dispatcharr).

Renames VOD movies and series to their official titles, looked up by each title's TMDB ID. Removes provider prefixes and tags like `EN - ... (US)`. It can also replace the providers' many categories with the streaming services you select, such as Netflix, Disney+ or Tubi, in your order of priority.

Tested on Dispatcharr 0.34.1. Needs 0.34 or later: older versions don't show the settings sections or the streaming service list.

## Install

Copy this repository's files into `/data/plugins/clean_titles` in your Dispatcharr data folder, then enable **Clean Titles** on the Plugins page.

Or download the `clean_titles-<version>.zip` from Releases and import it on the Plugins page. Use that zip rather than GitHub's source zip, because Dispatcharr names the plugin after the zip's top folder.

## Use

1. Add a free [TMDB](https://www.themoviedb.org/settings/api) API key in the plugin settings.
2. **Rename Run** starts as a dry run, so check the results before turning dry run off. It first finds TMDB IDs for titles that have none, then renames, in one run. **Find TMDB IDs: Sample** shows the matches for 200 such titles first, without saving anything.
3. **Run All** runs every job once, on all accounts, for titles not done yet: IDs, the language filter, images, renames and duplicate tags, tidying titles with no ID, unify, streaming categories, then lists provider categories the category map doesn't know. If **Remove titles in other languages** is on, it deletes those titles, the same as after a VOD scan. **Preview All** runs the same chain as a dry run and changes nothing.
4. Original names are kept, so **Revert All Renames** puts everything back.
5. Pick your services in **Select Streaming Services to Use + Priority**, then run **Apply Streaming Categories**. **Revert Streaming Categories** puts titles back in their provider categories.
6. Titles only for rent or sale go to their own category, **Rent/Buy** by default.
7. To remove titles in other languages, run **Preview Language Filter**, turn on **Remove titles in other languages**, then press **Remove**. It deletes titles, because Dispatcharr can't hide them, and runs again after each VOD scan. Later scans skip the removed streams, so they don't come back. With English as the Title language, titles the provider itself labels English are always kept, whatever TMDB says: an `EN - ` or `EN| ` before the name, or an English audio tag such as `(ENG - ITA)` or `(ENG DUB)` (English subtitles alone don't count). Turning it off and refreshing the account brings them back with new IDs.

## Settings

Settings are grouped in four sections.

**Titles**
- **TMDB API key**: the short API Key or the long API Read Access Token both work.
- **Dry run**: on, the plugin only looks titles up and reports what it would rename. Off, it renames.
- **Name format**: Title or Title (Year). Dispatcharr shows the year separately, so plain Title is usually best.
- **Title language**: the language TMDB gives titles in.
- **Clean titles with no TMDB ID**: after each VOD scan, joins these titles to a matching title that has an ID, looks them up on TMDB by exact name and year, or removes the provider prefix. A joined or cleaned title keeps its ID through later scans while the provider keeps its name.

**Streaming categories**
- **Streaming region**: the country whose streaming services count. After changing it, Save and press Reload Plugin to refresh the service list.
- **Select Streaming Services to Use + Priority**: these become your VOD categories, replacing the providers' own, most important first. A title on several services goes to the first one here, paid or free. Kids titles go to a service's Kids category. Leave it empty to stop sorting. Starz, AMC+ and MGM+ are last resorts: they only win when none of the others streams the title, even for their own originals.
- **Titles on no selected service go to**: titles on none of your services (or not on TMDB). Empty: Uncategorized.
- **Movies in theaters go to**: movies on none of your services that TMDB lists as now playing in cinemas in your region. Empty: off.
- **Titles only for rent or sale go to**: titles with no subscription or free service at all. Empty: off.

**Language filter**
- **Remove titles in other languages**: after each VOD scan, deletes titles whose original and spoken languages on TMDB don't include the Title language. Titles TMDB has no language for are kept, and so are titles the provider labels English. Turning it off and refreshing the account brings them back.
- **Keep anime in other languages**: keeps Japanese animation, anything on Crunchyroll and anything in a provider's anime category, because TMDB can't see dubs.

**Advanced** (collapsed)
- **Drag and search in the service list**: see [Drag and search](#drag-and-search).
- **Max TMDB lookups per second**: TMDB allows about 40-50. 20 renames about 30,000 titles in under half an hour.

## Actions

Listed in the order they appear. Every job runs in the background, honors Dry run (except Preview All, which forces it on), and can be followed with **Status** and ended with **Stop Run**.

| Action | What it does |
| --- | --- |
| **Run All** | Every job once, on all accounts, for titles not done yet: find IDs, language filter, fix images, rename and tag duplicates, tidy no-ID titles (if on), unify series, streaming categories, and a report of unmapped provider categories (`unmapped_categories.txt`). Waits up to 5 minutes for running VOD scans first. Report: `run_all_report.txt`. Asks first. |
| **Preview All** | The Run All chain as a dry run. IDs it finds aren't saved, so the rename count leaves out titles that would get an ID first. |
| **Status** / **Stop Run** | Progress of the current run or the last result / stop after the title in progress. |
| **Rename Run** | Finds TMDB IDs for titles with none, then renames every title not renamed yet. Also runs after each M3U refresh of an account with VOD scanning on. |
| **Apply Streaming Categories** | Moves titles into your services' categories. Only the category changes, never the streams. Also runs after each VOD scan. |
| **Fix Images** | Gives titles whose poster server isn't answering (or with no poster) the TMDB poster. Also runs after each refresh. |
| **Tag Duplicates** | Titles that exist twice get a short provider tag, e.g. `Movie Title [NF]`. 4K is left out of the tag unless both `4K-D+` and `D+` exist. Runs at the end of every real Rename Run. |
| **Unify Series** | Folds copies of the same show from different providers into one show with every provider behind it. New episodes and providers join automatically. Asks first. |
| **Find TMDB IDs** | Only the ID step of Rename Run: saves an ID when exactly one TMDB title has that name (and year). Searches are cached. |
| **Find TMDB IDs: Sample** | Searches 200 random no-ID titles and writes every match to `id_sample.txt`. Saves nothing. |
| **Preview Language Filter** | Lists what the language filter would remove in `language_report.txt`. Deletes nothing. |
| **Remove Other Languages** | Deletes what the preview lists, now. Needs the filter on. Refuses if more than 40% of the movies or series would go. Asks first. |
| **Re-check Renamed Titles** | The next Rename Run looks up already renamed titles again, e.g. after changing the name format or language. |
| **Revert Unify** / **Revert Streaming Categories** / **Revert All Renames** | Undo unify, categories, or every rename. To keep categories reverted, also empty the service list. Each asks first. |

Reports are saved in the plugin's data folder.

## Notes

- Titles without a TMDB ID are never renamed by name, because that would create duplicates on the next VOD refresh. Instead Rename Run searches TMDB for them and saves the ID when exactly one title has that name (and year). Searches are cached, so later runs need almost no lookups.
- After an M3U refresh of an account with VOD scanning on, the plugin waits for that account's VOD scan, then runs the jobs for it. Refreshes of several accounts at once share one run: the shared steps run once, after the last scan. Only one run happens at a time; a refresh that arrives during a run is handled as soon as that run ends. A newly added account also gets a report of its unmapped provider categories after its first scan.
- A VOD scan finds titles without a provider ID by their provider name only, so on its own it would make a new copy, with a new ID, of every title renamed or given an ID here. The plugin tells the scan which title each known stream already belongs to, so IDs (and players' watch progress) stay the same across scans. Each scan first loads the newest plugin code in the worker that runs it. Worker processes started before 2.3.2 was installed don't do that yet: restart Dispatcharr's Celery worker (or the container) once after updating from an older version.

## Drag and search

Dispatcharr's multi-select can't be sorted or searched, so this plugin adds both to **Select Streaming Services to Use + Priority**: drag a service to change its priority, and type to search the list.

It does this by adding a small script to Dispatcharr's web page as the page is sent, on every page while the plugin is enabled. No files are changed. Turn off **Drag and search in the service list** to remove it, then refresh the page. Without it, priority is the order you pick services.

Dispatcharr needs a restart after installing for this to reach every page load.

## More by Brxdy22

- [M3U Failover](https://github.com/Brxdy22/Dispatcharr-M3U-Failover): Proxy that gives an M3U account several provider URLs and fails over between them. Docker image: [brxdy22/m3u-failover](https://hub.docker.com/r/brxdy22/m3u-failover).
- [Failover Manager](https://github.com/Brxdy22/Dispatcharr-Failover-Manager-Plugin): Retries a failed VOD stream on the next provider account that carries the title.
- [Gluetun AutoSwitch](https://github.com/Brxdy22/Dispatcharr-Gluetun-AutoSwitch-Plugin): Moves Gluetun to another VPN exit when streams slow down, VOD is refused or speed tests fail.
- [Teamarr Assistant](https://github.com/Brxdy22/Dispatcharr-Teamarr-Assistant-Plugin): Tags regional sports networks with their teams and starts Teamarr generations when new streams appear.

## Release notes

See [Releases](https://github.com/Brxdy22/Dispatcharr-Clean-Titles-Plugin/releases/latest).

## Credits

<img src="tmdb-logo.svg" alt="TMDB" width="56">

This product uses the [TMDB](https://www.themoviedb.org) API but is not endorsed or certified by TMDB.

This plugin is not affiliated with or endorsed by IMDb.

The TMDB logo belongs to TMDB and is not covered by this repository's MIT licence.

## Licence

MIT
