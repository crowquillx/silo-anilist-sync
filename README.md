# Silo AniList Sync

Syncs anime watch progress and movie ratings from Silo to AniList, and imports mapped AniList watch history and movie ratings into Silo.

Part of [Crowquillx Silo Plugins](https://github.com/crowquillx/crowquillx-silo-plugins#install). Supports Linux amd64, Linux arm64 and macOS arm64. Requires a Silo server from September 24, 2026 or later; per-profile settings need one from October 12, 2026 or later, and mapping Shoko VFS episodes with **AniList with Silo watched check** needs one from November 6, 2026 or later.

## Install

1. Add the [Crowquillx catalog](https://github.com/crowquillx/crowquillx-silo-plugins#install) in **Administration → Plugins → Catalog** and install **AniList Sync**.
2. In each Silo profile you want to sync, open **Settings → Watch Providers → AniList → Connect**. Follow the activation link, approve access on AniList, and return to Silo.
3. Choose that connection's sync options. Besides Silo's own import and export switches, each profile can turn on **Send manually marked watched items** and **Only update anime already on my AniList list**.

The plugin's **Global Configuration** has the same two switches for every profile. With **Only update anime already on AniList** on, add titles to Plan to Watch before watching.

For players that report completed playback at position zero, use **AniList with Silo watched check** instead. Connect it with an [AniList access token](https://anilist.co/api/v2/oauth/authorize?client_id=49797&response_type=token), a Silo server URL reachable from the plugin, a Silo API key of the account that owns the profile, and that profile's `id` from `GET /api/v2/profiles`. Only Silo administrators can create API keys. Disconnect the ordinary AniList connection for that profile after connecting the replacement.

## What syncs

- **Watch progress.** Finished episodes and movies advance AniList progress, never lower it. Silo's own watched threshold decides when a play is finished. A finished play that could not be sent, for example while AniList was down, is tried again after 10 seconds and then up to every 2 minutes, and Silo's hourly sync sends it if the plugin was stopped meanwhile. Two cases are not covered. A play that finished while the plugin was not running reaches it later as an ordinary watched mark, which is sent only with **Send manually marked watched items** on. And a play waiting to be sent belongs to the AniList account it was watched under, so a different account connected later does not get it. The plugin does not learn that you disconnect, connect a different account or mark the item unwatched in Silo, so a waiting play can still reach the account it was watched under for up to an hour after Silo last sent it. Watching a planned, paused or dropped anime moves it to Watching, and the last episode completes it. Finishing a rewatch completes it and counts the rewatch.
- **Movie ratings.** Ratings sync both ways for movies, converted between Silo's 1 to 10 and AniList's 100-point scores. Series ratings and dropped shows are not synced, because one Silo series usually spans several AniList entries.
- **History imports.** AniList progress is mapped back to TVDB episodes and TMDB movies through animap, and to TVDB, TMDB or IMDb episodes and movies through AniBridge where animap has no answer. After the first sync, imports read only entries changed since the last one.

## Mapping data

The plugin maps between AniList and Silo's TVDB, TMDB and IMDb IDs with these sources, in this order:

1. **[animap](https://github.com/cplieger/animap)**, a weekly, validated mapping of AniDB episodes to AniList entries, TVDB episodes with their TVDB episode IDs, and TMDB movies. It answers TVDB episodes, TMDB movies and AniDB episodes. It has no TMDB TV or IMDb IDs.
2. **[AniBridge](https://github.com/anibridge/anibridge-mappings)**, which also answers TMDB TV shows and IMDb IDs.
3. **[Anime-Lists](https://github.com/Anime-Lists/anime-lists)**, with **[ARM](https://github.com/BeeeQueue/arm-server)** for its AniDB to AniList link.

animap answers first wherever it can. When it places an episode, that placement is used even where another source differs; when it says an episode lands nowhere on TVDB, nothing is imported for it. Where it has no row, no parts for an AniList entry (it leaves an entry that may be one of several AniDB anime without parts), or only a placement carried over from Anime-Lists' defaults, the next source answers. Imports keep AniBridge's TMDB and IMDb IDs on the episodes animap places, so a Silo item with only those IDs still matches. animap lists a film AniDB splits into parts as several episodes; the plugin counts a film's AniList entry as one episode, watched with its last part.

The plugin checks animap at start-up and then once a day. It first asks which release is the latest and downloads nothing when that is the copy it holds. A new release is checked against its `.sha256` file and the format's rules, saved as the last good copy in `plugin-state/dev.crowquillx.anilist-sync` in Silo's plugin cache directory, and read from there at the next start. A failed check keeps the copy held, and the mappings use the other sources until animap first loads. A play none of them maps is not given up on in that time: Silo sends it again at its next syncs, up to five times. The plugin's **Global Configuration** can turn animap off or point it at a mirror that serves `animap.json` and `animap.json.sha256`.

AniBridge and Anime-Lists are saved in the same directory and checked at start-up and then once a day, which downloads nothing when they have not changed. A start reads all the saved copies, so syncing works soon after it, also while the hosts are down. The first requests wait up to two seconds for the hosts to say whether the copies are current, and for a changed file to download. A play that the copies do not map is not given up on before a check made within the last minute, in the same call and after the other plays are sent. If that check fails, Silo keeps the play and sends it again at its next syncs, up to five times. An import with anything to read waits for the same check. If it fails, or animap has never loaded, the entries that can be placed are imported, and the next import reads all of them again. A failed check is repeated after two minutes, then after longer waits of up to an hour. A copy last checked more than a week ago waits for its check before it is used at all. Until AniBridge has loaded once, syncs that need it wait and are tried again.

## Shoko VFS libraries

A library built by the [ShokoAnime VFS](https://github.com/crowquillx/silo-shoko-plugin) plugin follows your Shoko groups: each series in a group is one season, numbered in Shoko's order, so its season and episode numbers often differ from TVDB's and TMDB's. Silo can still give those shows TVDB, TMDB and IMDb IDs, and the plain **AniList** connection maps episodes by those IDs and the season and episode number. For a Shoko VFS show that means the wrong AniList entry or progress whenever Shoko's group order differs from TVDB's or TMDB's.

Use **AniList with Silo watched check** for profiles that watch a Shoko VFS library. With the Silo access it keeps, the plugin reads each episode's file names from Silo. Silo shows file names only to an administrator's primary profile, so for any other profile the plugin reads them as the API key account's primary profile. If Silo refuses that too, the sync fails with an error that asks for an administrator's API key, rather than mapping VFS episodes by TVDB. Every VFS link name carries its AniDB anime as `[AniDB Anime=<id>]` after its place in the VFS, such as `S03E05`, and a regular season's episode numbers are that anime's AniDB numbers. The plugin takes the place from the link name, not from Silo, so a VFS show still maps correctly when an admin or its library gives it another episode order in Silo:

- **Exports** of a VFS episode map by its AniDB anime and episode through animap, which gives the episode's place in the AniList entry, then AniBridge, then ARM for a regular episode neither covers. Specials in `Season 00` map as AniDB specials. Credits, trailers, parodies and other extras have no AniDB episode and are not sent. A VFS episode is never mapped by its show's TVDB, TMDB or IMDb ID, so one with no AniDB mapping is rejected.
- **Imports** first read the profile's catalog to find its VFS shows: the first and last episode's files of each season name its AniDB anime and show whether Silo numbers the show like its links. A show Silo numbers another way is read episode by episode. That list is kept for 6 hours and read again in the background; it is saved beside the animap copy, so it survives Silo stopping the plugin between syncs. Until the first reading finishes, the import asks Silo to try again in a minute. Once Silo refuses a request because of the API key's request limit, the reading keeps to 10 requests a second, half the default limit, so a large catalog takes a while: at the default limit, 2,000 series take about 13 minutes, or 35 minutes when most are VFS shows. On a Silo server from December 5, 2026 or later the plugin instead reads Silo's administrator list of episodes, which has the file paths of 200 episodes in one request, and 2,000 series take less than a minute when Silo answers quickly. It reads as before when the API key may not use that list, when a library is turned off in Silo, and for the shows the list cannot answer for the profile, such as those with 4K-only episodes or several episodes in one file. AniList progress that maps to a VFS show by TVDB, TMDB or IMDb is dropped. Progress is instead imported through the AniDB episodes animap, or else AniBridge, gives the AniList entry, naming each VFS episode by its own TVDB, TMDB or IMDb episode ID, so Silo marks that episode or nothing. An episode of a VFS anime that Silo shows no IDs for, or that is not in Silo yet, is named by the TVDB episode ID animap gives its AniDB episode, which the ShokoAnime VFS plugin gives the episode when Shoko links it the same way. Other VFS episodes without their own IDs are not imported, and the sync's warnings count entries left with no episode to mark.

AniList tokens last about a year. When AniList rejects a token, Silo keeps the profile's plays and its Watch Providers page says to reconnect AniList.

## AniList Sync page

Administrators find **AniList Sync** in the admin menu. It shows:

- each connected AniList account, with token expiry, what was last sent and imported, and anything that needs a reconnect,
- AniList entries no mapping covers, so their history was not imported,
- recent exports AniList rejected or that will be retried, with the reason,
- the age of the mapping data, when the plugin last checked for newer files, failed downloads and data unchecked for over a week, with animap's release and when it was built,
- AniList's request limit and recent throttling.

**Rescan all accounts on their next sync** reads every account's whole list once, for example after mappings improved. The **Full import rescan** setting does the same when turned on.

Silo does not tell plugins which profile a connection belongs to, so the page lists AniList accounts, not profiles.

## Build

Requires Go 1.26 or newer.

```sh
make test
make build
```

The binary is `plugin`.

## Acknowledgments

- [AniList](https://anilist.co/) for list tracking and its API.
- [animap](https://github.com/cplieger/animap), [AniBridge](https://github.com/anibridge/anibridge-mappings), [Anime-Lists](https://github.com/Anime-Lists/anime-lists) and [ARM](https://github.com/BeeeQueue/arm-server) for anime mappings. animap's data is made available under the [Open Database License 1.0](https://opendatacommons.org/licenses/odbl/1-0/) and its contents under the [Database Contents License 1.0](https://opendatacommons.org/licenses/dbcl/1-0/); it contains information from [AniDB](https://anidb.net), [anime-offline-database](https://github.com/cedya77/anime-offline-database), Anime-Lists, [AniList](https://anilist.co), [TheTVDB](https://thetvdb.com) and TMDB. This product uses the TMDB API but is not endorsed or certified by TMDB. The plugin downloads animap at run time and does not redistribute it.
- [AniList Connect Bridge](https://github.com/crowquillx/anilist-connect-bridge) for account activation.
- [Silo plugin SDK](https://github.com/Silo-Server/silo-plugin-sdk) for Silo integration.

[MIT license](LICENSE).
