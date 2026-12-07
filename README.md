# Silo AniList Sync

Syncs anime watch progress and movie ratings from Silo to AniList, and imports mapped AniList watch history and movie ratings into Silo.

Part of [Crowquillx Silo Plugins](https://github.com/crowquillx/crowquillx-silo-plugins#install). Supports Linux amd64, Linux arm64 and macOS arm64. Requires a Silo server from September 24, 2026 or later; per-profile settings need one from October 12, 2026 or later.

## Install

1. Add the [Crowquillx catalog](https://github.com/crowquillx/crowquillx-silo-plugins#install) in **Administration → Plugins → Catalog** and install **AniList Sync**.
2. In each Silo profile you want to sync, open **Settings → Watch Providers → AniList → Connect**. Follow the activation link, approve access on AniList, and return to Silo.
3. Choose that connection's sync options. Besides Silo's own import and export switches, each profile can turn on **Send manually marked watched items** and **Only update anime already on my AniList list**.

The plugin's **Global Configuration** has the same two switches for every profile. With **Only update anime already on AniList** on, add titles to Plan to Watch before watching.

For players that report completed playback at position zero, use **AniList with Silo watched check** instead. Connect it with an [AniList access token](https://anilist.co/api/v2/oauth/authorize?client_id=49797&response_type=token), a Silo server URL reachable from the plugin, a Silo API key of the account that owns the profile, and that profile's `id` from `GET /api/v2/profiles`. Only Silo administrators can create API keys. Disconnect the ordinary AniList connection for that profile after connecting the replacement.

## What syncs

- **Watch progress.** Finished episodes and movies advance AniList progress, never lower it. Silo's own watched threshold decides when a play is finished. A finished play that could not be sent, for example while AniList was down, is sent with Silo's next sync. Two cases are not covered. A play that finished while the plugin was not running reaches it later as an ordinary watched mark, which is sent only with **Send manually marked watched items** on. And a play waiting to be sent belongs to the AniList account it was watched under, so connecting a different account drops it. Watching a planned, paused or dropped anime moves it to Watching, and the last episode completes it. Finishing a rewatch completes it and counts the rewatch.
- **Movie ratings.** Ratings sync both ways for movies, converted between Silo's 1 to 10 and AniList's 100-point scores. Series ratings and dropped shows are not synced, because one Silo series usually spans several AniList entries.
- **History imports.** AniList progress is mapped back to TVDB, TMDB or IMDb episodes and movies through AniBridge. After the first sync, imports read only entries changed since the last one.

## Shoko VFS libraries

A library built by the [ShokoAnime VFS](https://github.com/crowquillx/silo-shoko-plugin) plugin follows your Shoko groups: each series in a group is one season, numbered in Shoko's order, so its season and episode numbers often differ from TVDB's and TMDB's. Silo can still give those shows TVDB, TMDB and IMDb IDs, and the plain **AniList** connection maps episodes by those IDs and the season and episode number. For a Shoko VFS show that means the wrong AniList entry or progress whenever Shoko's group order differs from TVDB's or TMDB's.

Use **AniList with Silo watched check** for profiles that watch a Shoko VFS library. With the Silo access it keeps, the plugin reads each episode's file names from Silo. Silo shows file names only to an administrator's primary profile, so for any other profile the plugin reads them as the API key account's primary profile. If Silo refuses that too, the sync fails with an error that asks for an administrator's API key, rather than mapping VFS episodes by TVDB. Every VFS link name carries its AniDB anime as `[AniDB Anime=<id>]`, and a regular season's episode numbers are that anime's AniDB numbers:

- **Exports** of a VFS episode map by its AniDB anime and episode through AniBridge, or ARM for a regular episode AniBridge does not cover. Specials in `Season 00` map as AniDB specials. Credits, trailers, parodies and other extras have no AniDB episode and are not sent. A VFS episode is never mapped by its show's TVDB, TMDB or IMDb ID, so one with no AniDB mapping is rejected.
- **Imports** first read the profile's catalog to find its VFS shows: one episode's files per season name its AniDB anime. That list is kept for 6 hours and read again in the background. Until the first reading finishes, the import asks Silo to try again in a minute, and a large catalog can take a few minutes. AniList progress that maps to a VFS show by TVDB, TMDB or IMDb is dropped. Progress is instead imported through the AniDB anime, naming each VFS episode by its own TVDB, TMDB or IMDb episode ID, so Silo marks that episode or nothing. VFS episodes without their own IDs are not imported, and the sync's warnings count entries left with no episode to mark.

AniList tokens last about a year. When AniList rejects a token, Silo keeps the profile's plays and its Watch Providers page says to reconnect AniList.

## AniList Sync page

Administrators find **AniList Sync** in the admin menu. It shows:

- each connected AniList account, with token expiry, what was last sent and imported, and anything that needs a reconnect,
- AniList entries no mapping covers, so their history was not imported,
- recent exports AniList rejected or that will be retried, with the reason,
- the age of the mapping data and failed downloads,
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
- [AniBridge](https://github.com/anibridge/anibridge-mappings), [Anime-Lists](https://github.com/Anime-Lists/anime-lists) and [ARM](https://github.com/BeeeQueue/arm-server) for anime mappings.
- [AniList Connect Bridge](https://github.com/crowquillx/anilist-connect-bridge) for account activation.
- [Silo plugin SDK](https://github.com/Silo-Server/silo-plugin-sdk) for Silo integration.

[MIT license](LICENSE).
