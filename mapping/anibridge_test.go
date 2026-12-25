package mapping

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/iotest"
)

// The plain-map lookups below are the ones Dataset replaced, kept as the
// reference for its answers. They visit descriptors in text order and targets
// in AniList ID order, where the original followed Go's random map order.

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

func (d Descriptors) resolve(descriptor string, episode int) ([]Target, error) {
	type row struct {
		id     int
		ranges map[string]string
	}
	var rows []row
	for _, target := range sortedKeys(d[descriptor]) {
		if id, err := strconv.Atoi(strings.TrimPrefix(target, "anilist:")); err == nil && strings.HasPrefix(target, "anilist:") {
			rows = append(rows, row{id, d[descriptor][target]})
		}
	}
	slices.SortStableFunc(rows, func(x, y row) int { return x.id - y.id })
	out := []Target{}
	for _, row := range rows {
		mapped, ok, err := mapEpisode(row.ranges, episode)
		if err != nil {
			return nil, fmt.Errorf("map %s to anilist:%d: %w", descriptor, row.id, err)
		}
		if ok {
			out = append(out, Target{AniListID: row.id, Episode: mapped})
		}
	}
	return out, nil
}

func (d Descriptors) reverse(anilistID, progress int) []MediaSource {
	target := "anilist:" + strconv.Itoa(anilistID)
	var candidates []sourceCandidate
	for _, descriptor := range sortedKeys(d) {
		ranges, ok := d[descriptor][target]
		if !ok {
			continue
		}
		source, ok := parseSourceCandidate(descriptor)
		if !ok {
			continue
		}
		if source.movie {
			candidates = append(candidates, source)
			continue
		}
		for _, episode := range completedSourceEpisodes(ranges, progress) {
			source.episode = episode
			candidates = append(candidates, source)
		}
	}
	return preferredMediaSources(candidates)
}

func (d Descriptors) reverseAniDB(anilistID, progress int) []AniDBSource {
	target := "anilist:" + strconv.Itoa(anilistID)
	var out []AniDBSource
	for descriptor, targets := range d {
		animeID, scope, ok := parseAniDBDescriptor(descriptor)
		if !ok {
			continue
		}
		if ranges, ok := targets[target]; ok {
			for _, episode := range completedSourceEpisodes(ranges, progress) {
				out = append(out, AniDBSource{animeID, scope, episode})
			}
		}
	}
	sortAniDBSources(out)
	return out
}

// randomDescriptors makes a small dataset whose few IDs collide often and
// whose ranges include bad ones.
func randomDescriptors(r *rand.Rand) Descriptors {
	pick := func(values ...string) string { return values[r.IntN(len(values))] }
	d := Descriptors{}
	for range 1 + r.IntN(12) {
		id := strconv.Itoa(1 + r.IntN(3))
		descriptor := pick("tvdb_show:"+id+":s1", "tvdb_show:"+id+":s0", "tmdb_show:"+id+":s1", "imdb_show:tt"+id+":s1",
			"tvdb_movie:"+id, "tmdb_movie:"+id, "imdb_movie:tt"+id, "anidb:"+id+":R", "anidb:"+id+":S", "anidb:"+id+":O",
			"mal:"+id, "anilist:"+id, "tvdb_show:"+id, "odd")
		if r.IntN(12) == 0 {
			d[descriptor] = nil
			continue
		}
		targets := map[string]map[string]string{}
		for range r.IntN(4) {
			target := pick("anilist:1", "anilist:2", "anilist:3", "anilist:10", "mal:1", "tvdb_show:1:s1", "anilist:x", "anilist:", "anilist:02", "anilist:0")
			if r.IntN(8) == 0 {
				targets[target] = nil
				continue
			}
			ranges := map[string]string{}
			for range r.IntN(3) {
				ranges[pick("1", "1-4", "3-6", "5-", "7-8", "bad", "")] = pick("1", "1-4", "2-", "1-2|2", "1-8|-2", "1-4|0", "1-2,4", "bad", "1|x", "")
			}
			targets[target] = ranges
		}
		d[descriptor] = targets
	}
	return d
}

func sameError(a, b error) bool {
	return (a == nil) == (b == nil) && (a == nil || a.Error() == b.Error())
}

func checkSameAnswers(t *testing.T, want Descriptors, got *Dataset) {
	t.Helper()
	if got.entries != len(want) {
		t.Fatalf("entries = %d, want %d for %v", got.entries, len(want), want)
	}
	catalog := Catalog{AniBridge: got}
	for _, id := range []string{"1", "2", "3", "4"} {
		for episode := range 10 {
			for _, source := range []struct {
				provider, id string
				season       int
			}{{"tvdb", id, 1}, {"tvdb", id, 0}, {"tvdb", id, -1}, {"tmdb", id, 1}, {"tmdb", id, -1}, {"imdb", "tt" + id, 1}, {"imdb", "tt" + id, -1}} {
				descriptor := sourceDescriptor(source.provider, source.id, source.season)
				wantTargets, wantErr := want.resolve(descriptor, episode)
				targets, err := got.Resolve(source.provider, source.id, source.season, episode)
				if !reflect.DeepEqual(targets, wantTargets) || !sameError(err, wantErr) {
					t.Fatalf("%s episode %d = %v, %v; want %v, %v for %v", descriptor, episode, targets, err, wantTargets, wantErr, want)
				}
			}
			for _, scope := range []string{"R", "S"} {
				wantTargets, wantErr := want.resolve("anidb:"+id+":"+scope, episode)
				targets, err := got.resolveAniDB(id, scope, episode)
				if !reflect.DeepEqual(targets, wantTargets) || !sameError(err, wantErr) {
					t.Fatalf("anidb:%s:%s episode %d = %v, %v; want %v, %v for %v", id, scope, episode, targets, err, wantTargets, wantErr, want)
				}
			}
		}
	}
	for _, anilistID := range []int{1, 2, 3, 4, 10} {
		for progress := 1; progress < 10; progress++ {
			if sources, wantSources := got.Reverse(anilistID, progress), want.reverse(anilistID, progress); !reflect.DeepEqual(sources, wantSources) {
				t.Fatalf("anilist %d progress %d = %v, want %v for %v", anilistID, progress, sources, wantSources, want)
			}
			if sources, wantSources := catalog.ReverseAniDB(anilistID, progress), want.reverseAniDB(anilistID, progress); !reflect.DeepEqual(sources, wantSources) {
				t.Fatalf("anilist %d progress %d = AniDB %v, want %v for %v", anilistID, progress, sources, wantSources, want)
			}
		}
	}
}

func TestDatasetAnswersLikePlainMaps(t *testing.T) {
	t.Parallel()
	for seed := range uint64(400) {
		descriptors := randomDescriptors(rand.New(rand.NewPCG(seed, 1)))
		checkSameAnswers(t, descriptors, NewDataset(descriptors))

		file := map[string]any{"$meta": map[string]string{"schema_version": "3.0.3"}}
		for descriptor, targets := range descriptors {
			file[descriptor] = targets
		}
		data, err := json.Marshal(file)
		if err != nil {
			t.Fatal(err)
		}
		parsed, err := parseAniBridge(iotest.OneByteReader(bytes.NewReader(data)))
		if err != nil {
			t.Fatal(err)
		}
		checkSameAnswers(t, descriptors, parsed)
	}
}

func TestNilDatasetFindsNothing(t *testing.T) {
	for _, dataset := range []*Dataset{nil, NewDataset(nil)} {
		targets, err := dataset.Resolve("tvdb", "1", 1, 1)
		if targets == nil || len(targets) != 0 || err != nil {
			t.Fatalf("targets = %#v, %v", targets, err)
		}
		if sources := dataset.Reverse(1, 1); sources != nil {
			t.Fatalf("sources = %v", sources)
		}
	}
}

// Two IMDb IDs of one film used to win or lose by Go's map order.
func TestReverseChoosesBetweenIDsOfOneProviderByText(t *testing.T) {
	for range 50 {
		dataset := NewDataset(Descriptors{
			"tmdb_movie:9":   {"anilist:1": {}},
			"imdb_movie:tt3": {"anilist:1": {}},
			"imdb_movie:tt1": {"anilist:1": {}},
			"imdb_movie:tt2": {"anilist:1": {}},
		})
		want := []MediaSource{{Movie: true, ExternalIDs: map[string]string{"tmdb": "9", "imdb": "tt1"}}}
		if got := dataset.Reverse(1, 1); !reflect.DeepEqual(got, want) {
			t.Fatalf("sources = %v, want %v", got, want)
		}
	}
}

func TestParseAniBridgeKeepsLastOfRepeatedKeys(t *testing.T) {
	dataset, err := parseAniBridge(strings.NewReader(`{
		"tvdb_show:1:s1": {"anilist:1": {}, "anilist:2": {}},
		"tvdb_show:2:s1": {"anilist:1": {}},
		"$meta": {"schema_version": "2.0.0"},
		"tvdb_show:1:s1": {"anilist:3": {"1": "1"}, "anilist:3": {"1": "5"}},
		"tvdb_show:2:s1": {"mal:1": {}},
		"mal:1": {"anilist:1": {}},
		"mal:1": {},
		"$meta": {"schema_version": "3.1.0"}
	}`))
	if err != nil {
		t.Fatal(err)
	}
	checkSameAnswers(t, Descriptors{"tvdb_show:1:s1": {"anilist:3": {"1": "5"}}, "tvdb_show:2:s1": {}, "mal:1": {}}, dataset)
}

func TestParseAniBridgeRejectsBadFiles(t *testing.T) {
	const meta, row = `"$meta":{"schema_version":"3.0.3"}`, `"tvdb_show:1:s1":{"anilist:1":{"1":"1"}}`
	for _, tc := range []struct{ name, body, want string }{
		{"empty", ``, "decode AniBridge mappings: unexpected EOF"},
		{"not JSON", `<html>`, "decode AniBridge mappings: invalid character"},
		{"not an object", `[]`, "decode AniBridge mappings: not a JSON object"},
		{"cut off after a descriptor", `{` + meta + `,` + row, "decode AniBridge mappings: unexpected EOF"},
		{"cut off inside a descriptor", `{` + meta + `,` + row[:30], "decode AniBridge mappings: unexpected EOF"},
		{"cut off after a comma", `{` + meta + `,`, "decode AniBridge mappings: unexpected EOF"},
		{"trailing comma", `{` + meta + `,}`, "decode AniBridge mappings: invalid character"},
		{"missing comma", `{` + meta + row + `}`, "decode AniBridge mappings: invalid character"},
		{"bad value", `{` + meta + `,"mal:1":{"anilist:1":nope}}`, "decode AniBridge mappings: invalid character"},
		{"data after the object", `{` + meta + `} {}`, "decode AniBridge mappings: data after"},
		{"garbage after the object", `{` + meta + `} x`, "decode AniBridge mappings: invalid character"},
		{"no $meta", `{` + row + `}`, `unsupported AniBridge schema version ""`},
		{"null $meta", `{"$meta":null}`, `unsupported AniBridge schema version ""`},
		{"version of another type", `{"$meta":{"schema_version":3}}`, `unsupported AniBridge schema version ""`},
		{"new major version, $meta last", `{` + row + `,"$meta":{"schema_version":"4.0.0"}}`, `unsupported AniBridge schema version "4.0.0"`},
		{"new major version in a new shape", `{"tvdb_show:1:s1":[1],"$meta":{"schema_version":"4.0.0"}}`, `unsupported AniBridge schema version "4.0.0"`},
		{"descriptor of another shape", `{` + meta + `,"tvdb_show:1:s1":{"anilist:1":[1]},` + row + `}`, `decode AniBridge descriptor "tvdb_show:1:s1": json: cannot unmarshal`},
		{"unused descriptor of another shape", `{` + meta + `,"mal:1":7}`, `decode AniBridge descriptor "mal:1": json: cannot unmarshal`},
	} {
		dataset, err := parseAniBridge(strings.NewReader(tc.body))
		if err == nil || !strings.HasPrefix(err.Error(), tc.want) || dataset != nil {
			t.Errorf("%s: %v, %v; want error %q", tc.name, dataset, err, tc.want)
		}
	}
}

func TestParseAniBridgeReportsDroppedConnection(t *testing.T) {
	dropped := errors.New("connection reset")
	for _, body := range []string{``, `{"$meta":{"schema_version":"3.0.3"},"tvdb_sh`, `{"$meta":{"schema_version":"3.0.3"}}`, `{bad`} {
		_, err := parseAniBridge(io.MultiReader(strings.NewReader(body), iotest.ErrReader(dropped)))
		if !errors.Is(err, dropped) || !strings.HasPrefix(err.Error(), "read AniBridge mappings: ") {
			t.Errorf("%q: %v", body, err)
		}
	}
}

// padding is an endless run of spaces, which JSON allows between values.
type padding struct{}

func (padding) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = ' '
	}
	return len(p), nil
}

func TestParseAniBridgeLimitsSize(t *testing.T) {
	t.Parallel()
	const start, end = `{"$meta":{"schema_version":"3.0.3"}`, `}`
	file := func(size int64) io.Reader {
		return io.MultiReader(strings.NewReader(start), io.LimitReader(padding{}, size-int64(len(start+end))), strings.NewReader(end))
	}
	for name, body := range map[string]io.Reader{
		"at the limit":         file(maxAniBridgeSize),
		"one byte over":        file(maxAniBridgeSize + 1),
		"endless":              padding{},
		"over the limit, junk": io.MultiReader(strings.NewReader(`{bad`), padding{}),
		"over after the end":   io.MultiReader(strings.NewReader(start+end), padding{}),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := parseAniBridge(body)
			if name == "at the limit" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "exceed 67108864 bytes") {
				t.Error(err)
			}
		})
	}
}
