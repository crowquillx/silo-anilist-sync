package mapping

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// Dataset holds the part of AniBridge the plugin reads: the rows that lead
// from a TVDB, TMDB, IMDb or AniDB descriptor to an AniList entry. AniBridge
// also maps every other pair of sites, which is most of the file, and as nested
// maps the whole of it took over 100 MB. Here the descriptors are sorted and
// share one string, rows are numbers, and each distinct set of episode ranges
// is kept once.
//
// A nil Dataset is one that never loaded; its lookups find nothing.
type Dataset struct {
	// entries counts every descriptor in the file, also those not kept.
	entries int

	// Descriptor i is text[textEnd[i-1]:textEnd[i]] and its rows are
	// rows[rowEnd[i-1]:rowEnd[i]], sorted by AniList ID.
	text    string
	textEnd []uint32
	rowEnd  []uint32
	rows    []datasetRow
	ranges  []map[string]string

	// byAniList numbers the rows sorted by AniList ID, then by descriptor.
	byAniList []uint32
}

type datasetRow struct {
	anilist    int32
	descriptor uint32
	ranges     uint32 // index in Dataset.ranges
}

// Descriptors is AniBridge's own shape: source descriptor, target descriptor,
// then source episode ranges with their target ranges.
type Descriptors map[string]map[string]map[string]string

// NewDataset builds a dataset from descriptors already in memory.
func NewDataset(descriptors Descriptors) *Dataset {
	b := newDatasetBuilder()
	for descriptor, targets := range descriptors {
		b.add(descriptor, targets)
	}
	return b.build()
}

const maxAniBridgeSize = 64 << 20

// MinRows is the fewest descriptors with a mapping a file must hold, so an
// almost empty one is refused like a failed download instead of replacing good
// data. It is under a third of what the files hold: 34,153 in AniBridge and
// 15,936 in Anime-Lists in December 2026. Only tests change it.
var MinRows = struct{ AniBridge, AnimeLists int }{10000, 5000}

// parseAniBridge reads an AniBridge v3 file one descriptor at a time, so
// neither the file nor the rows it drops are ever held in memory.
func parseAniBridge(r io.Reader) (*Dataset, error) {
	input := &mappingsReader{r: r, left: maxAniBridgeSize}
	dataset, err := decodeAniBridge(input)
	if err != nil {
		// A file cut off or too large also looks like bad JSON. Read on to
		// report the real cause.
		_, _ = io.Copy(io.Discard, input)
	}
	if input.err != nil {
		return nil, fmt.Errorf("read AniBridge mappings: %w", input.err)
	}
	if input.left < 0 {
		return nil, fmt.Errorf("AniBridge mappings exceed %d bytes", maxAniBridgeSize)
	}
	if err != nil {
		return nil, err
	}
	if kept := len(dataset.textEnd); kept < MinRows.AniBridge {
		return nil, fmt.Errorf("AniBridge maps only %d descriptors to AniList, fewer than %d", kept, MinRows.AniBridge)
	}
	return dataset, nil
}

// mappingsReader ends the input one byte past its limit and remembers why
// reading failed.
type mappingsReader struct {
	r    io.Reader
	left int64
	err  error
}

func (m *mappingsReader) Read(p []byte) (int, error) {
	if m.err != nil {
		return 0, m.err
	}
	if m.left < 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > m.left+1 {
		p = p[:m.left+1]
	}
	n, err := m.r.Read(p)
	m.left -= int64(n)
	if err != nil && err != io.EOF {
		m.err = err
	}
	return n, err
}

func decodeAniBridge(r io.Reader) (*Dataset, error) {
	invalid := func(err error) error {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return fmt.Errorf("decode AniBridge mappings: %w", err)
	}
	dec := json.NewDecoder(r)
	if token, err := dec.Token(); err != nil {
		return nil, invalid(err)
	} else if token != json.Delim('{') {
		return nil, invalid(errors.New("not a JSON object"))
	}
	b := newDatasetBuilder()
	var schemaVersion string
	var metaErr, descriptorErr error
	for dec.More() {
		token, err := dec.Token()
		if err != nil {
			return nil, invalid(err)
		}
		descriptor, ok := token.(string)
		if !ok {
			return nil, invalid(errors.New("expected a descriptor"))
		}
		var typeErr *json.UnmarshalTypeError
		if descriptor == "$meta" {
			var metadata struct {
				SchemaVersion string `json:"schema_version"`
			}
			metaErr = dec.Decode(&metadata)
			if metaErr != nil && !errors.As(metaErr, &typeErr) {
				return nil, invalid(metaErr)
			}
			schemaVersion = metadata.SchemaVersion
			continue
		}
		var targets map[string]map[string]string
		if err := dec.Decode(&targets); err != nil {
			if !errors.As(err, &typeErr) {
				return nil, invalid(err)
			}
			// $meta may still follow, and a new schema version explains an
			// unknown shape better than the shape does. A later good value
			// for the same key does not save the file.
			if descriptorErr == nil {
				descriptorErr = fmt.Errorf("decode AniBridge descriptor %q: %w", descriptor, err)
			}
			continue
		}
		b.add(descriptor, targets)
	}
	if _, err := dec.Token(); err != nil {
		return nil, invalid(err)
	}
	if _, err := dec.Token(); err == nil {
		return nil, invalid(errors.New("data after the JSON object"))
	} else if err != io.EOF {
		return nil, invalid(err)
	}
	if metaErr != nil || !strings.HasPrefix(schemaVersion, "3.") {
		return nil, fmt.Errorf("unsupported AniBridge schema version %q", schemaVersion)
	}
	if descriptorErr != nil {
		return nil, descriptorErr
	}
	return b.build(), nil
}

type datasetBuilder struct {
	// latest numbers each descriptor's last occurrence. Like a JSON map, the
	// dataset counts a repeated key once and keeps its last value.
	latest map[string]int
	added  int
	rows   []builderRow
	ranges []map[string]string
	shared map[string]uint32
}

type builderRow struct {
	descriptor string
	occurrence int
	target     string
	anilist    int32
	ranges     uint32
}

func newDatasetBuilder() *datasetBuilder {
	return &datasetBuilder{latest: make(map[string]int), shared: make(map[string]uint32)}
}

func (b *datasetBuilder) add(descriptor string, targets map[string]map[string]string) {
	b.added++
	b.latest[descriptor] = b.added
	if strings.HasPrefix(descriptor, "mal:") || strings.HasPrefix(descriptor, "anilist:") {
		return // no lookup starts from these
	}
	for target, ranges := range targets {
		id, ok := strings.CutPrefix(target, "anilist:")
		if !ok {
			continue
		}
		anilistID, err := strconv.Atoi(id)
		if err != nil || anilistID < math.MinInt32 || anilistID > math.MaxInt32 {
			continue // AniList IDs are 32-bit
		}
		b.rows = append(b.rows, builderRow{descriptor, b.added, target, int32(anilistID), b.share(ranges)})
	}
}

// share returns the number of an equal set of ranges, adding it if new.
func (b *datasetBuilder) share(ranges map[string]string) uint32 {
	sources := make([]string, 0, len(ranges))
	for source := range ranges {
		sources = append(sources, source)
	}
	sort.Strings(sources)
	var key []byte
	for _, source := range sources {
		key = strconv.AppendQuote(key, source)
		key = strconv.AppendQuote(key, ranges[source])
	}
	number, ok := b.shared[string(key)]
	if !ok {
		number = uint32(len(b.ranges))
		b.shared[string(key)] = number
		b.ranges = append(b.ranges, ranges)
	}
	return number
}

func (b *datasetBuilder) build() *Dataset {
	rows := slices.DeleteFunc(b.rows, func(row builderRow) bool { return b.latest[row.descriptor] != row.occurrence })
	slices.SortFunc(rows, func(x, y builderRow) int {
		return cmp.Or(strings.Compare(x.descriptor, y.descriptor), cmp.Compare(x.anilist, y.anilist), strings.Compare(x.target, y.target))
	})
	d := &Dataset{entries: len(b.latest), rows: make([]datasetRow, len(rows)), ranges: slices.Clip(b.ranges)}
	var text strings.Builder
	for i, row := range rows {
		if i == 0 || rows[i-1].descriptor != row.descriptor {
			text.WriteString(row.descriptor)
			d.textEnd = append(d.textEnd, uint32(text.Len()))
			d.rowEnd = append(d.rowEnd, 0)
		}
		last := len(d.rowEnd) - 1
		d.rowEnd[last] = uint32(i + 1)
		d.rows[i] = datasetRow{anilist: row.anilist, descriptor: uint32(last), ranges: row.ranges}
		// Reverse lookups only know an ID in its plain form.
		if row.target == "anilist:"+strconv.Itoa(int(row.anilist)) {
			d.byAniList = append(d.byAniList, uint32(i))
		}
	}
	d.text = strings.Clone(text.String())
	d.textEnd, d.rowEnd, d.byAniList = slices.Clone(d.textEnd), slices.Clone(d.rowEnd), slices.Clone(d.byAniList)
	slices.SortStableFunc(d.byAniList, func(x, y uint32) int {
		return cmp.Compare(d.rows[x].anilist, d.rows[y].anilist)
	})
	return d
}

// span returns item i's bounds in a list that ends holds the ends of.
func span(ends []uint32, i int) (uint32, uint32) {
	if i == 0 {
		return 0, ends[0]
	}
	return ends[i-1], ends[i]
}

func (d *Dataset) descriptor(i int) string {
	start, end := span(d.textEnd, i)
	return d.text[start:end]
}

// targets returns a descriptor's rows, sorted by AniList ID.
func (d *Dataset) targets(descriptor string) []datasetRow {
	if d == nil {
		return nil
	}
	i, ok := sort.Find(len(d.textEnd), func(i int) int { return strings.Compare(descriptor, d.descriptor(i)) })
	if !ok {
		return nil
	}
	start, end := span(d.rowEnd, i)
	return d.rows[start:end]
}

// sources calls yield for each descriptor that maps to an AniList entry, in
// descriptor order.
func (d *Dataset) sources(anilistID int, yield func(descriptor string, ranges map[string]string)) {
	if d == nil {
		return
	}
	first := sort.Search(len(d.byAniList), func(i int) bool { return int(d.rows[d.byAniList[i]].anilist) >= anilistID })
	for _, i := range d.byAniList[first:] {
		row := d.rows[i]
		if int(row.anilist) != anilistID {
			return
		}
		yield(d.descriptor(int(row.descriptor)), d.ranges[row.ranges])
	}
}
