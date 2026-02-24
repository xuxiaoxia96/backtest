package datasource

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"
)

// DateNormalizer normalizes date strings to YYYY-MM-DD format.
// Supports multiple input formats matching the Python script's pd.to_datetime behaviour.
type DateNormalizer struct{}

// Supported date formats for parsing, ordered by likelihood.
var dateFormats = []string{
	"2006-01-02",
	"2006/01/02",
	"20060102",
	"01/02/2006",
	"02-Jan-2006",
	"2006-01-02 15:04:05",
	"2006/01/02 15:04:05",
	"2006-01-02T15:04:05Z07:00",
}

func (DateNormalizer) Transform(ctx context.Context, records []OHLCVRecord) ([]OHLCVRecord, error) {
	for i := range records {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		normalized, err := normalizeDate(records[i].Date)
		if err != nil {
			return nil, fmt.Errorf("%w: row %d date %q: %v", ErrInvalidDate, i+1, records[i].Date, err)
		}
		records[i].Date = normalized
	}
	return records, nil
}

func normalizeDate(s string) (string, error) {
	s = strings.TrimSpace(s)
	for _, layout := range dateFormats {
		if t, err := time.Parse(layout, s); err == nil {
			return t.Format("2006-01-02"), nil
		}
	}
	return "", fmt.Errorf("unrecognised date format: %q", s)
}

// DateSorter sorts records by date ascending.
type DateSorter struct{}

func (DateSorter) Transform(_ context.Context, records []OHLCVRecord) ([]OHLCVRecord, error) {
	sort.Slice(records, func(i, j int) bool {
		return records[i].Date < records[j].Date
	})
	return records, nil
}

// TypeValidator ensures the dataset is not empty.
type TypeValidator struct{}

func (TypeValidator) Transform(_ context.Context, records []OHLCVRecord) ([]OHLCVRecord, error) {
	if len(records) == 0 {
		return nil, ErrEmptyData
	}
	return records, nil
}

// DuplicateDateRemover removes records with duplicate dates, keeping the last occurrence.
type DuplicateDateRemover struct{}

func (DuplicateDateRemover) Transform(_ context.Context, records []OHLCVRecord) ([]OHLCVRecord, error) {
	seen := make(map[string]int, len(records))
	for i, r := range records {
		seen[r.Date] = i
	}

	if len(seen) == len(records) {
		return records, nil // no duplicates
	}

	// Collect unique indices preserving order.
	indices := make([]int, 0, len(seen))
	for _, idx := range seen {
		indices = append(indices, idx)
	}
	sort.Ints(indices)

	result := make([]OHLCVRecord, len(indices))
	for i, idx := range indices {
		result[i] = records[idx]
	}
	return result, nil
}
