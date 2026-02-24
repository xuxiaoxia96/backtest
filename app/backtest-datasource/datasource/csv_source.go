package datasource

import (
	"context"
	"encoding/csv"
	"fmt"
	"os"
	"strconv"
	"strings"
)

// columnAliases maps common CSV header variations to canonical names.
// Replicates the aliases from scripts/csv_to_parquet.py lines 36-53.
var columnAliases = map[string]string{
	"Date":      "date",
	"DATE":      "date",
	"Open":      "open",
	"OPEN":      "open",
	"High":      "high",
	"HIGH":      "high",
	"Low":       "low",
	"LOW":       "low",
	"Close":     "close",
	"CLOSE":     "close",
	"Volume":    "volume",
	"VOLUME":    "volume",
	"vol":       "volume",
	"Vol":       "volume",
	"Adj Close": "adj_close",
	"adj_close": "adj_close",
}

var canonicalColumns = []string{"date", "open", "high", "low", "close", "volume"}

// CSVSource reads OHLCV data from a CSV file.
type CSVSource struct {
	path string
}

// NewCSVSource creates a Source that reads from the given CSV file path.
func NewCSVSource(path string) *CSVSource {
	return &CSVSource{path: path}
}

// Extract reads the CSV file and returns a slice of OHLCVRecord.
// Non-numeric values are coerced to 0, matching pandas errors="coerce" behaviour.
func (s *CSVSource) Extract(ctx context.Context) ([]OHLCVRecord, error) {
	f, err := os.Open(s.path)
	if err != nil {
		return nil, fmt.Errorf("open csv %s: %w", s.path, err)
	}
	defer f.Close()

	reader := csv.NewReader(f)
	reader.TrimLeadingSpace = true

	// Batch read — market data files are typically <100MB.
	rows, err := reader.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("read csv %s: %w", s.path, err)
	}
	if len(rows) < 2 {
		return nil, fmt.Errorf("%w: file %s has no data rows", ErrEmptyData, s.path)
	}

	// Build column index from header.
	header := rows[0]
	colIdx, err := resolveColumns(header)
	if err != nil {
		return nil, err
	}

	records := make([]OHLCVRecord, 0, len(rows)-1)
	for _, row := range rows[1:] {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		rec := OHLCVRecord{
			Date:   strings.TrimSpace(row[colIdx["date"]]),
			Open:   parseFloat(row[colIdx["open"]]),
			High:   parseFloat(row[colIdx["high"]]),
			Low:    parseFloat(row[colIdx["low"]]),
			Close:  parseFloat(row[colIdx["close"]]),
			Volume: parseInt(row[colIdx["volume"]]),
		}
		records = append(records, rec)
	}

	return records, nil
}

// resolveColumns maps CSV header names to canonical column indices.
func resolveColumns(header []string) (map[string]int, error) {
	idx := make(map[string]int)

	for i, col := range header {
		stripped := strings.TrimSpace(col)

		// Check explicit alias first.
		if canonical, ok := columnAliases[stripped]; ok {
			idx[canonical] = i
			continue
		}

		// Fall back to lowercase match.
		lower := strings.ToLower(stripped)
		for _, canon := range canonicalColumns {
			if lower == canon {
				idx[canon] = i
				break
			}
		}
	}

	// Verify all required canonical columns are present.
	for _, col := range canonicalColumns {
		if _, ok := idx[col]; !ok {
			return nil, fmt.Errorf("%w: %q not found in header %v", ErrMissingColumn, col, header)
		}
	}

	return idx, nil
}

// parseFloat converts a string to float64; returns 0 on failure (matching pandas errors="coerce").
func parseFloat(s string) float64 {
	v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil {
		return 0
	}
	return v
}

// parseInt converts a string to int64; returns 0 on failure.
// Handles both integer strings ("52340000") and float strings ("52340000.0").
func parseInt(s string) int64 {
	s = strings.TrimSpace(s)
	v, err := strconv.ParseInt(s, 10, 64)
	if err == nil {
		return v
	}
	// Handle float representation (e.g. "52340000.0").
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0
	}
	return int64(f)
}
