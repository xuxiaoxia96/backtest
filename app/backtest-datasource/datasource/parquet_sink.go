package datasource

import (
	"context"
	"fmt"
	"os"

	"github.com/parquet-go/parquet-go"
)

const defaultRowGroupSize = 50000

// ParquetSink writes OHLCVRecords to a Parquet file with snappy compression.
type ParquetSink struct {
	path         string
	rowGroupSize int
}

// NewParquetSink creates a Sink that writes Parquet to the given path.
func NewParquetSink(path string) *ParquetSink {
	return &ParquetSink{
		path:         path,
		rowGroupSize: defaultRowGroupSize,
	}
}

// Load writes records to a Parquet file and returns the file size in bytes.
func (s *ParquetSink) Load(ctx context.Context, records []OHLCVRecord) (int64, error) {
	if len(records) == 0 {
		return 0, ErrEmptyData
	}

	f, err := os.Create(s.path)
	if err != nil {
		return 0, fmt.Errorf("create parquet file %s: %w", s.path, err)
	}
	defer f.Close()

	writer := parquet.NewGenericWriter[OHLCVRecord](f,
		parquet.Compression(&parquet.Snappy),
	)

	// Write in batches to control row group size.
	for i := 0; i < len(records); i += s.rowGroupSize {
		if ctx.Err() != nil {
			writer.Close()
			os.Remove(s.path)
			return 0, ctx.Err()
		}

		end := i + s.rowGroupSize
		if end > len(records) {
			end = len(records)
		}

		if _, err := writer.Write(records[i:end]); err != nil {
			writer.Close()
			os.Remove(s.path)
			return 0, fmt.Errorf("write parquet rows: %w", err)
		}
	}

	if err := writer.Close(); err != nil {
		os.Remove(s.path)
		return 0, fmt.Errorf("close parquet writer: %w", err)
	}

	info, err := os.Stat(s.path)
	if err != nil {
		return 0, fmt.Errorf("stat parquet file: %w", err)
	}

	return info.Size(), nil
}
