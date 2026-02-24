package service

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"backtest-console/pkg/model"
	"backtest-console/pkg/store"

	"backtest-datasource/datasource"
)

// DataService manages market data files (CSV/Parquet) and their metadata.
type DataService struct {
	mongo      *store.MongoStore
	csvDir     string
	parquetDir string
}

// NewDataService creates a DataService that stores CSV files in csvDir,
// Parquet files in parquetDir, and metadata in MongoDB via mongo.
func NewDataService(mongo *store.MongoStore, csvDir, parquetDir string) *DataService {
	return &DataService{
		mongo:      mongo,
		csvDir:     csvDir,
		parquetDir: parquetDir,
	}
}

// UploadCSV saves uploaded CSV content to data/csv/{code}.csv and records
// metadata in MongoDB. It creates the target directory if needed, counts the
// rows and file size, and extracts the start/end dates from the first and last
// data lines of the CSV.
func (s *DataService) UploadCSV(ctx context.Context, code string, reader io.Reader) (*model.DataMeta, error) {
	// Ensure the CSV directory exists.
	if err := os.MkdirAll(s.csvDir, 0o755); err != nil {
		return nil, fmt.Errorf("create csv dir: %w", err)
	}

	filePath := filepath.Join(s.csvDir, code+".csv")

	// Create the destination file.
	dst, err := os.Create(filePath)
	if err != nil {
		return nil, fmt.Errorf("create file %s: %w", filePath, err)
	}
	defer dst.Close()

	// Copy uploaded content to file.
	written, err := io.Copy(dst, reader)
	if err != nil {
		return nil, fmt.Errorf("write file %s: %w", filePath, err)
	}

	// Re-open the file for scanning to count rows and extract date range.
	f, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("open file for scanning %s: %w", filePath, err)
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	// Increase buffer size for potentially long lines.
	scanner.Buffer(make([]byte, 0, 1024*1024), 1024*1024)

	var (
		rowCount  int64
		firstLine string
		lastLine  string
		isHeader  = true
	)

	for scanner.Scan() {
		line := scanner.Text()
		if isHeader {
			// Skip the header row.
			isHeader = false
			continue
		}
		rowCount++
		if firstLine == "" {
			firstLine = line
		}
		lastLine = line
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan file %s: %w", filePath, err)
	}

	// Extract date from the first field (comma-separated) of the first and last data lines.
	startDate := extractDateField(firstLine)
	endDate := extractDateField(lastLine)

	now := time.Now()
	meta := &model.DataMeta{
		Symbol:    code,
		Name:      code,
		Exchange:  inferExchange(code),
		FilePath:  filePath,
		FileSize:  written,
		RowCount:  rowCount,
		StartDate: startDate,
		EndDate:   endDate,
		Format:    "csv",
		CreatedAt: now,
		UpdatedAt: now,
	}

	if err := s.mongo.UpsertDataMeta(ctx, meta); err != nil {
		return nil, fmt.Errorf("upsert data meta: %w", err)
	}

	return meta, nil
}

// ConvertToParquet converts a CSV file to Parquet format using the ETL pipeline.
// It reads the source CSV, normalises columns and dates, removes duplicates,
// sorts by date, and writes a Parquet file with snappy compression. The metadata
// in MongoDB is updated with the actual file size and row count.
func (s *DataService) ConvertToParquet(ctx context.Context, code string) (*model.DataMeta, error) {
	// Verify that the source CSV file exists.
	csvPath := filepath.Join(s.csvDir, code+".csv")
	if _, err := os.Stat(csvPath); os.IsNotExist(err) {
		return nil, fmt.Errorf("csv file not found for symbol %s", code)
	}

	// Ensure the Parquet output directory exists.
	if err := os.MkdirAll(s.parquetDir, 0o755); err != nil {
		return nil, fmt.Errorf("create parquet dir: %w", err)
	}

	parquetPath := filepath.Join(s.parquetDir, code+".parquet")

	// Run the ETL pipeline: CSV -> normalise -> deduplicate -> sort -> Parquet.
	pipeline := datasource.NewCSVToParquetPipeline(csvPath, parquetPath)
	result, err := pipeline.Run(ctx)
	if err != nil {
		return nil, fmt.Errorf("convert to parquet: %w", err)
	}

	// Retrieve existing metadata.
	meta, err := s.mongo.GetDataMeta(ctx, code)
	if err != nil {
		return nil, fmt.Errorf("get data meta: %w", err)
	}
	if meta == nil {
		return nil, fmt.Errorf("metadata not found for symbol %s", code)
	}

	// Update metadata with actual conversion results.
	meta.Format = "parquet"
	meta.FilePath = parquetPath
	meta.FileSize = result.FileSize
	meta.RowCount = result.RowCount
	meta.UpdatedAt = time.Now()

	if err := s.mongo.UpsertDataMeta(ctx, meta); err != nil {
		return nil, fmt.Errorf("upsert data meta: %w", err)
	}

	return meta, nil
}

// ListSymbols returns all available data symbols from MongoDB.
func (s *DataService) ListSymbols(ctx context.Context) ([]*model.DataMeta, error) {
	metas, err := s.mongo.ListDataMeta(ctx)
	if err != nil {
		return nil, fmt.Errorf("list data meta: %w", err)
	}
	return metas, nil
}

// GetSymbolDetail returns detailed metadata for a specific symbol.
func (s *DataService) GetSymbolDetail(ctx context.Context, code string) (*model.DataMeta, error) {
	meta, err := s.mongo.GetDataMeta(ctx, code)
	if err != nil {
		return nil, fmt.Errorf("get data meta: %w", err)
	}
	return meta, nil
}

// DeleteSymbol removes the data file(s) and MongoDB metadata for a symbol.
// It deletes both the CSV and Parquet files if they exist, ignoring errors
// for files that are already absent.
func (s *DataService) DeleteSymbol(ctx context.Context, code string) error {
	// Retrieve metadata to know which files to clean up.
	meta, err := s.mongo.GetDataMeta(ctx, code)
	if err != nil {
		return fmt.Errorf("get data meta: %w", err)
	}
	if meta == nil {
		return fmt.Errorf("symbol %s not found", code)
	}

	// Remove CSV file (ignore not-exist).
	csvPath := filepath.Join(s.csvDir, code+".csv")
	if err := os.Remove(csvPath); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove csv file: %w", err)
	}

	// Remove Parquet file (ignore not-exist).
	parquetPath := filepath.Join(s.parquetDir, code+".parquet")
	if err := os.Remove(parquetPath); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove parquet file: %w", err)
	}

	// Delete metadata from MongoDB.
	if err := s.mongo.DeleteDataMeta(ctx, code); err != nil {
		return fmt.Errorf("delete data meta: %w", err)
	}

	return nil
}

// extractDateField extracts the date from the first comma-separated field of a
// CSV line. It returns the trimmed value, or an empty string if the line is empty.
func extractDateField(line string) string {
	if line == "" {
		return ""
	}
	parts := strings.SplitN(line, ",", 2)
	if len(parts) == 0 {
		return ""
	}
	return strings.TrimSpace(parts[0])
}

// inferExchange guesses the exchange from a Chinese stock code prefix.
// Codes starting with "6" are typically Shanghai (SH), codes starting with
// "0" or "3" are typically Shenzhen (SZ).
func inferExchange(code string) string {
	if len(code) == 0 {
		return ""
	}
	switch code[0] {
	case '6':
		return "SH"
	case '0', '3':
		return "SZ"
	default:
		return ""
	}
}
