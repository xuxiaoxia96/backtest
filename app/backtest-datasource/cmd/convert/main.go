package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"

	"backtest-datasource/datasource"
)

func main() {
	inputDir := flag.String("input-dir", "../../data/csv", "Input directory containing CSV files")
	outputDir := flag.String("output-dir", "../../data/parquet", "Output directory for Parquet files")
	file := flag.String("file", "", "Single CSV file to convert (overrides input-dir)")
	flag.Parse()

	if *file != "" {
		stem := strings.TrimSuffix(filepath.Base(*file), ".csv")
		outPath := filepath.Join(*outputDir, stem+".parquet")
		if err := os.MkdirAll(*outputDir, 0o755); err != nil {
			log.Fatalf("create output dir: %v", err)
		}
		result, err := convertOne(*file, outPath)
		if err != nil {
			log.Fatalf("convert %s: %v", *file, err)
		}
		fmt.Printf("Converted %s -> %s (%d rows, %.1f KB)\n",
			*file, outPath, result.RowCount, float64(result.FileSize)/1024)
		return
	}

	// Convert all CSV files in directory.
	entries, err := os.ReadDir(*inputDir)
	if err != nil {
		log.Fatalf("read input dir %s: %v", *inputDir, err)
	}
	if err := os.MkdirAll(*outputDir, 0o755); err != nil {
		log.Fatalf("create output dir: %v", err)
	}

	var count int
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".csv") {
			continue
		}
		csvPath := filepath.Join(*inputDir, entry.Name())
		stem := strings.TrimSuffix(entry.Name(), ".csv")
		outPath := filepath.Join(*outputDir, stem+".parquet")

		result, err := convertOne(csvPath, outPath)
		if err != nil {
			log.Printf("SKIP %s: %v", entry.Name(), err)
			continue
		}
		fmt.Printf("Converted %s -> %s (%d rows, %.1f KB)\n",
			entry.Name(), stem+".parquet", result.RowCount, float64(result.FileSize)/1024)
		count++
	}
	fmt.Printf("Done. Converted %d files.\n", count)
}

func convertOne(csvPath, parquetPath string) (*datasource.PipelineResult, error) {
	pipeline := datasource.NewCSVToParquetPipeline(csvPath, parquetPath)
	return pipeline.Run(context.Background())
}
