package datasource

import (
	"context"
	"fmt"
)

// ETLPipeline orchestrates an Extract -> Transform -> Load data pipeline.
type ETLPipeline struct {
	source       Source
	transformers []Transformer
	sink         Sink
	outputPath   string
}

// NewETLPipeline creates a new pipeline with the given source and sink.
func NewETLPipeline(source Source, sink Sink, opts ...PipelineOption) *ETLPipeline {
	p := &ETLPipeline{
		source: source,
		sink:   sink,
	}
	for _, opt := range opts {
		opt(p)
	}
	return p
}

// Run executes the full ETL pipeline and returns the result.
func (p *ETLPipeline) Run(ctx context.Context) (*PipelineResult, error) {
	// Extract
	records, err := p.source.Extract(ctx)
	if err != nil {
		return nil, fmt.Errorf("extract: %w", err)
	}
	if len(records) == 0 {
		return nil, ErrNoRecords
	}

	// Transform
	for _, t := range p.transformers {
		records, err = t.Transform(ctx, records)
		if err != nil {
			return nil, fmt.Errorf("transform: %w", err)
		}
	}

	// Load
	fileSize, err := p.sink.Load(ctx, records)
	if err != nil {
		return nil, fmt.Errorf("load: %w", err)
	}

	return &PipelineResult{
		OutputPath: p.outputPath,
		RowCount:   int64(len(records)),
		FileSize:   fileSize,
	}, nil
}

// NewCSVToParquetPipeline creates a pre-configured pipeline for converting
// a CSV file to Parquet format with standard OHLCV transformations.
// The transformation chain: DateNormalizer -> TypeValidator -> DuplicateDateRemover -> DateSorter.
func NewCSVToParquetPipeline(csvPath, parquetPath string) *ETLPipeline {
	return NewETLPipeline(
		NewCSVSource(csvPath),
		NewParquetSink(parquetPath),
		WithTransformers(
			DateNormalizer{},
			TypeValidator{},
			DuplicateDateRemover{},
			DateSorter{},
		),
		WithOutputPath(parquetPath),
	)
}
