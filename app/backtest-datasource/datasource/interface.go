package datasource

import "context"

// Source extracts raw records from a data source.
type Source interface {
	Extract(ctx context.Context) ([]OHLCVRecord, error)
}

// Transformer applies a transformation to a batch of records.
type Transformer interface {
	Transform(ctx context.Context, records []OHLCVRecord) ([]OHLCVRecord, error)
}

// Sink loads records into a target destination and returns bytes written.
type Sink interface {
	Load(ctx context.Context, records []OHLCVRecord) (int64, error)
}

// PipelineResult contains metadata about a completed pipeline run.
type PipelineResult struct {
	OutputPath string
	RowCount   int64
	FileSize   int64
}

// PipelineOption configures an ETLPipeline.
type PipelineOption func(*ETLPipeline)

// WithTransformers appends transformers to the pipeline.
func WithTransformers(ts ...Transformer) PipelineOption {
	return func(p *ETLPipeline) {
		p.transformers = append(p.transformers, ts...)
	}
}

// WithOutputPath sets the output path recorded in PipelineResult.
func WithOutputPath(path string) PipelineOption {
	return func(p *ETLPipeline) {
		p.outputPath = path
	}
}
