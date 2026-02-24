package datasource

// OHLCVRecord represents a single OHLCV (Open-High-Low-Close-Volume) bar.
// Parquet struct tags define the column names in the output Parquet file.
type OHLCVRecord struct {
	Date   string  `parquet:"date"`
	Open   float64 `parquet:"open"`
	High   float64 `parquet:"high"`
	Low    float64 `parquet:"low"`
	Close  float64 `parquet:"close"`
	Volume int64   `parquet:"volume"`
}
