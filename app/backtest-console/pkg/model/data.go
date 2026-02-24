package model

import "time"

// DataMeta holds metadata about an imported market data file (CSV or Parquet).
type DataMeta struct {
	Symbol    string    `json:"symbol" bson:"_id"`
	Name      string    `json:"name" bson:"name"`
	Exchange  string    `json:"exchange" bson:"exchange"`
	FilePath  string    `json:"file_path" bson:"file_path"`
	FileSize  int64     `json:"file_size" bson:"file_size"`
	RowCount  int64     `json:"row_count" bson:"row_count"`
	StartDate string    `json:"start_date" bson:"start_date"`
	EndDate   string    `json:"end_date" bson:"end_date"`
	Format    string    `json:"format" bson:"format"` // "csv" or "parquet"
	CreatedAt time.Time `json:"created_at" bson:"created_at"`
	UpdatedAt time.Time `json:"updated_at" bson:"updated_at"`
}
