package datasource

import "errors"

var (
	// ErrMissingColumn indicates a required OHLCV column is absent from the CSV header.
	ErrMissingColumn = errors.New("datasource: missing required column")

	// ErrInvalidDate indicates a date value could not be parsed into any known format.
	ErrInvalidDate = errors.New("datasource: invalid date format")

	// ErrEmptyData indicates the data source contains no records.
	ErrEmptyData = errors.New("datasource: no data records")

	// ErrNoRecords indicates the source extraction produced zero records.
	ErrNoRecords = errors.New("datasource: source produced zero records")
)
