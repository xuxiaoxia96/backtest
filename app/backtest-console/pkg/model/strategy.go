package model

// StrategyMeta describes a backtest strategy and its configurable parameters.
type StrategyMeta struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	FilePath    string          `json:"file_path"`
	Params      []StrategyParam `json:"params"`
}

// StrategyParam defines a single parameter accepted by a strategy.
type StrategyParam struct {
	Name        string `json:"name"`
	Type        string `json:"type"`        // e.g. "int", "float", "string", "bool"
	Default     any    `json:"default"`
	Description string `json:"description"`
	Required    bool   `json:"required"`
}
