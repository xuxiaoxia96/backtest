package service

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"backtest-console/pkg/model"
)

// StrategyService provides read-only access to backtest strategy definitions
// stored as Python files in the strategies directory.
type StrategyService struct {
	strategiesDir string
}

// NewStrategyService creates a StrategyService that scans strategiesDir for
// Python strategy files and optional companion JSON schema files.
func NewStrategyService(strategiesDir string) *StrategyService {
	return &StrategyService{
		strategiesDir: strategiesDir,
	}
}

// strategySchema is the JSON structure expected in companion .json schema files
// that sit alongside each .py strategy file.
type strategySchema struct {
	Name        string                `json:"name"`
	Description string                `json:"description"`
	Params      []model.StrategyParam `json:"params"`
}

// ListStrategies scans the strategies directory for Python strategy files and
// extracts metadata. For each .py file found, it checks for a companion .json
// schema file with the same base name. If no schema is found, it falls back to
// a set of known built-in strategy definitions. Files named __init__.py are
// skipped.
func (s *StrategyService) ListStrategies() ([]model.StrategyMeta, error) {
	examplesDir := filepath.Join(s.strategiesDir, "examples")

	// If the examples directory does not exist, fall back to scanning the root
	// strategies directory itself.
	scanDir := examplesDir
	if _, err := os.Stat(scanDir); os.IsNotExist(err) {
		scanDir = s.strategiesDir
	}

	var strategies []model.StrategyMeta

	entries, err := os.ReadDir(scanDir)
	if err != nil {
		// If the directory cannot be read, return the hardcoded fallback strategies.
		return s.fallbackStrategies(), nil
	}

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()

		// Only process Python files, skip __init__.py.
		if !strings.HasSuffix(name, ".py") {
			continue
		}
		if name == "__init__.py" {
			continue
		}

		baseName := strings.TrimSuffix(name, ".py")
		pyPath := filepath.Join(scanDir, name)

		meta := model.StrategyMeta{
			Name:     baseName,
			FilePath: pyPath,
		}

		// Attempt to load a companion JSON schema file.
		jsonPath := filepath.Join(scanDir, baseName+".json")
		if schema, err := loadSchemaFile(jsonPath); err == nil {
			if schema.Name != "" {
				meta.Name = schema.Name
			}
			meta.Description = schema.Description
			meta.Params = schema.Params
		} else {
			// Try to parse strategy metadata from the Python file header.
			if parsed, parseErr := parseStrategyPyHeader(pyPath); parseErr == nil {
				if parsed.Description != "" {
					meta.Description = parsed.Description
				}
				if len(parsed.Params) > 0 {
					meta.Params = parsed.Params
				}
			}
		}

		// If still no metadata, apply hardcoded fallback for known strategies.
		if meta.Description == "" && len(meta.Params) == 0 {
			if fb, ok := knownStrategies[baseName]; ok {
				meta.Description = fb.Description
				meta.Params = fb.Params
			}
		}

		strategies = append(strategies, meta)
	}

	// If no files were found on disk, return the hardcoded fallback.
	if len(strategies) == 0 {
		return s.fallbackStrategies(), nil
	}

	return strategies, nil
}

// GetStrategyDetail returns detailed info for a specific strategy by name.
// It scans the available strategies and returns the first match.
func (s *StrategyService) GetStrategyDetail(name string) (*model.StrategyMeta, error) {
	strategies, err := s.ListStrategies()
	if err != nil {
		return nil, fmt.Errorf("list strategies: %w", err)
	}

	for i := range strategies {
		if strategies[i].Name == name {
			return &strategies[i], nil
		}
	}

	return nil, nil
}

// loadSchemaFile reads and parses a JSON schema file for a strategy.
func loadSchemaFile(path string) (*strategySchema, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var schema strategySchema
	if err := json.Unmarshal(data, &schema); err != nil {
		return nil, fmt.Errorf("parse schema %s: %w", path, err)
	}

	return &schema, nil
}

// parseStrategyPyHeader reads the first ~50 lines of a Python file to extract
// strategy metadata from simple assignments like:
//
//	name = "dual_ma"
//	description = "Dual Moving Average Crossover Strategy"
func parseStrategyPyHeader(path string) (*strategySchema, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	lines := strings.Split(string(data), "\n")
	schema := &strategySchema{}

	maxLines := 50
	if len(lines) < maxLines {
		maxLines = len(lines)
	}

	for i := 0; i < maxLines; i++ {
		line := strings.TrimSpace(lines[i])

		if strings.HasPrefix(line, "name") && strings.Contains(line, "=") {
			schema.Name = extractPyStringValue(line)
		}
		if strings.HasPrefix(line, "description") && strings.Contains(line, "=") {
			schema.Description = extractPyStringValue(line)
		}
	}

	return schema, nil
}

// extractPyStringValue extracts the string value from a Python assignment like:
//
//	name = "some_value"
//	description = 'some description'
func extractPyStringValue(line string) string {
	parts := strings.SplitN(line, "=", 2)
	if len(parts) < 2 {
		return ""
	}
	val := strings.TrimSpace(parts[1])
	// Remove surrounding quotes (single or double).
	val = strings.Trim(val, "\"'")
	return val
}

// knownStrategyMeta is a subset of StrategyMeta used for fallback definitions.
type knownStrategyMeta struct {
	Description string
	Params      []model.StrategyParam
}

// knownStrategies maps well-known strategy base names to their parameter schemas.
var knownStrategies = map[string]knownStrategyMeta{
	"dual_ma": {
		Description: "Dual Moving Average Crossover Strategy",
		Params: []model.StrategyParam{
			{
				Name:        "fast_period",
				Type:        "int",
				Default:     5,
				Description: "Fast moving average period",
				Required:    true,
			},
			{
				Name:        "slow_period",
				Type:        "int",
				Default:     20,
				Description: "Slow moving average period",
				Required:    true,
			},
			{
				Name:        "volume",
				Type:        "int",
				Default:     100,
				Description: "Trade volume per signal",
				Required:    true,
			},
		},
	},
}

// fallbackStrategies returns a default list of strategies when no files
// are found on disk.
func (s *StrategyService) fallbackStrategies() []model.StrategyMeta {
	var result []model.StrategyMeta
	for name, meta := range knownStrategies {
		result = append(result, model.StrategyMeta{
			Name:        name,
			Description: meta.Description,
			FilePath:    filepath.Join(s.strategiesDir, "examples", name+".py"),
			Params:      meta.Params,
		})
	}
	return result
}
