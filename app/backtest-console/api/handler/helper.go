package handler

import "strings"

// isNotFoundError checks if an error message indicates a "not found" condition.
// This is used by handlers to differentiate between 404 and 500 responses.
func isNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "not found")
}
