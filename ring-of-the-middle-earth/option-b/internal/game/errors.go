package game

import "fmt"

// ValidationError carries doc §5.4 error codes for HTTP mapping.
type ValidationError struct {
	Code string
}

func (e *ValidationError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("%s", e.Code)
}

func VErr(code string) error {
	return &ValidationError{Code: code}
}

func IsValidationError(err error) (*ValidationError, bool) {
	if err == nil {
		return nil, false
	}
	if ve, ok := err.(*ValidationError); ok {
		return ve, true
	}
	return nil, false
}
