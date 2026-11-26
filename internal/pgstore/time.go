package pgstore

import (
	"fmt"
	"time"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// timeLayout is the text form of an orka_time: UTC with nanoseconds, fixed
// width, so byte order is time order.
const timeLayout = "2006-01-02T15:04:05.000000000Z"

// encodeTime returns t as an orka_time. The contract carries times from year
// 1 to 9999; any other time is refused with ErrValidation.
func encodeTime(t time.Time) (string, error) {
	t = t.UTC()
	if year := t.Year(); year < 1 || year > 9999 {
		return "", storagev1.ValidationErrorf("time %s is outside years 0001 to 9999", t.Format(time.RFC3339Nano))
	}
	return t.Format(timeLayout), nil
}

// encodeOptionalTime returns nil for a nil time, so it is stored as NULL.
func encodeOptionalTime(t *time.Time) (*string, error) {
	if t == nil {
		return nil, nil
	}
	encoded, err := encodeTime(*t)
	if err != nil {
		return nil, err
	}
	return &encoded, nil
}

// decodeTime parses an orka_time. The result is in UTC.
func decodeTime(value string) (time.Time, error) {
	t, err := time.Parse(timeLayout, value)
	if err != nil {
		return time.Time{}, fmt.Errorf("stored time %q is not an orka_time: %w", value, err)
	}
	return t.UTC(), nil
}

// decodeOptionalTime parses a nullable orka_time, returning nil for NULL.
func decodeOptionalTime(value *string) (*time.Time, error) {
	if value == nil {
		return nil, nil
	}
	t, err := decodeTime(*value)
	if err != nil {
		return nil, err
	}
	return &t, nil
}
