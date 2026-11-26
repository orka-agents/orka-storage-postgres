package pgstore

import (
	"fmt"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

//go:generate go run ../tools/stubgen

// Complete reports whether the Store implements every method of both
// provider contracts. An incomplete Store must not serve Orka.
func Complete() bool {
	return unimplementedMethods == 0
}

// UnimplementedMethods returns how many contract methods the Store does not
// implement yet.
func UnimplementedMethods() int {
	return unimplementedMethods
}

// unimplemented is the error of a contract method this adapter has not
// ported yet. It is ErrIncompatible: the adapter cannot serve the method, and
// nothing was committed.
func unimplemented(method string) error {
	return fmt.Errorf("%w: orka-storage-postgres does not implement %s yet", storagev1.ErrIncompatible, method)
}
