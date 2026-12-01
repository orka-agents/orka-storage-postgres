package pgstore

import (
	"fmt"
	"slices"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

//go:generate go run ../tools/stubgen

// Complete reports whether the Store implements every method of both
// provider contracts. An incomplete Store serves only in development.
func Complete() bool {
	return len(unimplementedMethods) == 0
}

// UnimplementedMethods returns, sorted, the contract methods the Store does
// not implement yet. Each of them returns ErrIncompatible.
func UnimplementedMethods() []string {
	return slices.Clone(unimplementedMethods)
}

// UnimplementedMethods implements wire.PartialProvider: the wire server
// declares in Describe only the families none of whose methods are listed.
func (s *Store) UnimplementedMethods() []string {
	return UnimplementedMethods()
}

// unimplemented is the error of a contract method this adapter has not
// ported yet. It is ErrIncompatible: the adapter cannot serve the method, and
// nothing was committed.
func unimplemented(method string) error {
	return fmt.Errorf("%w: orka-storage-postgres does not implement %s yet", storagev1.ErrIncompatible, method)
}
