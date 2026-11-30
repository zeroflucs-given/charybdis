package tables

import (
	"fmt"
	"slices"
	"strings"

	"github.com/scylladb/gocqlx/v3/qb"
)

// columnSubsetOption is implemented by write options that restrict the write to some non-key columns
type columnSubsetOption interface {
	columnSubset() []string
}

// writeKind selects the statement shape a column subset is cached for
type writeKind string

const (
	writeKindUpsert writeKind = "upsert"
	writeKindUpdate writeKind = "update"
)

// subsetStatement is a prepared column-subset write statement and its binding names
type subsetStatement struct {
	stmt  string
	names []string
}

// columnSubsetFromOptions unions the column subsets named by the options. hasSubset reports that at
// least one option restricts the columns; onlySubset that every option does, so the caller knows the
// statement needs no builder.
func columnSubsetFromOptions[O any](opts []O) (columns []string, hasSubset bool, onlySubset bool) {
	onlySubset = len(opts) > 0
	for _, opt := range opts {
		subset, ok := any(opt).(columnSubsetOption)
		if !ok {
			onlySubset = false
			continue
		}
		hasSubset = true
		columns = append(columns, subset.columnSubset()...)
	}
	return columns, hasSubset, onlySubset
}

// canonicalColumnSubset validates a column subset against the table and returns it sorted and
// de-duplicated, so equal subsets share one cached statement.
func (t *baseManagerImpl[T]) canonicalColumnSubset(columns []string) ([]string, error) {
	if len(columns) == 0 {
		return nil, fmt.Errorf("%w: no columns named for %s", ErrInvalidColumnSubset, t.Name)
	}
	for _, name := range columns {
		if !t.nonKeyColumnSet[name] {
			return nil, fmt.Errorf("%w: %q on %s", ErrInvalidColumnSubset, name, t.Name)
		}
	}
	return slices.Compact(slices.Sorted(slices.Values(columns))), nil
}

// subsetStatement returns the cached statement writing exactly the given canonical columns
func (t *baseManagerImpl[T]) subsetStatement(kind writeKind, columns []string) *subsetStatement {
	key := string(kind) + "\x00" + strings.Join(columns, ",")
	if cached, ok := t.subsetStmts.Load(key); ok {
		return cached.(*subsetStatement)
	}

	builder := qb.Update(t.qualifiedTableName).
		Set(columns...).
		Where(t.allKeyPredicates...)
	if kind == writeKindUpdate {
		builder = builder.Existing()
	}
	stmt, names := builder.ToCql()

	cached, _ := t.subsetStmts.LoadOrStore(key, &subsetStatement{stmt: stmt, names: names})
	return cached.(*subsetStatement)
}
