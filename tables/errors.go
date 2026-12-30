package tables

import "errors"

// ErrPreconditionFailed indicates an IF predicate on an LWT was not satisfied
var ErrPreconditionFailed = errors.New("precondition failed for LWT operation")

// ErrNoSession indicates WithSession was given a nil session
var ErrNoSession = errors.New("no session supplied")

// ErrNoQueryTimeout indicates WithSession was given a non-positive query timeout
var ErrNoQueryTimeout = errors.New("query timeout must be positive")

// ErrSessionKeyspaceMismatch indicates a session given to WithSession defaults to a different keyspace
// than the manager is configured for
var ErrSessionKeyspaceMismatch = errors.New("session default keyspace does not match manager keyspace")

// ErrInvalidColumnSubset indicates a column-subset write named no columns, a key column, or a column
// the table specification does not declare
var ErrInvalidColumnSubset = errors.New("column subset must name non-key columns of the table")

// ErrBatchSpansPartitions indicates a batch write was given rows from more than one partition
var ErrBatchSpansPartitions = errors.New("batch rows must share one partition key")

// ErrUnroutableKeyspace indicates batches for a keyspace cannot be routed to replica nodes client-side
var ErrUnroutableKeyspace = errors.New("keyspace layout does not support client-side batch routing")
