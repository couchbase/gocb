package gocb

import "encoding/json"

type queryProvider interface {
	Query(statement string, s *Scope, opts *QueryOptions) (*QueryResult, error)
}

type queryRowReader interface {
	NextRow() []byte
	Err() error
	MetaData() ([]byte, error)
	Close() error
	PreparedName() (string, error)
	Endpoint() string
	// NodeUUID returns the node UUID of the node that the request was sent to.
	NodeUUID() string
	// EarlyMetadata returns a response attribute that precedes the rows, it must be called before reading the rows.
	EarlyMetadata(key string) json.RawMessage
}
