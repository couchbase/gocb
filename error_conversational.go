package gocb

import (
	"encoding/json"
)

// ConversationalChatError is returned when a conversational query chat operation fails with
// ErrConversationalChatCurrentlyUnavailable.
// UNCOMMITTED: This API may change in the future.
type ConversationalChatError struct {
	InnerError error  `json:"-"`
	ChatID     string `json:"chat_id"`
	Owner      string `json:"owner,omitempty"`
	Operation  string `json:"operation"`
}

// MarshalJSON implements the Marshaler interface.
func (e ConversationalChatError) MarshalJSON() ([]byte, error) {
	var innerError string
	if e.InnerError != nil {
		innerError = e.InnerError.Error()
	}
	return json.Marshal(struct {
		InnerError string `json:"msg,omitempty"`
		ChatID     string `json:"chat_id"`
		Owner      string `json:"owner,omitempty"`
		Operation  string `json:"operation"`
	}{
		InnerError: innerError,
		ChatID:     e.ChatID,
		Owner:      e.Owner,
		Operation:  e.Operation,
	})
}

// Error returns the string representation of this error.
func (e ConversationalChatError) Error() string {
	errBytes, serErr := json.Marshal(struct {
		InnerError error  `json:"-"`
		ChatID     string `json:"chat_id"`
		Owner      string `json:"owner,omitempty"`
		Operation  string `json:"operation"`
	}{
		InnerError: e.InnerError,
		ChatID:     e.ChatID,
		Owner:      e.Owner,
		Operation:  e.Operation,
	})
	if serErr != nil {
		logErrorf("failed to serialize error to json: %s", serErr.Error())
	}

	return e.InnerError.Error() + " | " + string(errBytes)
}

// Unwrap returns the underlying cause for this error.
func (e ConversationalChatError) Unwrap() error {
	return e.InnerError
}
