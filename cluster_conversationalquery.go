package gocb

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"sync/atomic"
	"time"
)

// ConversationalQuery runs natural language queries, either one at a time or as part of a chat.
type ConversationalQuery struct {
	controller *providerController[conversationalQueryProvider]
}

// ConversationalQuery returns a ConversationalQuery instance for executing natural language queries.
func (c *Cluster) ConversationalQuery() *ConversationalQuery {
	return &ConversationalQuery{
		controller: c.conversationalQueryController(),
	}
}

// Query generates a statement from the prompt for the given keyspaces and, unless disabled, executes it.
func (cq *ConversationalQuery) Query(prompt string, keyspaces []ConversationalKeyspace, opts *ConversationalQueryOptions) (*ConversationalResult, error) {
	return autoOpControl(cq.controller, "conversational_query",
		func(provider conversationalQueryProvider) (*ConversationalResult, error) {
			if opts == nil {
				opts = &ConversationalQueryOptions{}
			}

			return provider.Query(prompt, keyspaces, opts)
		})
}

// BeginChat begins a chat over the given keyspaces.
func (cq *ConversationalQuery) BeginChat(keyspaces []ConversationalKeyspace, opts *ConversationalBeginChatOptions) (*ConversationalQueryChat, error) {
	return autoOpControl(cq.controller, "conversational_query_begin_chat", func(provider conversationalQueryProvider) (*ConversationalQueryChat, error) {
		if opts == nil {
			opts = &ConversationalBeginChatOptions{}
		}

		modelParams, err := encodeConversationalModelParams(opts.Model, opts.Credential)
		if err != nil {
			return nil, err
		}

		handle, err := provider.BeginChat(keyspaces, opts)
		if err != nil {
			return nil, err
		}

		return newConversationalQueryChat(cq.controller, handle, modelParams), nil
	})
}

// AttachChat returns a chat for the chat identified by the handle, using the model and credential in the options. It
// does not contact the server. The handle does not contain the model or credential, so they must be given again, or
// later calls to Ask and Pause may fail.
func (cq *ConversationalQuery) AttachChat(handle ConversationalQueryChatHandle, opts *ConversationalAttachChatOptions) (*ConversationalQueryChat, error) {
	if opts == nil {
		opts = &ConversationalAttachChatOptions{}
	}

	// Fails when conversational query is not available, e.g. over couchbase2://, without contacting the server. This is
	// an active operation, so that the cluster cannot be closed while the provider is being created.
	if _, err := cq.controller.beginOp(); err != nil {
		return nil, err
	}
	defer cq.controller.MarkOpCompleted()

	if handle.chatID == "" {
		return nil, makeInvalidArgumentsError("chat handle must have a chat id")
	}

	modelParams, err := encodeConversationalModelParams(opts.Model, opts.Credential)
	if err != nil {
		return nil, err
	}

	return newConversationalQueryChat(cq.controller, handle, modelParams), nil
}

// ConversationalQueryChat is a chat, in which each prompt can refer to the earlier prompts and their results.
// Operations can be used concurrently but their order is not guaranteed, so Pause, Resume and End, and any other
// operations whose order matters, must not be used concurrently, including across chats attached to the same chat
// handle.
//
// A chat that is live is held by a single query node. When that node is not known or cannot be used, Ask, Pause and
// End fail with ErrConversationalChatCurrentlyUnavailable, an explicit Resume may recover the chat. Operations that
// fail with an ambiguous outcome must not be blindly retried.
type ConversationalQueryChat struct {
	controller  *providerController[conversationalQueryProvider]
	chatID      string
	modelParams encodedConversationalModelParams

	owner atomic.Value // string, the UUID of the node that owns this chat
	ended atomic.Bool
}

func newConversationalQueryChat(controller *providerController[conversationalQueryProvider], handle ConversationalQueryChatHandle,
	modelParams encodedConversationalModelParams) *ConversationalQueryChat {
	chat := &ConversationalQueryChat{
		controller:  controller,
		chatID:      handle.chatID,
		modelParams: modelParams,
	}
	chat.setOwner(handle.owner)

	return chat
}

// String returns a string representation of the chat, without the model and credential.
func (c *ConversationalQueryChat) String() string {
	return fmt.Sprintf("ConversationalQueryChat{ChatID: %q, Owner: %q}", c.chatID, c.currentOwner())
}

// GoString returns the same as String, so that the model and credential are also left out when formatted using %#v.
func (c *ConversationalQueryChat) GoString() string {
	return c.String()
}

func (c *ConversationalQueryChat) currentOwner() string {
	owner, ok := c.owner.Load().(string)
	if !ok {
		return ""
	}
	return owner
}

func (c *ConversationalQueryChat) setOwner(owner string) {
	c.owner.Store(owner)
}

func (c *ConversationalQueryChat) errIfEnded() error {
	if c.ended.Load() {
		return makeInvalidArgumentsError("chat has ended")
	}

	return nil
}

// Ask generates a statement from the prompt and, unless disabled, executes it.
func (c *ConversationalQueryChat) Ask(prompt string, opts *ConversationalAskOptions) (*ConversationalResult, error) {
	return autoOpControl(c.controller, "conversational_query_ask", func(provider conversationalQueryProvider) (*ConversationalResult, error) {
		if err := c.errIfEnded(); err != nil {
			return nil, err
		}

		if opts == nil {
			opts = &ConversationalAskOptions{}
		}

		return provider.Ask(c, prompt, opts)
	})
}

// Pause pauses the chat, persisting it so that it can be resumed later.
func (c *ConversationalQueryChat) Pause(opts *ConversationalPauseOptions) (*ConversationalMetaData, error) {
	return autoOpControl(c.controller, "conversational_query_pause", func(provider conversationalQueryProvider) (*ConversationalMetaData, error) {
		if err := c.errIfEnded(); err != nil {
			return nil, err
		}

		if opts == nil {
			opts = &ConversationalPauseOptions{}
		}

		return provider.Pause(c, opts)
	})
}

// Resume resumes a paused chat.
func (c *ConversationalQueryChat) Resume(opts *ConversationalResumeOptions) (*ConversationalMetaData, error) {
	return autoOpControl(c.controller, "conversational_query_resume", func(provider conversationalQueryProvider) (*ConversationalMetaData, error) {
		if err := c.errIfEnded(); err != nil {
			return nil, err
		}

		if opts == nil {
			opts = &ConversationalResumeOptions{}
		}

		return provider.Resume(c, opts)
	})
}

// End ends the chat. After it succeeds, no other operation can be used on this chat, and handles saved earlier can
// still be attached but cannot continue the chat. A paused chat must be resumed before it can be ended.
func (c *ConversationalQueryChat) End(opts *ConversationalEndOptions) (*ConversationalMetaData, error) {
	return autoOpControl(c.controller, "conversational_query_end", func(provider conversationalQueryProvider) (*ConversationalMetaData, error) {
		if err := c.errIfEnded(); err != nil {
			return nil, err
		}

		if opts == nil {
			opts = &ConversationalEndOptions{}
		}

		metaData, err := provider.End(c, opts)
		if err != nil {
			return nil, err
		}

		c.ended.Store(true)

		return metaData, nil
	})
}

// Handle returns a snapshot of the state needed to attach to this chat later, from the same cluster. It must be saved
// again after Pause and Resume.
func (c *ConversationalQueryChat) Handle() (ConversationalQueryChatHandle, error) {
	if err := c.errIfEnded(); err != nil {
		return ConversationalQueryChatHandle{}, err
	}

	return ConversationalQueryChatHandle{
		chatID: c.chatID,
		owner:  c.currentOwner(),
	}, nil
}

// ConversationalQueryChatHandle identifies a chat, for use with ConversationalQuery.AttachChat. It does not contain the
// model or credential. It can be saved using encoding/json and restored using ConversationalQueryChatHandleFromJSON.
type ConversationalQueryChatHandle struct {
	chatID string
	// owner is the node UUID of the node that the chat is on, empty if not known.
	owner string
}

type jsonConversationalQueryChatHandle struct {
	ChatID string  `json:"chatId"`
	Owner  *string `json:"owner"`
}

// MarshalJSON implements the json.Marshaler interface.
func (h ConversationalQueryChatHandle) MarshalJSON() ([]byte, error) {
	jsonHandle := jsonConversationalQueryChatHandle{
		ChatID: h.chatID,
	}
	if h.owner != "" {
		jsonHandle.Owner = &h.owner
	}

	return json.Marshal(jsonHandle)
}

// ConversationalQueryChatHandleFromJSON restores a chat handle saved using encoding/json. It fails with
// ErrInvalidArgument if data is not a valid chat handle, including when it is not valid JSON.
func ConversationalQueryChatHandleFromJSON(data []byte) (ConversationalQueryChatHandle, error) {
	var handle ConversationalQueryChatHandle
	if err := handle.UnmarshalJSON(data); err != nil {
		return ConversationalQueryChatHandle{}, err
	}

	return handle, nil
}

// UnmarshalJSON implements the json.Unmarshaler interface. It fails with ErrInvalidArgument if the JSON is not a valid
// chat handle.
func (h *ConversationalQueryChatHandle) UnmarshalJSON(data []byte) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil || fields == nil {
		return makeInvalidArgumentsError("chat handle must be a JSON object")
	}

	rawChatID, ok := fields["chatId"]
	if !ok {
		return makeInvalidArgumentsError("chat handle is missing chatId")
	}
	var chatID string
	if bytes.Equal(rawChatID, []byte("null")) || json.Unmarshal(rawChatID, &chatID) != nil || chatID == "" {
		return makeInvalidArgumentsError("chat handle chatId must be a non-empty string")
	}

	rawOwner, ok := fields["owner"]
	if !ok {
		return makeInvalidArgumentsError("chat handle is missing owner")
	}
	var owner *string
	if err := json.Unmarshal(rawOwner, &owner); err != nil {
		return makeInvalidArgumentsError("chat handle owner must be a string or null")
	}

	h.chatID = chatID
	h.owner = ""
	if owner != nil {
		h.owner = *owner
	}

	return nil
}

// ConversationalKeyspace identifies a collection that a conversational query can use.
type ConversationalKeyspace struct {
	BucketName     string
	ScopeName      string
	CollectionName string
}

// ConversationalKeyspaceFromCollection creates a conversational query keyspace for the given collection.
func ConversationalKeyspaceFromCollection(collection *Collection) ConversationalKeyspace {
	return ConversationalKeyspace{
		BucketName:     collection.bucketName(),
		ScopeName:      collection.ScopeName(),
		CollectionName: collection.Name(),
	}
}

// ConversationalResult allows access to the results of a conversational query.
type ConversationalResult struct {
	result             *QueryResult
	generatedStatement string
}

// Next assigns the next result from the results into the value pointer, returning whether the read was successful.
func (r *ConversationalResult) Next() bool {
	return r.result.Next()
}

// Row returns the contents of the current row.
func (r *ConversationalResult) Row(valuePtr interface{}) error {
	return r.result.Row(valuePtr)
}

// One assigns the first value from the results into the value pointer.
// It will close the results but not before iterating through all remaining
// results, as such this should only be used for very small resultsets - ideally
// of, at most, length 1.
func (r *ConversationalResult) One(valuePtr interface{}) error {
	err := r.result.One(valuePtr)
	// QueryResult.One does not check for an error after the rows, which takes precedence over its own result.
	if streamErr := r.result.Err(); streamErr != nil {
		return streamErr
	}

	return err
}

// Err returns any errors that have occurred on the stream.
func (r *ConversationalResult) Err() error {
	return r.result.Err()
}

// Close marks the results as closed, returning any errors that occurred during reading the results.
func (r *ConversationalResult) Close() error {
	return r.result.Close()
}

// GeneratedStatement returns the statement generated from the prompt, or an empty string if the response did not
// contain one. It is available without reading the rows.
func (r *ConversationalResult) GeneratedStatement() string {
	return r.generatedStatement
}

// MetaData returns any metadata that was available from this query. Note that
// the metadata will only be available once the object has been closed (either
// implicitly or explicitly).
func (r *ConversationalResult) MetaData() (*ConversationalMetaData, error) {
	if r.result.reader == nil {
		return nil, r.result.Err()
	}

	metaDataBytes, err := r.result.reader.MetaData()
	if err != nil {
		return nil, err
	}

	return parseConversationalMetaData(metaDataBytes)
}

func parseConversationalMetaData(metaDataBytes []byte) (*ConversationalMetaData, error) {
	var jsonResp jsonConversationalQueryResponse
	err := json.Unmarshal(metaDataBytes, &jsonResp)
	if err != nil {
		return nil, err
	}

	var metaData ConversationalMetaData
	err = metaData.fromData(jsonResp)
	if err != nil {
		return nil, err
	}

	return &metaData, nil
}

type jsonConversationalQueryMetrics struct {
	jsonQueryMetrics
	NaturalLanguageProcessingTime string `json:"naturalLanguageProcessingTime"`
	GeneratedStatementExecuted    *bool  `json:"generatedStatementExecuted"`
}

type jsonConversationalQueryResponse struct {
	jsonQueryResponse
	Metrics       *jsonConversationalQueryMetrics `json:"metrics,omitempty"`
	RequestTokens jsonConversationalTokenUsage    `json:"requestTokens"`
	ChatTokens    jsonConversationalTokenUsage    `json:"chatTokens"`
}

type jsonConversationalTokenUsage struct {
	PromptTokens     uint64 `json:"promptTokens"`
	CompletionTokens uint64 `json:"completionTokens"`
	TotalTokens      uint64 `json:"totalTokens"`
}

// ConversationalMetaData provides access to the metadata properties of a conversational query result.
type ConversationalMetaData struct {
	RequestID       string
	ClientContextID string
	Status          QueryStatus
	Warnings        []QueryWarning
	Metrics         QueryMetrics
	Profile         interface{}

	// RequestTokens are the model tokens used by this request.
	RequestTokens ConversationalTokenUsage

	// ChatTokens is the running total of tokens used in the chat, including this request.
	ChatTokens ConversationalTokenUsage

	// NaturalLanguageProcessingTime and GeneratedStatementExecuted are only reported when Metrics are enabled.
	NaturalLanguageProcessingTime time.Duration
	GeneratedStatementExecuted    *bool
}

func (meta *ConversationalMetaData) fromData(data jsonConversationalQueryResponse) error {
	if data.Metrics != nil {
		data.jsonQueryResponse.Metrics = &data.Metrics.jsonQueryMetrics
	}

	var queryMetaData QueryMetaData
	if err := queryMetaData.fromData(data.jsonQueryResponse); err != nil {
		return err
	}

	meta.RequestID = queryMetaData.RequestID
	meta.ClientContextID = queryMetaData.ClientContextID
	meta.Status = queryMetaData.Status
	meta.Warnings = queryMetaData.Warnings
	meta.Metrics = queryMetaData.Metrics
	meta.Profile = queryMetaData.Profile
	meta.RequestTokens = ConversationalTokenUsage(data.RequestTokens)
	meta.ChatTokens = ConversationalTokenUsage(data.ChatTokens)

	if data.Metrics != nil {
		meta.GeneratedStatementExecuted = data.Metrics.GeneratedStatementExecuted

		if data.Metrics.NaturalLanguageProcessingTime != "" {
			processingTime, err := time.ParseDuration(data.Metrics.NaturalLanguageProcessingTime)
			if err != nil {
				return err
			}
			meta.NaturalLanguageProcessingTime = processingTime
		}
	}

	return nil
}

// ConversationalTokenUsage contains the number of model tokens used.
type ConversationalTokenUsage struct {
	PromptTokens     uint64
	CompletionTokens uint64
	TotalTokens      uint64
}

// ConversationalOutput specifies the kind of statement that a conversational query generates.
type ConversationalOutput uint8

const (
	// ConversationalOutputSqlpp generates a SQL++ statement.
	ConversationalOutputSqlpp ConversationalOutput = iota + 1

	// ConversationalOutputFtsSqlpp generates a SQL++ statement that uses the search service.
	ConversationalOutputFtsSqlpp

	// ConversationalOutputJsUdf generates a JavaScript user-defined function.
	ConversationalOutputJsUdf
)

// ConversationalModelCredential is the credential used to access the model for a conversational query. It is one of
// ConversationalCapellaModelCredential, ConversationalCredentialStoreModelCredential or ConversationalAPIKeyModelCredential.
type ConversationalModelCredential interface {
	// conversationalModelParams returns the request parameters for the model and this credential.
	conversationalModelParams(model *ConversationalModelOptions) (map[string]interface{}, error)
}

// ConversationalCapellaModelCredential accesses the model through Capella, using Capella user credentials.
type ConversationalCapellaModelCredential struct {
	Email          string
	Password       string
	OrganizationID string
}

func (c ConversationalCapellaModelCredential) String() string {
	return fmt.Sprintf("ConversationalCapellaModelCredential{Email: %q, Password: <redacted>, OrganizationID: %q}",
		c.Email, c.OrganizationID)
}

func (c ConversationalCapellaModelCredential) GoString() string {
	return c.String()
}

// ConversationalCredentialStoreModelCredential accesses the model directly, using a credential held in the server's
// credential store.
type ConversationalCredentialStoreModelCredential struct {
	CredentialName string
}

// ConversationalAPIKeyModelCredential accesses the model directly, using a model provider API key.
type ConversationalAPIKeyModelCredential struct {
	Key string
}

func (c ConversationalAPIKeyModelCredential) String() string {
	return "ConversationalAPIKeyModelCredential{Key: <redacted>}"
}

func (c ConversationalAPIKeyModelCredential) GoString() string {
	return c.String()
}

// ConversationalExecute specifies whether the statement generated from the prompt is executed.
type ConversationalExecute uint

const (
	// ConversationalExecuteNotSet indicates to use the server's default.
	ConversationalExecuteNotSet ConversationalExecute = iota
	// ConversationalExecuteOff indicates to not execute the generated statement.
	ConversationalExecuteOff
	// ConversationalExecuteOn indicates to execute the generated statement.
	ConversationalExecuteOn
)

// ConversationalUseKnowledge specifies whether the server uses its knowledge base when generating statements.
type ConversationalUseKnowledge uint

const (
	// ConversationalUseKnowledgeNotSet indicates to use the server's default.
	ConversationalUseKnowledgeNotSet ConversationalUseKnowledge = iota
	// ConversationalUseKnowledgeOff indicates to not use the knowledge base.
	ConversationalUseKnowledgeOff
	// ConversationalUseKnowledgeOn indicates to use the knowledge base.
	ConversationalUseKnowledgeOn
)

// ConversationalModeration specifies whether the model provider moderates the prompt.
type ConversationalModeration uint

const (
	// ConversationalModerationNotSet indicates to use the server's default.
	ConversationalModerationNotSet ConversationalModeration = iota
	// ConversationalModerationOff indicates to disable moderation.
	ConversationalModerationOff
	// ConversationalModerationOn indicates to enable moderation.
	ConversationalModerationOn
)

// ConversationalSummarize specifies whether the server may use the model to summarize a chat before saving it.
type ConversationalSummarize uint

const (
	// ConversationalSummarizeNotSet indicates to use the server's default.
	ConversationalSummarizeNotSet ConversationalSummarize = iota
	// ConversationalSummarizeOff indicates to not summarize the chat.
	ConversationalSummarizeOff
	// ConversationalSummarizeOn indicates to summarize the chat.
	ConversationalSummarizeOn
)

// ConversationalModelOptions specifies the model used for a conversational query.
type ConversationalModelOptions struct {
	Provider         string
	Name             string
	Endpoint         string
	OutputTokenLimit uint32
	Moderation       ConversationalModeration

	// Raw provides a way to provide extra model configuration.
	Raw map[string]interface{}
}

func (o ConversationalModelOptions) String() string {
	return fmt.Sprintf("ConversationalModelOptions{Provider: %q, Name: %q, Endpoint: %q, OutputTokenLimit: %d, "+
		"Moderation: %d, Raw: <values redacted for keys %q>}",
		o.Provider, o.Name, o.Endpoint, o.OutputTokenLimit, o.Moderation, slices.Sorted(maps.Keys(o.Raw)))
}

func (o ConversationalModelOptions) GoString() string {
	return o.String()
}

// ConversationalQueryOptions are the options available to ConversationalQuery.Query.
type ConversationalQueryOptions struct {
	Model      *ConversationalModelOptions
	Credential ConversationalModelCredential
	Hint       string

	// Execute controls whether the generated statement is executed. Even with ConversationalExecuteOn, the statement
	// may not be executed, enable Metrics and check ConversationalMetaData.GeneratedStatementExecuted to find out. A
	// function generated using ConversationalOutputJsUdf must be created using an ordinary query.
	Execute      ConversationalExecute
	Output       ConversationalOutput
	UseKnowledge ConversationalUseKnowledge

	ScanConsistency QueryScanConsistency
	ConsistentWith  *MutationState
	ScanWait        time.Duration
	UseReplica      QueryUseReplicaLevel
	ClientContextID string
	Metrics         bool
	Profile         QueryProfileMode

	// Raw provides a way to provide extra parameters in the request body for the query.
	Raw map[string]interface{}

	Timeout       time.Duration
	RetryStrategy RetryStrategy
	ParentSpan    RequestSpan

	// Using a deadlined Context alongside a Timeout will cause the shorter of the two to cause cancellation, this
	// also applies to global level timeouts.
	// UNCOMMITTED: This API may change in the future.
	Context context.Context
}

// ConversationalBeginChatOptions are the options available to ConversationalQuery.BeginChat.
type ConversationalBeginChatOptions struct {
	// Model is used by the requests of the chat, it is not sent when the chat begins.
	Model *ConversationalModelOptions

	// Credential is used by the requests of the chat, it is not sent when the chat begins.
	Credential ConversationalModelCredential

	// InactivityTimeout is how long the chat can be inactive before the server ends it, sent in whole seconds,
	// rounded up. The server's default and minimum is currently one hour, it rejects lower values with
	// ErrInvalidArgument.
	InactivityTimeout time.Duration
	UseKnowledge      ConversationalUseKnowledge

	Timeout       time.Duration
	RetryStrategy RetryStrategy
	ParentSpan    RequestSpan

	// Using a deadlined Context alongside a Timeout will cause the shorter of the two to cause cancellation, this
	// also applies to global level timeouts.
	// UNCOMMITTED: This API may change in the future.
	Context context.Context
}

// ConversationalAttachChatOptions are the options available to ConversationalQuery.AttachChat.
type ConversationalAttachChatOptions struct {
	Model      *ConversationalModelOptions
	Credential ConversationalModelCredential
}

// ConversationalAskOptions are the options available to ConversationalQueryChat.Ask.
type ConversationalAskOptions struct {
	Hint string

	// Execute controls whether the generated statement is executed. Even with ConversationalExecuteOn, the statement
	// may not be executed, enable Metrics and check ConversationalMetaData.GeneratedStatementExecuted to find out. A
	// function generated using ConversationalOutputJsUdf must be created using an ordinary query.
	Execute ConversationalExecute
	Output  ConversationalOutput

	ScanConsistency QueryScanConsistency
	ConsistentWith  *MutationState
	ScanWait        time.Duration
	UseReplica      QueryUseReplicaLevel
	ClientContextID string
	Metrics         bool
	Profile         QueryProfileMode

	// Raw provides a way to provide extra parameters in the request body for the query. It must not contain readonly,
	// as that would allow an ask that may already have been sent to be retried.
	Raw map[string]interface{}

	Timeout       time.Duration
	RetryStrategy RetryStrategy
	ParentSpan    RequestSpan

	// Using a deadlined Context alongside a Timeout will cause the shorter of the two to cause cancellation, this
	// also applies to global level timeouts.
	// UNCOMMITTED: This API may change in the future.
	Context context.Context
}

// ConversationalPauseOptions are the options available to ConversationalQueryChat.Pause.
type ConversationalPauseOptions struct {
	// Summarize controls whether the server may use the model to summarize the chat before saving it. With
	// ConversationalSummarizeOff, the model and credential are not sent.
	Summarize ConversationalSummarize

	Timeout       time.Duration
	RetryStrategy RetryStrategy
	ParentSpan    RequestSpan

	// Using a deadlined Context alongside a Timeout will cause the shorter of the two to cause cancellation, this
	// also applies to global level timeouts.
	// UNCOMMITTED: This API may change in the future.
	Context context.Context
}

// ConversationalResumeOptions are the options available to ConversationalQueryChat.Resume.
type ConversationalResumeOptions struct {
	Timeout       time.Duration
	RetryStrategy RetryStrategy
	ParentSpan    RequestSpan

	// Using a deadlined Context alongside a Timeout will cause the shorter of the two to cause cancellation, this
	// also applies to global level timeouts.
	// UNCOMMITTED: This API may change in the future.
	Context context.Context
}

// ConversationalEndOptions are the options available to ConversationalQueryChat.End.
type ConversationalEndOptions struct {
	Timeout       time.Duration
	RetryStrategy RetryStrategy
	ParentSpan    RequestSpan

	// Using a deadlined Context alongside a Timeout will cause the shorter of the two to cause cancellation, this
	// also applies to global level timeouts.
	// UNCOMMITTED: This API may change in the future.
	Context context.Context
}
