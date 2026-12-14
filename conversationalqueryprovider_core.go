package gocb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"strings"
	"time"

	"github.com/couchbase/gocbcore/v10"
)

type conversationalQueryProviderCoreProvider interface {
	N1QLQuery(ctx context.Context, opts gocbcore.N1QLQueryOptions) (queryRowReader, error)
	QueryCapabilityStatus(capability gocbcore.QueryCapability) gocbcore.CapabilityStatus
}

type conversationalQueryProviderCore struct {
	provider conversationalQueryProviderCoreProvider

	retryStrategyWrapper *coreRetryStrategyWrapper
	timeouts             TimeoutsConfig
	tracer               *tracerWrapper
}

// conversationalChatOp identifies a chat operation that fails with ErrConversationalChatCurrentlyUnavailable when the
// node that holds the chat cannot be used.
type conversationalChatOp struct {
	chatID    string
	owner     string
	operation string
}

func (c *ConversationalQueryChat) newOp(operation string) *conversationalChatOp {
	return &conversationalChatOp{
		chatID:    c.chatID,
		owner:     c.currentOwner(),
		operation: operation,
	}
}

func (op *conversationalChatOp) unavailableError(inner error) error {
	return &ConversationalChatError{
		InnerError: inner,
		ChatID:     op.chatID,
		Owner:      op.owner,
		Operation:  op.operation,
	}
}

type conversationalRequest struct {
	ctx           context.Context
	span          *spanWrapper
	statement     string
	params        map[string]interface{}
	deadline      time.Time
	retryStrategy RetryStrategy

	nodeUUID            string
	requireNodeAffinity bool
}

func (p *conversationalQueryProviderCore) Query(prompt string, keyspaces []ConversationalKeyspace, opts *ConversationalQueryOptions) (*ConversationalResult, error) {
	if err := validateConversationalKeyspaces(keyspaces); err != nil {
		return nil, err
	}
	modelParams, err := encodeConversationalModelParams(opts.Model, opts.Credential)
	if err != nil {
		return nil, err
	}

	span := p.tracer.CreateOperationSpan(opts.ParentSpan, "conversational_query", serviceAttribValueQuery)
	defer span.End()

	with := map[string]interface{}{
		"keyspaces": conversationalKeyspacePaths(keyspaces),
	}
	if err := addConversationalOption(with, "knowledge", opts.UseKnowledge, ConversationalUseKnowledgeOff, ConversationalUseKnowledgeOn); err != nil {
		return nil, err
	}
	if err := addConversationalGenerationFields(with, opts.Hint, opts.Execute, opts.Output); err != nil {
		return nil, err
	}

	statement, err := conversationalUsingAIStatement(with, prompt)
	if err != nil {
		return nil, err
	}

	params, err := conversationalQueryParams(&QueryOptions{
		ScanConsistency: opts.ScanConsistency,
		ConsistentWith:  opts.ConsistentWith,
		ScanWait:        opts.ScanWait,
		UseReplica:      opts.UseReplica,
		ClientContextID: opts.ClientContextID,
		Metrics:         opts.Metrics,
		Profile:         opts.Profile,
		Raw:             opts.Raw,
	})
	if err != nil {
		return nil, err
	}
	// Set after the raw parameters, as the one-shot query must always be sent as read-only.
	params["readonly"] = true
	modelParams.addTo(params)

	reader, err := p.send(conversationalRequest{
		ctx:           opts.Context,
		span:          span,
		statement:     statement,
		params:        params,
		deadline:      p.deadline(opts.Timeout),
		retryStrategy: opts.RetryStrategy,
	})
	if err != nil {
		return nil, mapConversationalError(err, nil, true)
	}

	return newConversationalResult(reader, func(err error) error {
		return mapConversationalError(err, nil, true)
	}), nil
}

func (p *conversationalQueryProviderCore) BeginChat(keyspaces []ConversationalKeyspace, opts *ConversationalBeginChatOptions) (ConversationalQueryChatHandle, error) {
	// The model and credential are validated by ConversationalQuery.BeginChat, as they are not sent.
	if err := validateConversationalKeyspaces(keyspaces); err != nil {
		return ConversationalQueryChatHandle{}, err
	}
	if err := p.checkChatsSupported(); err != nil {
		return ConversationalQueryChatHandle{}, err
	}

	span := p.tracer.CreateOperationSpan(opts.ParentSpan, "conversational_query_begin_chat", serviceAttribValueQuery)
	defer span.End()

	with := map[string]interface{}{
		"keyspaces": conversationalKeyspacePaths(keyspaces),
	}
	if err := addConversationalOption(with, "knowledge", opts.UseKnowledge, ConversationalUseKnowledgeOff, ConversationalUseKnowledgeOn); err != nil {
		return ConversationalQueryChatHandle{}, err
	}
	if opts.InactivityTimeout != 0 {
		with["timeout"] = int64(math.Ceil(opts.InactivityTimeout.Seconds()))
	}

	statement, err := conversationalStatement("BEGIN CHAT", with)
	if err != nil {
		return ConversationalQueryChatHandle{}, err
	}

	params, err := conversationalQueryParams(&QueryOptions{})
	if err != nil {
		return ConversationalQueryChatHandle{}, err
	}

	reader, err := p.send(conversationalRequest{
		ctx:                 opts.Context,
		span:                span,
		statement:           statement,
		params:              params,
		deadline:            p.deadline(opts.Timeout),
		retryStrategy:       opts.RetryStrategy,
		requireNodeAffinity: true,
	})
	if err != nil {
		return ConversationalQueryChatHandle{}, mapConversationalError(err, nil, false)
	}

	metaDataBytes, err := drainConversationalReader(reader)
	if err != nil {
		return ConversationalQueryChatHandle{}, mapConversationalError(err, nil, false)
	}

	var resp struct {
		ChatID string `json:"chatId"`
	}
	if err := json.Unmarshal(metaDataBytes, &resp); err != nil || resp.ChatID == "" {
		return ConversationalQueryChatHandle{}, wrapError(ErrInternalServerFailure, "begin chat response did not contain a chat id")
	}

	return ConversationalQueryChatHandle{
		chatID: resp.ChatID,
		owner:  reader.NodeUUID(),
	}, nil
}

func (p *conversationalQueryProviderCore) Ask(chat *ConversationalQueryChat, prompt string, opts *ConversationalAskOptions) (*ConversationalResult, error) {
	// The query is retried as idempotent when readonly is true, and ASK must not be retried after it may have been sent.
	if _, ok := opts.Raw["readonly"]; ok {
		return nil, makeInvalidArgumentsError("ask Raw options must not contain readonly")
	}
	if err := p.checkChatsSupported(); err != nil {
		return nil, err
	}

	op := chat.newOp("conversational_query_ask")
	if op.owner == "" {
		return nil, op.unavailableError(errConversationalNoOwner())
	}

	span := p.tracer.CreateOperationSpan(opts.ParentSpan, "conversational_query_ask", serviceAttribValueQuery)
	defer span.End()

	with := map[string]interface{}{}
	if err := addConversationalGenerationFields(with, opts.Hint, opts.Execute, opts.Output); err != nil {
		return nil, err
	}

	statement, err := conversationalUsingAIStatement(with, prompt)
	if err != nil {
		return nil, err
	}

	params, err := conversationalQueryParams(&QueryOptions{
		ScanConsistency: opts.ScanConsistency,
		ConsistentWith:  opts.ConsistentWith,
		ScanWait:        opts.ScanWait,
		UseReplica:      opts.UseReplica,
		ClientContextID: opts.ClientContextID,
		Metrics:         opts.Metrics,
		Profile:         opts.Profile,
		Raw:             opts.Raw,
	})
	if err != nil {
		return nil, err
	}
	params["natural_chatid"] = chat.chatID
	chat.modelParams.addTo(params)

	reader, err := p.send(conversationalRequest{
		ctx:           opts.Context,
		span:          span,
		statement:     statement,
		params:        params,
		deadline:      p.deadline(opts.Timeout),
		retryStrategy: opts.RetryStrategy,
		nodeUUID:      op.owner,
	})
	if err != nil {
		return nil, mapConversationalError(err, op, false)
	}

	return newConversationalResult(reader, func(err error) error {
		return mapConversationalError(err, op, false)
	}), nil
}

func (p *conversationalQueryProviderCore) Pause(chat *ConversationalQueryChat, opts *ConversationalPauseOptions) (*ConversationalMetaData, error) {
	if err := p.checkChatsSupported(); err != nil {
		return nil, err
	}

	op := chat.newOp("conversational_query_pause")
	if op.owner == "" {
		return nil, op.unavailableError(errConversationalNoOwner())
	}

	span := p.tracer.CreateOperationSpan(opts.ParentSpan, "conversational_query_pause", serviceAttribValueQuery)
	defer span.End()

	with := map[string]interface{}{}
	if err := addConversationalOption(with, "summarize", opts.Summarize, ConversationalSummarizeOff, ConversationalSummarizeOn); err != nil {
		return nil, err
	}

	statement, err := conversationalStatement("PAUSE CHAT", with)
	if err != nil {
		return nil, err
	}

	params, err := conversationalQueryParams(&QueryOptions{})
	if err != nil {
		return nil, err
	}
	params["natural_chatid"] = chat.chatID
	if opts.Summarize != ConversationalSummarizeOff {
		chat.modelParams.addTo(params)
	}

	reader, err := p.send(conversationalRequest{
		ctx:           opts.Context,
		span:          span,
		statement:     statement,
		params:        params,
		deadline:      p.deadline(opts.Timeout),
		retryStrategy: opts.RetryStrategy,
		nodeUUID:      op.owner,
	})
	if err != nil {
		return nil, mapConversationalError(err, op, false)
	}

	metaDataBytes, err := drainConversationalReader(reader)
	if err != nil {
		return nil, mapConversationalError(err, op, false)
	}

	// A paused chat is not live on any node, it is restored to a node when resumed.
	chat.setOwner("")

	return parseConversationalMetaData(metaDataBytes)
}

func (p *conversationalQueryProviderCore) Resume(chat *ConversationalQueryChat, opts *ConversationalResumeOptions) (*ConversationalMetaData, error) {
	if err := p.checkChatsSupported(); err != nil {
		return nil, err
	}

	span := p.tracer.CreateOperationSpan(opts.ParentSpan, "conversational_query_resume", serviceAttribValueQuery)
	defer span.End()

	params, err := conversationalQueryParams(&QueryOptions{})
	if err != nil {
		return nil, err
	}
	params["natural_chatid"] = chat.chatID

	req := conversationalRequest{
		ctx:           opts.Context,
		span:          span,
		statement:     "RESUME CHAT",
		params:        params,
		deadline:      p.deadline(opts.Timeout),
		retryStrategy: opts.RetryStrategy,
	}

	// Resume is sent to the owner when it can be resolved, otherwise to any node that it can be routed to again.
	owner := chat.currentOwner()
	sentToOwner := false
	var reader queryRowReader
	if owner != "" {
		req.nodeUUID = owner
		reader, err = p.send(req)
		sentToOwner = !isConversationalOwnerUnresolvable(err)
	}
	if !sentToOwner {
		req.nodeUUID = ""
		req.requireNodeAffinity = true
		reader, err = p.send(req)
	}

	var metaDataBytes []byte
	if err == nil {
		metaDataBytes, err = drainConversationalReader(reader)
	}
	if err != nil {
		updateConversationalOwnerAfterFailedResume(chat, err, reader, sentToOwner)
		return nil, mapConversationalError(err, nil, false)
	}

	chat.setOwner(reader.NodeUUID())

	return parseConversationalMetaData(metaDataBytes)
}

func (p *conversationalQueryProviderCore) End(chat *ConversationalQueryChat, opts *ConversationalEndOptions) (*ConversationalMetaData, error) {
	if err := p.checkChatsSupported(); err != nil {
		return nil, err
	}

	op := chat.newOp("conversational_query_end")
	if op.owner == "" {
		return nil, op.unavailableError(errConversationalNoOwner())
	}

	span := p.tracer.CreateOperationSpan(opts.ParentSpan, "conversational_query_end", serviceAttribValueQuery)
	defer span.End()

	params, err := conversationalQueryParams(&QueryOptions{})
	if err != nil {
		return nil, err
	}
	params["natural_chatid"] = chat.chatID

	reader, err := p.send(conversationalRequest{
		ctx:           opts.Context,
		span:          span,
		statement:     "END CHAT",
		params:        params,
		deadline:      p.deadline(opts.Timeout),
		retryStrategy: opts.RetryStrategy,
		nodeUUID:      op.owner,
	})
	if err != nil {
		return nil, mapConversationalError(err, op, false)
	}

	metaDataBytes, err := drainConversationalReader(reader)
	if err != nil {
		return nil, mapConversationalError(err, op, false)
	}

	return parseConversationalMetaData(metaDataBytes)
}

func (p *conversationalQueryProviderCore) checkChatsSupported() error {
	if p.provider.QueryCapabilityStatus(gocbcore.QueryCapabilityConversationalQuery) == gocbcore.CapabilityStatusUnsupported {
		return wrapError(ErrFeatureNotAvailable, "conversational query chats are not supported by this cluster")
	}

	return nil
}

func (p *conversationalQueryProviderCore) deadline(timeout time.Duration) time.Time {
	if timeout == 0 {
		timeout = p.timeouts.QueryTimeout
	}

	return time.Now().Add(timeout)
}

// send sends the request, the span must not have the statement set as it contains the prompt.
func (p *conversationalQueryProviderCore) send(req conversationalRequest) (queryRowReader, error) {
	retryStrategy := p.retryStrategyWrapper
	if req.retryStrategy != nil {
		retryStrategy = newCoreRetryStrategyWrapper(req.retryStrategy)
	}

	req.params["statement"] = req.statement

	eSpan := p.tracer.CreateRequestEncodingSpan(req.span)
	payload, err := json.Marshal(req.params)
	eSpan.End()
	if err != nil {
		// The error is not wrapped, as it could contain the model credential.
		return nil, &QueryError{
			InnerError:      wrapError(ErrInvalidArgument, "failed to marshal query body"),
			Statement:       req.statement,
			ClientContextID: maybeGetQueryOption(req.params, "client_context_id"),
		}
	}

	return p.provider.N1QLQuery(req.ctx, gocbcore.N1QLQueryOptions{
		Payload:             payload,
		RetryStrategy:       retryStrategy,
		Deadline:            req.deadline,
		TraceContext:        req.span.Context(),
		NodeUUID:            req.nodeUUID,
		RequireNodeAffinity: req.requireNodeAffinity,
	})
}

func validateConversationalKeyspaces(keyspaces []ConversationalKeyspace) error {
	if len(keyspaces) == 0 {
		return makeInvalidArgumentsError("at least one keyspace must be specified")
	}
	for _, keyspace := range keyspaces {
		for _, name := range []string{keyspace.BucketName, keyspace.ScopeName, keyspace.CollectionName} {
			if name == "" {
				return makeInvalidArgumentsError("keyspace bucket, scope and collection names must not be empty")
			}
			if strings.Contains(name, "`") {
				return makeInvalidArgumentsError("keyspace bucket, scope and collection names must not contain backticks")
			}
		}
	}

	return nil
}

func conversationalKeyspacePaths(keyspaces []ConversationalKeyspace) []string {
	paths := make([]string, len(keyspaces))
	for i, keyspace := range keyspaces {
		paths[i] = fmt.Sprintf("`%s`.`%s`.`%s`", keyspace.BucketName, keyspace.ScopeName, keyspace.CollectionName)
	}

	return paths
}

// addConversationalOption adds an option that is either not set, off or on, only adding it when it is set.
func addConversationalOption[T comparable](options map[string]interface{}, key string, value, off, on T) error {
	var notSet T
	switch value {
	case notSet:
	case off:
		options[key] = false
	case on:
		options[key] = true
	default:
		return makeInvalidArgumentsError(fmt.Sprintf("unexpected %s option", key))
	}

	return nil
}

func addConversationalGenerationFields(with map[string]interface{}, hint string, execute ConversationalExecute, output ConversationalOutput) error {
	if hint != "" {
		with["hint"] = hint
	}
	if err := addConversationalOption(with, "execute", execute, ConversationalExecuteOff, ConversationalExecuteOn); err != nil {
		return err
	}

	switch output {
	case 0:
	case ConversationalOutputSqlpp:
		with["output"] = "SQL"
	case ConversationalOutputFtsSqlpp:
		with["output"] = "FTSSQL"
	case ConversationalOutputJsUdf:
		with["output"] = "JSUDF"
	default:
		return makeInvalidArgumentsError("unexpected output option")
	}

	return nil
}

// conversationalUsingAIStatement always includes the WITH clause, so that the prompt is never parsed as options.
func conversationalUsingAIStatement(with map[string]interface{}, prompt string) (string, error) {
	withBytes, err := json.Marshal(with)
	if err != nil {
		return "", wrapError(ErrInvalidArgument, "failed to marshal statement options")
	}

	return "USING AI WITH " + string(withBytes) + " " + prompt, nil
}

// conversationalStatement only includes the WITH clause if there are options.
func conversationalStatement(statement string, with map[string]interface{}) (string, error) {
	if len(with) == 0 {
		return statement, nil
	}

	withBytes, err := json.Marshal(with)
	if err != nil {
		return "", wrapError(ErrInvalidArgument, "failed to marshal statement options")
	}

	return statement + " WITH " + string(withBytes), nil
}

func conversationalQueryParams(opts *QueryOptions) (map[string]interface{}, error) {
	params, err := opts.toMap()
	if err != nil {
		return nil, &QueryError{
			InnerError:      wrapError(err, "failed to generate query options"),
			ClientContextID: opts.ClientContextID,
		}
	}

	return params, nil
}

// encodedConversationalModelParams are the encoded model and credential request parameters.
type encodedConversationalModelParams map[string]json.RawMessage

// encodeConversationalModelParams validates the model and credential, and encodes their request parameters. Encoding
// them captures the options, including the contents of Raw, so that later changes to them have no effect.
func encodeConversationalModelParams(model *ConversationalModelOptions, credential ConversationalModelCredential) (encodedConversationalModelParams, error) {
	if model != nil {
		for _, key := range []string{"cred_id", "api_key"} {
			if _, ok := model.Raw[key]; ok {
				return nil, makeInvalidArgumentsError(fmt.Sprintf("model Raw options must not contain %s, use Credential instead", key))
			}
		}
	}

	var params map[string]interface{}
	var err error
	if credential == nil {
		params, err = directConversationalModelParams(model, "", "")
	} else {
		params, err = credential.conversationalModelParams(model)
	}
	if err != nil {
		return nil, err
	}
	encoded := make(encodedConversationalModelParams, len(params))
	for key, value := range params {
		valueBytes, err := json.Marshal(value)
		if err != nil {
			// The error is not wrapped, as it could contain a Raw model option value.
			return nil, makeInvalidArgumentsError("failed to marshal model options")
		}
		encoded[key] = valueBytes
	}

	return encoded, nil
}

func (p encodedConversationalModelParams) addTo(params map[string]interface{}) {
	for key, value := range p {
		params[key] = value
	}
}

func (c ConversationalCapellaModelCredential) conversationalModelParams(model *ConversationalModelOptions) (map[string]interface{}, error) {
	params := map[string]interface{}{
		"natural_cred":  c.Email + ":" + c.Password,
		"natural_orgid": c.OrganizationID,
	}
	if model == nil {
		return params, nil
	}

	if model.Endpoint != "" || model.OutputTokenLimit != 0 || model.Moderation != ConversationalModerationNotSet || len(model.Raw) > 0 {
		return nil, makeInvalidArgumentsError("Endpoint, OutputTokenLimit, Moderation and Raw model options are not " +
			"supported with a Capella credential")
	}
	if model.Provider != "" {
		params["natural_vendor"] = model.Provider
	}
	if model.Name != "" {
		params["natural_model"] = model.Name
	}

	return params, nil
}

func (c ConversationalCredentialStoreModelCredential) conversationalModelParams(model *ConversationalModelOptions) (map[string]interface{}, error) {
	return directConversationalModelParams(model, "cred_id", c.CredentialName)
}

func (c ConversationalAPIKeyModelCredential) conversationalModelParams(model *ConversationalModelOptions) (map[string]interface{}, error) {
	return directConversationalModelParams(model, "api_key", c.Key)
}

// directConversationalModelParams returns the request parameters for the direct-provider path, which sends model
// requests directly from Query to the provider. The credential is added to the model configuration when credentialKey
// is set.
func directConversationalModelParams(model *ConversationalModelOptions, credentialKey, credentialValue string) (map[string]interface{}, error) {
	config := make(map[string]interface{})
	if model != nil {
		maps.Copy(config, model.Raw)
		if model.Provider != "" {
			config["provider"] = model.Provider
		}
		if model.Name != "" {
			config["model"] = model.Name
		}
		if model.Endpoint != "" {
			config["endpoint"] = model.Endpoint
		}
		if model.OutputTokenLimit != 0 {
			config["output_token_limit"] = model.OutputTokenLimit
		}
		if err := addConversationalOption(config, "moderation", model.Moderation, ConversationalModerationOff, ConversationalModerationOn); err != nil {
			return nil, err
		}
	}
	if credentialKey != "" {
		config[credentialKey] = credentialValue
	}

	params := make(map[string]interface{})
	if len(config) > 0 {
		params["natural_config"] = config
	}

	return params, nil
}

func newConversationalResult(reader queryRowReader, mapErr func(error) error) *ConversationalResult {
	// The generated statement must be read before the rows, as reading them can finish the response.
	var generatedStatement string
	if raw := reader.EarlyMetadata("generated_statement"); raw != nil {
		if err := json.Unmarshal(raw, &generatedStatement); err != nil {
			logDebugf("failed to parse generated statement: %v", err)
		}
	}

	return &ConversationalResult{
		result: newQueryResult(&conversationalQueryRowReaderErrorMapper{
			queryRowReader: reader,
			mapErr:         mapErr,
		}),
		generatedStatement: generatedStatement,
	}
}

type conversationalQueryRowReaderErrorMapper struct {
	queryRowReader
	mapErr func(error) error
}

func (r *conversationalQueryRowReaderErrorMapper) Err() error {
	if err := r.queryRowReader.Err(); err != nil {
		return r.mapErr(err)
	}

	return nil
}

func (r *conversationalQueryRowReaderErrorMapper) Close() error {
	if err := r.queryRowReader.Close(); err != nil {
		return r.mapErr(err)
	}

	return nil
}

// drainConversationalReader reads the response of a request that has no rows, returning its metadata.
func drainConversationalReader(reader queryRowReader) ([]byte, error) {
	for reader.NextRow() != nil {
		// The response has no rows.
	}

	if err := reader.Err(); err != nil {
		return nil, err
	}

	return reader.MetaData()
}

func errConversationalNoOwner() error {
	return wrapError(ErrConversationalChatCurrentlyUnavailable, "the node that holds the chat is not known")
}

// isConversationalOwnerUnresolvable reports whether the request failed before being sent because the owner's node
// UUID is not in the cluster config.
func isConversationalOwnerUnresolvable(err error) bool {
	return errors.Is(err, gocbcore.ErrInvalidServer)
}

func updateConversationalOwnerAfterFailedResume(chat *ConversationalQueryChat, err error, reader queryRowReader, sentToOwner bool) {
	var sentTo string
	var firstCode uint32
	hasResponse := false

	if coreErr, ok := errors.AsType[*gocbcore.N1QLError](err); ok {
		sentTo = coreErr.NodeUUID
		if len(coreErr.Errors) > 0 {
			hasResponse = true
			firstCode = coreErr.Errors[0].Code
		}
	} else if reader != nil {
		sentTo = reader.NodeUUID()
	}

	switch {
	case firstCode == 19255:
		// The chat is already live on the node.
		chat.setOwner(sentTo)
	case firstCode == 19243 && sentToOwner:
		// The owner could not restore the chat.
		chat.setOwner("")
	case !hasResponse && sentTo != "":
		// The outcome is unknown, so the chat may now be live on the node.
		chat.setOwner(sentTo)
	}
}

// mapConversationalError maps the errors that are specific to conversational query. op is only set for the
// operations that fail with ErrConversationalChatCurrentlyUnavailable.
func mapConversationalError(err error, op *conversationalChatOp, idempotent bool) error {
	var coreErr *gocbcore.N1QLError
	ok := errors.As(err, &coreErr)
	if !ok {
		return maybeEnhanceCoreQueryError(err)
	}

	inner := coreErr.InnerError
	if op != nil && errors.Is(inner, gocbcore.ErrInvalidServer) {
		inner = wrapError(ErrConversationalChatCurrentlyUnavailable, "the node that holds the chat is not in the cluster config")
	} else if !idempotent && len(coreErr.Errors) > 0 && coreErr.Errors[0].Code == 1080 {
		// A timeout reported by the query service is handled like a timeout after the request was sent.
		inner = ErrAmbiguousTimeout
	}
	chatUnavailable := op != nil && errors.Is(inner, ErrConversationalChatCurrentlyUnavailable)

	mappedErr := *coreErr
	mappedErr.InnerError = inner
	queryErr := maybeEnhanceCoreQueryError(&mappedErr)

	if chatUnavailable {
		return op.unavailableError(queryErr)
	}

	return queryErr
}
