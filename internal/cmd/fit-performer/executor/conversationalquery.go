package executor

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/sirupsen/logrus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/couchbase/gocb/v2"

	"github.com/couchbase/gocb/v2/internal/cmd/fit-performer/helpers"
	"github.com/couchbase/gocb/v2/internal/cmd/fit-performer/protocol/run"
	"github.com/couchbase/gocb/v2/internal/cmd/fit-performer/protocol/sdk"
	"github.com/couchbase/gocb/v2/internal/cmd/fit-performer/protocol/sdk/cluster/conversationalquery"
	"github.com/couchbase/gocb/v2/internal/cmd/fit-performer/protocol/sdk/query"
	"github.com/couchbase/gocb/v2/internal/cmd/fit-performer/protocol/shared"
	"github.com/couchbase/gocb/v2/internal/cmd/fit-performer/sender"
)

func (e *Executor) handleConversationalQueryCommand(command *conversationalquery.Command, sender sender.ResultSender, returnResult bool) (bool, error) {
	result := &run.Result{
		Initiated: timestamppb.Now(),
	}

	var protoRes *conversationalquery.Result
	var start time.Time
	var err error
	switch op := command.Command.(type) {
	case *conversationalquery.Command_Query:
		opts, optsErr := e.conversationalQueryOptions(op.Query.Options)
		if optsErr != nil {
			return false, optsErr
		}

		start = time.Now()
		var res *gocb.ConversationalResult
		res, err = e.conn.Cluster().ConversationalQuery().Query(op.Query.Prompt, conversationalKeyspaces(op.Query.Keyspaces), opts)
		if err == nil {
			protoRes, err = conversationalResultToProto(op.Query.ContentAs, res, returnResult)
		}
	case *conversationalquery.Command_BeginChat:
		opts, optsErr := e.conversationalBeginChatOptions(op.BeginChat.Options)
		if optsErr != nil {
			return false, optsErr
		}

		start = time.Now()
		var chat *gocb.ConversationalQueryChat
		chat, err = e.conn.Cluster().ConversationalQuery().BeginChat(conversationalKeyspaces(op.BeginChat.Keyspaces), opts)
		if err == nil {
			e.conn.StoreChat(op.BeginChat.ChatRef, chat)
			protoRes, err = conversationalHandleResult(chat)
		}
	case *conversationalquery.Command_AttachChat:
		opts, optsErr := conversationalAttachChatOptions(op.AttachChat.Options)
		if optsErr != nil {
			return false, optsErr
		}

		start = time.Now()
		var handle gocb.ConversationalQueryChatHandle
		handle, err = gocb.ConversationalQueryChatHandleFromJSON([]byte(op.AttachChat.HandleJson))
		if err == nil {
			var chat *gocb.ConversationalQueryChat
			chat, err = e.conn.Cluster().ConversationalQuery().AttachChat(handle, opts)
			if err == nil {
				e.conn.StoreChat(op.AttachChat.ChatRef, chat)
				protoRes, err = conversationalHandleResult(chat)
			}
		}
	case *conversationalquery.Command_Chat:
		chat, ok := e.conn.Chat(op.Chat.ChatRef)
		if !ok {
			return false, status.Errorf(codes.InvalidArgument, "unknown chat ref: %s", op.Chat.ChatRef)
		}

		start, protoRes, err = e.handleConversationalChatCommand(chat, op.Chat, returnResult)
		if start.IsZero() {
			// The command was invalid, rather than failing in the SDK.
			return false, err
		}
	default:
		return false, status.Error(codes.Unimplemented, "unknown conversational query command type")
	}

	if err != nil {
		e.sendSDKError(err, sender, start)
		return false, nil
	}

	result.ElapsedNanos = time.Since(start).Nanoseconds()
	if returnResult && protoRes != nil {
		result.Result = &run.Result_Sdk{
			Sdk: &sdk.Result{
				Result: &sdk.Result_ConversationalQueryResult{
					ConversationalQueryResult: protoRes,
				},
			},
		}
	} else {
		result.Result = e.makeSuccessResult()
	}

	sender.Send(result)
	return true, nil
}

// handleConversationalChatCommand returns a zero start time if the command is invalid.
func (e *Executor) handleConversationalChatCommand(chat *gocb.ConversationalQueryChat, command *conversationalquery.ChatCommand,
	returnResult bool) (time.Time, *conversationalquery.Result, error) {
	switch op := command.Command.(type) {
	case *conversationalquery.ChatCommand_Ask:
		opts, err := e.conversationalAskOptions(op.Ask.Options)
		if err != nil {
			return time.Time{}, nil, err
		}

		start := time.Now()
		res, err := chat.Ask(op.Ask.Prompt, opts)
		if err != nil {
			return start, nil, err
		}

		protoRes, err := conversationalResultToProto(op.Ask.ContentAs, res, returnResult)
		return start, protoRes, err
	case *conversationalquery.ChatCommand_Pause:
		opts := &gocb.ConversationalPauseOptions{
			Timeout: time.Duration(op.Pause.GetOptions().GetTimeoutMillis()) * time.Millisecond,
		}
		if op.Pause.Options != nil {
			opts.Summarize = conversationalOption(op.Pause.Options.Summarize, gocb.ConversationalSummarizeOff, gocb.ConversationalSummarizeOn)
		}
		parent, err := e.parentSpan(op.Pause.GetOptions().GetParentSpanId())
		if err != nil {
			return time.Time{}, nil, err
		}
		opts.ParentSpan = parent

		start := time.Now()
		meta, err := chat.Pause(opts)
		return conversationalMetaDataResult(start, meta, err)
	case *conversationalquery.ChatCommand_Resume:
		opts := &gocb.ConversationalResumeOptions{
			Timeout: time.Duration(op.Resume.GetOptions().GetTimeoutMillis()) * time.Millisecond,
		}
		parent, err := e.parentSpan(op.Resume.GetOptions().GetParentSpanId())
		if err != nil {
			return time.Time{}, nil, err
		}
		opts.ParentSpan = parent

		start := time.Now()
		meta, err := chat.Resume(opts)
		return conversationalMetaDataResult(start, meta, err)
	case *conversationalquery.ChatCommand_End:
		opts := &gocb.ConversationalEndOptions{
			Timeout: time.Duration(op.End.GetOptions().GetTimeoutMillis()) * time.Millisecond,
		}
		parent, err := e.parentSpan(op.End.GetOptions().GetParentSpanId())
		if err != nil {
			return time.Time{}, nil, err
		}
		opts.ParentSpan = parent

		start := time.Now()
		meta, err := chat.End(opts)
		return conversationalMetaDataResult(start, meta, err)
	case *conversationalquery.ChatCommand_Handle:
		start := time.Now()
		protoRes, err := conversationalHandleResult(chat)
		return start, protoRes, err
	default:
		return time.Time{}, nil, status.Error(codes.Unimplemented, "unknown conversational query chat command type")
	}
}

func conversationalHandleResult(chat *gocb.ConversationalQueryChat) (*conversationalquery.Result, error) {
	handle, err := chat.Handle()
	if err != nil {
		return nil, err
	}

	handleJSON, err := json.Marshal(handle)
	if err != nil {
		return nil, err
	}

	return &conversationalquery.Result{
		Result: &conversationalquery.Result_HandleJson{HandleJson: string(handleJSON)},
	}, nil
}

func conversationalKeyspaces(collections []*shared.Collection) []gocb.ConversationalKeyspace {
	keyspaces := make([]gocb.ConversationalKeyspace, len(collections))
	for i, collection := range collections {
		keyspaces[i] = gocb.ConversationalKeyspace{
			BucketName:     collection.BucketName,
			ScopeName:      collection.ScopeName,
			CollectionName: collection.CollectionName,
		}
	}

	return keyspaces
}

func conversationalModelOptions(model *conversationalquery.ModelOptions) (*gocb.ConversationalModelOptions, error) {
	if model == nil {
		return nil, nil
	}

	raw, err := conversationalRawValues(model.Raw)
	if err != nil {
		return nil, err
	}

	return &gocb.ConversationalModelOptions{
		Provider:         model.GetProvider(),
		Name:             model.GetName(),
		Endpoint:         model.GetEndpoint(),
		OutputTokenLimit: uint32(model.GetOutputTokenLimit()),
		Moderation:       conversationalOption(model.Moderation, gocb.ConversationalModerationOff, gocb.ConversationalModerationOn),
		Raw:              raw,
	}, nil
}

func conversationalModelCredential(credential *conversationalquery.ModelCredential) (gocb.ConversationalModelCredential, error) {
	if credential == nil {
		return nil, nil
	}

	switch c := credential.Credential.(type) {
	case *conversationalquery.ModelCredential_Capella:
		return gocb.ConversationalCapellaModelCredential{
			Email:          c.Capella.GetEmail(),
			Password:       c.Capella.GetPassword(),
			OrganizationID: c.Capella.GetOrganizationId(),
		}, nil
	case *conversationalquery.ModelCredential_CredentialStore:
		return gocb.ConversationalCredentialStoreModelCredential{CredentialName: c.CredentialStore}, nil
	case *conversationalquery.ModelCredential_ApiKey:
		return gocb.ConversationalAPIKeyModelCredential{Key: c.ApiKey}, nil
	default:
		return nil, status.Error(codes.Unimplemented, "unknown model credential type")
	}
}

func conversationalOutput(output *conversationalquery.ConversationalQueryOutput) (gocb.ConversationalOutput, error) {
	if output == nil {
		return 0, nil
	}

	switch *output {
	case conversationalquery.ConversationalQueryOutput_SQLPP:
		return gocb.ConversationalOutputSqlpp, nil
	case conversationalquery.ConversationalQueryOutput_FTS_SQLPP:
		return gocb.ConversationalOutputFtsSqlpp, nil
	case conversationalquery.ConversationalQueryOutput_JS_UDF:
		return gocb.ConversationalOutputJsUdf, nil
	default:
		return 0, status.Errorf(codes.InvalidArgument, "unknown conversational query output: %v", *output)
	}
}

// conversationalOption converts an optional bool to an option that is either not set, off or on.
func conversationalOption[T any](value *bool, off, on T) T {
	var notSet T
	if value == nil {
		return notSet
	}
	if *value {
		return on
	}

	return off
}

func conversationalRawValues(values map[string]string) (map[string]interface{}, error) {
	if values == nil {
		return nil, nil
	}

	raw := make(map[string]interface{}, len(values))
	for key, value := range values {
		if !json.Valid([]byte(value)) {
			return nil, status.Errorf(codes.InvalidArgument, "raw value for %s is not JSON", key)
		}
		raw[key] = json.RawMessage(value)
	}

	return raw, nil
}

func (e *Executor) conversationalQueryOptions(opts *conversationalquery.ConversationalQueryOptions) (*gocb.ConversationalQueryOptions, error) {
	if opts == nil {
		return nil, nil
	}

	model, err := conversationalModelOptions(opts.Model)
	if err != nil {
		return nil, err
	}
	credential, err := conversationalModelCredential(opts.Credential)
	if err != nil {
		return nil, err
	}
	output, err := conversationalOutput(opts.Output)
	if err != nil {
		return nil, err
	}
	scanConsistency, err := helpers.ScanConsistencyToGocb(opts.ScanConsistency)
	if err != nil {
		return nil, err
	}
	consistentWith, err := helpers.ProtoMutationStateToGocb(opts.ConsistentWith)
	if err != nil {
		return nil, err
	}
	raw, err := conversationalRawValues(opts.RawParameters)
	if err != nil {
		return nil, err
	}
	parent, err := e.parentSpan(opts.GetParentSpanId())
	if err != nil {
		return nil, err
	}

	return &gocb.ConversationalQueryOptions{
		Model:           model,
		Credential:      credential,
		Hint:            opts.GetHint(),
		Execute:         conversationalOption(opts.Execute, gocb.ConversationalExecuteOff, gocb.ConversationalExecuteOn),
		Output:          output,
		UseKnowledge:    conversationalOption(opts.UseKnowledge, gocb.ConversationalUseKnowledgeOff, gocb.ConversationalUseKnowledgeOn),
		ScanConsistency: scanConsistency,
		ConsistentWith:  consistentWith,
		ScanWait:        time.Duration(opts.GetScanWaitMillis()) * time.Millisecond,
		UseReplica:      conversationalOption(opts.UseReplica, gocb.QueryUseReplicaLevelOff, gocb.QueryUseReplicaLevelOn),
		ClientContextID: opts.GetClientContextId(),
		Metrics:         opts.GetMetrics(),
		Profile:         gocb.QueryProfileMode(opts.GetProfile()),
		Raw:             raw,
		Timeout:         time.Duration(opts.GetTimeoutMillis()) * time.Millisecond,
		ParentSpan:      parent,
	}, nil
}

func (e *Executor) conversationalBeginChatOptions(opts *conversationalquery.BeginChatOptions) (*gocb.ConversationalBeginChatOptions, error) {
	if opts == nil {
		return nil, nil
	}

	model, err := conversationalModelOptions(opts.Model)
	if err != nil {
		return nil, err
	}
	credential, err := conversationalModelCredential(opts.Credential)
	if err != nil {
		return nil, err
	}
	parent, err := e.parentSpan(opts.GetParentSpanId())
	if err != nil {
		return nil, err
	}

	return &gocb.ConversationalBeginChatOptions{
		Model:             model,
		Credential:        credential,
		InactivityTimeout: time.Duration(opts.GetInactivityTimeoutMillis()) * time.Millisecond,
		UseKnowledge:      conversationalOption(opts.UseKnowledge, gocb.ConversationalUseKnowledgeOff, gocb.ConversationalUseKnowledgeOn),
		Timeout:           time.Duration(opts.GetTimeoutMillis()) * time.Millisecond,
		ParentSpan:        parent,
	}, nil
}

func conversationalAttachChatOptions(opts *conversationalquery.AttachChatOptions) (*gocb.ConversationalAttachChatOptions, error) {
	if opts == nil {
		return nil, nil
	}

	model, err := conversationalModelOptions(opts.Model)
	if err != nil {
		return nil, err
	}
	credential, err := conversationalModelCredential(opts.Credential)
	if err != nil {
		return nil, err
	}

	return &gocb.ConversationalAttachChatOptions{
		Model:      model,
		Credential: credential,
	}, nil
}

func (e *Executor) conversationalAskOptions(opts *conversationalquery.AskOptions) (*gocb.ConversationalAskOptions, error) {
	if opts == nil {
		return nil, nil
	}

	output, err := conversationalOutput(opts.Output)
	if err != nil {
		return nil, err
	}
	scanConsistency, err := helpers.ScanConsistencyToGocb(opts.ScanConsistency)
	if err != nil {
		return nil, err
	}
	consistentWith, err := helpers.ProtoMutationStateToGocb(opts.ConsistentWith)
	if err != nil {
		return nil, err
	}
	raw, err := conversationalRawValues(opts.RawParameters)
	if err != nil {
		return nil, err
	}
	parent, err := e.parentSpan(opts.GetParentSpanId())
	if err != nil {
		return nil, err
	}

	return &gocb.ConversationalAskOptions{
		Hint:            opts.GetHint(),
		Execute:         conversationalOption(opts.Execute, gocb.ConversationalExecuteOff, gocb.ConversationalExecuteOn),
		Output:          output,
		ScanConsistency: scanConsistency,
		ConsistentWith:  consistentWith,
		ScanWait:        time.Duration(opts.GetScanWaitMillis()) * time.Millisecond,
		UseReplica:      conversationalOption(opts.UseReplica, gocb.QueryUseReplicaLevelOff, gocb.QueryUseReplicaLevelOn),
		ClientContextID: opts.GetClientContextId(),
		Metrics:         opts.GetMetrics(),
		Profile:         gocb.QueryProfileMode(opts.GetProfile()),
		Raw:             raw,
		Timeout:         time.Duration(opts.GetTimeoutMillis()) * time.Millisecond,
		ParentSpan:      parent,
	}, nil
}

func conversationalResultToProto(contentAs *shared.ContentAs, res *gocb.ConversationalResult, returnResult bool) (*conversationalquery.Result, error) {
	if !returnResult {
		for res.Next() {
		}
		return nil, res.Close()
	}

	var allContent []*shared.ContentTypes
	for res.Next() {
		content, err := helpers.ParseContentAs(contentAs, func(content interface{}) error {
			return res.Row(&content)
		})
		if err != nil {
			// The remaining rows are not read, so close the result to release the stream.
			if closeErr := res.Close(); closeErr != nil {
				logrus.Warnf("failed to close conversational result: %v", closeErr)
			}
			return nil, err
		}

		allContent = append(allContent, content)
	}

	if err := res.Err(); err != nil {
		return nil, err
	}

	meta, err := res.MetaData()
	if err != nil {
		return nil, err
	}

	protoMeta, err := conversationalMetaDataToProto(meta)
	if err != nil {
		return nil, err
	}

	protoRes := &conversationalquery.ConversationalQueryResult{
		Content:  allContent,
		MetaData: protoMeta,
	}
	if statement := res.GeneratedStatement(); statement != "" {
		protoRes.GeneratedStatement = &statement
	}

	return &conversationalquery.Result{
		Result: &conversationalquery.Result_QueryResult{QueryResult: protoRes},
	}, nil
}

func conversationalMetaDataResult(start time.Time, meta *gocb.ConversationalMetaData, err error) (time.Time, *conversationalquery.Result, error) {
	if err != nil {
		return start, nil, err
	}

	protoMeta, err := conversationalMetaDataToProto(meta)
	if err != nil {
		return start, nil, err
	}

	return start, &conversationalquery.Result{
		Result: &conversationalquery.Result_MetaData{MetaData: protoMeta},
	}, nil
}

func conversationalMetaDataToProto(meta *gocb.ConversationalMetaData) (*conversationalquery.ConversationalQueryMetaData, error) {
	warnings := make([]*query.QueryWarning, len(meta.Warnings))
	for i, warning := range meta.Warnings {
		warnings[i] = &query.QueryWarning{
			Code:    int32(warning.Code),
			Message: warning.Message,
		}
	}

	protoMeta := &conversationalquery.ConversationalQueryMetaData{
		RequestId:                  meta.RequestID,
		ClientContextId:            meta.ClientContextID,
		Status:                     queryStatusToProto(meta.Status),
		Warnings:                   warnings,
		RequestTokens:              conversationalTokenUsageToProto(meta.RequestTokens),
		ChatTokens:                 conversationalTokenUsageToProto(meta.ChatTokens),
		GeneratedStatementExecuted: meta.GeneratedStatementExecuted,
	}

	if meta.Metrics.ElapsedTime > 0 {
		protoMeta.Metrics = &query.QueryMetrics{
			ElapsedTime:   durationpb.New(meta.Metrics.ElapsedTime),
			ExecutionTime: durationpb.New(meta.Metrics.ExecutionTime),
			SortCount:     meta.Metrics.SortCount,
			ResultCount:   meta.Metrics.ResultCount,
			ResultSize:    meta.Metrics.ResultSize,
			MutationCount: meta.Metrics.MutationCount,
			ErrorCount:    meta.Metrics.ErrorCount,
			WarningCount:  meta.Metrics.WarningCount,
		}
	}

	if meta.Profile != nil {
		profile, err := json.Marshal(meta.Profile)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal profile: %w", err)
		}
		protoMeta.Profile = profile
	}

	if meta.NaturalLanguageProcessingTime > 0 {
		protoMeta.NaturalLanguageProcessingTime = durationpb.New(meta.NaturalLanguageProcessingTime)
	}

	return protoMeta, nil
}

// conversationalTokenUsageToProto returns nil when no tokens were reported, the server only reports token usage when
// it is not all zero.
func conversationalTokenUsageToProto(usage gocb.ConversationalTokenUsage) *conversationalquery.TokenUsage {
	if usage == (gocb.ConversationalTokenUsage{}) {
		return nil
	}

	return &conversationalquery.TokenUsage{
		PromptTokens:     new(int64(usage.PromptTokens)),
		CompletionTokens: new(int64(usage.CompletionTokens)),
		TotalTokens:      new(int64(usage.TotalTokens)),
	}
}
