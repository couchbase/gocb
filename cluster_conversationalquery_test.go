package gocb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	gocbcore "github.com/couchbase/gocbcore/v10"
)

type fakeConversationalRowReader struct {
	rows     [][]byte
	err      error
	meta     map[string]interface{}
	nodeUUID string
	finished bool
}

func (r *fakeConversationalRowReader) NextRow() []byte {
	if len(r.rows) == 0 {
		r.finished = true
		return nil
	}

	row := r.rows[0]
	r.rows = r.rows[1:]
	return row
}

func (r *fakeConversationalRowReader) Err() error {
	return r.err
}

func (r *fakeConversationalRowReader) MetaData() ([]byte, error) {
	return json.Marshal(r.meta)
}

func (r *fakeConversationalRowReader) Close() error {
	return r.err
}

func (r *fakeConversationalRowReader) PreparedName() (string, error) {
	return "", nil
}

func (r *fakeConversationalRowReader) Endpoint() string {
	return ""
}

func (r *fakeConversationalRowReader) NodeUUID() string {
	return r.nodeUUID
}

func (r *fakeConversationalRowReader) EarlyMetadata(key string) json.RawMessage {
	value, ok := r.meta[key]
	if r.finished || !ok {
		return nil
	}

	b, _ := json.Marshal(value)
	return b
}

type fakeConversationalResponse struct {
	reader *fakeConversationalRowReader
	err    error
}

type fakeConversationalCoreProvider struct {
	capability gocbcore.CapabilityStatus
	responses  []fakeConversationalResponse
	requests   []gocbcore.N1QLQueryOptions
}

func (p *fakeConversationalCoreProvider) N1QLQuery(_ context.Context, opts gocbcore.N1QLQueryOptions) (queryRowReader, error) {
	p.requests = append(p.requests, opts)
	if len(p.responses) == 0 {
		return nil, errors.New("unexpected request")
	}

	resp := p.responses[0]
	p.responses = p.responses[1:]
	if resp.err != nil {
		return nil, resp.err
	}

	return resp.reader, nil
}

func (p *fakeConversationalCoreProvider) QueryCapabilityStatus(gocbcore.QueryCapability) gocbcore.CapabilityStatus {
	return p.capability
}

func (p *fakeConversationalCoreProvider) respond(responses ...fakeConversationalResponse) {
	p.responses = append(p.responses, responses...)
}

func conversationalSuccess(nodeUUID string, meta map[string]interface{}, rows ...string) fakeConversationalResponse {
	if meta == nil {
		meta = map[string]interface{}{}
	}
	if _, ok := meta["status"]; !ok {
		meta["status"] = "success"
	}

	rowBytes := make([][]byte, len(rows))
	for i, row := range rows {
		rowBytes[i] = []byte(row)
	}

	return fakeConversationalResponse{
		reader: &fakeConversationalRowReader{rows: rowBytes, meta: meta, nodeUUID: nodeUUID},
	}
}

func conversationalQueryErr(nodeUUID string, codes ...uint32) *gocbcore.N1QLError {
	descs := make([]gocbcore.N1QLErrorDesc, len(codes))
	for i, code := range codes {
		descs[i] = gocbcore.N1QLErrorDesc{Code: code, Message: fmt.Sprintf("error %d", code)}
	}

	return &gocbcore.N1QLError{
		InnerError:       errors.New("query error"),
		Errors:           descs,
		NodeUUID:         nodeUUID,
		HTTPResponseCode: 500,
	}
}

func conversationalUnresolvableErr() *gocbcore.N1QLError {
	return &gocbcore.N1QLError{
		InnerError: fmt.Errorf("no endpoint found for node UUID: %w", gocbcore.ErrInvalidServer),
	}
}

func (suite *UnitTestSuite) conversationalQuery(core *fakeConversationalCoreProvider) *ConversationalQuery {
	if core.capability == gocbcore.CapabilityStatusUnknown {
		core.capability = gocbcore.CapabilityStatusSupported
	}

	provider := &conversationalQueryProviderCore{
		provider:             core,
		retryStrategyWrapper: newCoreRetryStrategyWrapper(NewBestEffortRetryStrategy(nil)),
		timeouts:             TimeoutsConfig{QueryTimeout: 75 * time.Second},
		tracer:               newTracerWrapper(&NoopTracer{}, ObservabilityConfig{}),
	}

	cli := new(mockConnectionManager)
	cli.On("getConversationalQueryProvider").Return(provider, nil)
	cli.On("getMeter").Return(nil)
	cli.On("MarkOpBeginning").Return(nil)
	cli.On("MarkOpCompleted").Return()

	return suite.newCluster(cli).ConversationalQuery()
}

func (suite *UnitTestSuite) conversationalPayload(opts gocbcore.N1QLQueryOptions) map[string]interface{} {
	var payload map[string]interface{}
	suite.Require().NoError(json.Unmarshal(opts.Payload, &payload))
	return payload
}

func (suite *UnitTestSuite) attachConversationalChat(cq *ConversationalQuery, owner string, opts *ConversationalAttachChatOptions) *ConversationalQueryChat {
	chat, err := cq.AttachChat(ConversationalQueryChatHandle{chatID: "chat1", owner: owner}, opts)
	suite.Require().NoError(err)
	return chat
}

func (suite *UnitTestSuite) assertConversationalOwner(chat *ConversationalQueryChat, expected string) {
	handle, err := chat.Handle()
	suite.Require().NoError(err)
	suite.Assert().Equal(expected, handle.owner)
}

func (suite *UnitTestSuite) TestConversationalQuery() {
	core := &fakeConversationalCoreProvider{}
	core.respond(conversationalSuccess("n1", map[string]interface{}{
		"generated_statement": "SELECT 1",
		"requestID":           "req1",
		"metrics": map[string]interface{}{
			"elapsedTime":                   "10ms",
			"resultCount":                   1,
			"naturalLanguageProcessingTime": "5ms",
			"generatedStatementExecuted":    true,
		},
		"requestTokens": map[string]interface{}{"promptTokens": 3, "completionTokens": 4, "totalTokens": 7},
	}, `{"a":1}`))
	cq := suite.conversationalQuery(core)

	result, err := cq.Query("Find hotels", []ConversationalKeyspace{{BucketName: "tenant.eu", ScopeName: "inventory", CollectionName: "hotel"}},
		&ConversationalQueryOptions{
			Model: &ConversationalModelOptions{
				Provider:         "openai",
				Name:             "gpt",
				Endpoint:         "https://example.com",
				OutputTokenLimit: 100,
				Moderation:       ConversationalModerationOn,
				Raw:              map[string]interface{}{"provider": "overridden", "extra": "x"},
			},
			Credential:   ConversationalAPIKeyModelCredential{Key: "secret"},
			Hint:         "use the hotel collection",
			Execute:      ConversationalExecuteOff,
			Output:       ConversationalOutputSqlpp,
			UseKnowledge: ConversationalUseKnowledgeOn,
			Raw:          map[string]interface{}{"readonly": false},
		})
	suite.Require().NoError(err)

	suite.Require().Len(core.requests, 1)
	req := core.requests[0]
	suite.Assert().Empty(req.NodeUUID)
	suite.Assert().False(req.RequireNodeAffinity)

	payload := suite.conversationalPayload(req)
	suite.Assert().Equal("USING AI WITH {\"execute\":false,\"hint\":\"use the hotel collection\","+
		"\"keyspaces\":[\"`tenant.eu`.`inventory`.`hotel`\"],\"knowledge\":true,\"output\":\"SQL\"} Find hotels", payload["statement"])
	suite.Assert().Equal(true, payload["readonly"])
	suite.Assert().Equal(false, payload["metrics"])
	suite.Assert().NotEmpty(payload["client_context_id"])
	suite.Assert().NotContains(payload, "natural_chatid")
	suite.Assert().NotContains(payload, "natural_cred")
	suite.Assert().Equal(map[string]interface{}{
		"provider":           "openai",
		"model":              "gpt",
		"endpoint":           "https://example.com",
		"output_token_limit": float64(100),
		"moderation":         true,
		"extra":              "x",
		"api_key":            "secret",
	}, payload["natural_config"])

	suite.Assert().Equal("SELECT 1", result.GeneratedStatement())

	var row map[string]int
	suite.Require().True(result.Next())
	suite.Require().NoError(result.Row(&row))
	suite.Assert().Equal(map[string]int{"a": 1}, row)
	suite.Assert().False(result.Next())
	suite.Require().NoError(result.Err())

	meta, err := result.MetaData()
	suite.Require().NoError(err)
	suite.Assert().Equal("req1", meta.RequestID)
	suite.Assert().Equal(QueryStatusSuccess, meta.Status)
	suite.Assert().Equal(10*time.Millisecond, meta.Metrics.ElapsedTime)
	suite.Assert().Equal(5*time.Millisecond, meta.NaturalLanguageProcessingTime)
	suite.Require().NotNil(meta.GeneratedStatementExecuted)
	suite.Assert().True(*meta.GeneratedStatementExecuted)
	suite.Assert().Equal(ConversationalTokenUsage{PromptTokens: 3, CompletionTokens: 4, TotalTokens: 7}, meta.RequestTokens)
	suite.Assert().Zero(meta.ChatTokens)
}

func (suite *UnitTestSuite) TestConversationalQueryWithoutResults() {
	core := &fakeConversationalCoreProvider{}
	core.respond(conversationalSuccess("n1", map[string]interface{}{"generated_statement": "SELECT 1"}))
	cq := suite.conversationalQuery(core)

	result, err := cq.Query("p", []ConversationalKeyspace{{BucketName: "b", ScopeName: "s", CollectionName: "c"}}, nil)
	suite.Require().NoError(err)

	suite.Assert().Equal("SELECT 1", result.GeneratedStatement())
	suite.Assert().False(result.Next())
	suite.Require().NoError(result.Err())

	payload := suite.conversationalPayload(core.requests[0])
	suite.Assert().Equal("USING AI WITH {\"keyspaces\":[\"`b`.`s`.`c`\"]} p", payload["statement"])
	suite.Assert().NotContains(payload, "natural_config")
}

func (suite *UnitTestSuite) TestConversationalQueryCapellaCredential() {
	core := &fakeConversationalCoreProvider{}
	core.respond(conversationalSuccess("n1", nil))
	cq := suite.conversationalQuery(core)

	_, err := cq.Query("p", []ConversationalKeyspace{{BucketName: "b", ScopeName: "s", CollectionName: "c"}}, &ConversationalQueryOptions{
		Model:      &ConversationalModelOptions{Provider: "openai", Name: "gpt"},
		Credential: &ConversationalCapellaModelCredential{Email: "e@example.com", Password: "pass", OrganizationID: "org"},
	})
	suite.Require().NoError(err)

	payload := suite.conversationalPayload(core.requests[0])
	suite.Assert().Equal("e@example.com:pass", payload["natural_cred"])
	suite.Assert().Equal("org", payload["natural_orgid"])
	suite.Assert().Equal("openai", payload["natural_vendor"])
	suite.Assert().Equal("gpt", payload["natural_model"])
	suite.Assert().NotContains(payload, "natural_config")
}

func (suite *UnitTestSuite) TestConversationalQueryCredentialStore() {
	core := &fakeConversationalCoreProvider{}
	core.respond(conversationalSuccess("n1", nil))
	cq := suite.conversationalQuery(core)

	_, err := cq.Query("p", []ConversationalKeyspace{{BucketName: "b", ScopeName: "s", CollectionName: "c"}}, &ConversationalQueryOptions{
		Credential: ConversationalCredentialStoreModelCredential{CredentialName: "cred"},
	})
	suite.Require().NoError(err)

	payload := suite.conversationalPayload(core.requests[0])
	suite.Assert().Equal(map[string]interface{}{"cred_id": "cred"}, payload["natural_config"])
}

func (suite *UnitTestSuite) TestConversationalQueryInvalidArguments() {
	keyspaces := []ConversationalKeyspace{{BucketName: "b", ScopeName: "s", CollectionName: "c"}}
	capella := ConversationalCapellaModelCredential{Email: "e", Password: "p", OrganizationID: "o"}

	tests := []struct {
		name      string
		keyspaces []ConversationalKeyspace
		opts      *ConversationalQueryOptions
	}{
		{name: "NoKeyspaces", opts: &ConversationalQueryOptions{}},
		{name: "EmptyBucketName", keyspaces: []ConversationalKeyspace{{ScopeName: "s", CollectionName: "c"}}},
		{name: "EmptyScopeName", keyspaces: []ConversationalKeyspace{{BucketName: "b", CollectionName: "c"}}},
		{name: "EmptyCollectionName", keyspaces: []ConversationalKeyspace{{BucketName: "b", ScopeName: "s"}}},
		{name: "BacktickInBucketName", keyspaces: []ConversationalKeyspace{{BucketName: "b`", ScopeName: "s", CollectionName: "c"}}},
		{name: "BacktickInScopeName", keyspaces: []ConversationalKeyspace{{BucketName: "b", ScopeName: "s`", CollectionName: "c"}}},
		{name: "BacktickInCollectionName", keyspaces: []ConversationalKeyspace{{BucketName: "b", ScopeName: "s", CollectionName: "`c"}}},
		{name: "InvalidSecondKeyspace", keyspaces: append(keyspaces, ConversationalKeyspace{BucketName: "b"})},
		{name: "RawCredID", keyspaces: keyspaces, opts: &ConversationalQueryOptions{
			Model: &ConversationalModelOptions{Raw: map[string]interface{}{"cred_id": "x"}}}},
		{name: "RawAPIKey", keyspaces: keyspaces, opts: &ConversationalQueryOptions{
			Model: &ConversationalModelOptions{Raw: map[string]interface{}{"api_key": "x"}}}},
		{name: "CapellaEndpoint", keyspaces: keyspaces, opts: &ConversationalQueryOptions{
			Credential: capella, Model: &ConversationalModelOptions{Endpoint: "https://example.com"}}},
		{name: "CapellaOutputTokenLimit", keyspaces: keyspaces, opts: &ConversationalQueryOptions{
			Credential: capella, Model: &ConversationalModelOptions{OutputTokenLimit: 1}}},
		{name: "CapellaModeration", keyspaces: keyspaces, opts: &ConversationalQueryOptions{
			Credential: capella, Model: &ConversationalModelOptions{Moderation: ConversationalModerationOn}}},
		{name: "CapellaRaw", keyspaces: keyspaces, opts: &ConversationalQueryOptions{
			Credential: capella, Model: &ConversationalModelOptions{Raw: map[string]interface{}{"a": 1}}}},
		{name: "Output", keyspaces: keyspaces, opts: &ConversationalQueryOptions{Output: ConversationalOutput(10)}},
	}

	for _, tt := range tests {
		suite.Run(tt.name, func() {
			core := &fakeConversationalCoreProvider{}
			cq := suite.conversationalQuery(core)

			_, err := cq.Query("p", tt.keyspaces, tt.opts)
			suite.Assert().ErrorIs(err, ErrInvalidArgument)
			suite.Assert().Empty(core.requests)
		})
	}
}

func (suite *UnitTestSuite) TestConversationalQueryIgnoresChatCapability() {
	core := &fakeConversationalCoreProvider{capability: gocbcore.CapabilityStatusUnsupported}
	core.respond(conversationalSuccess("n1", nil))
	cq := suite.conversationalQuery(core)

	_, err := cq.Query("p", []ConversationalKeyspace{{BucketName: "b", ScopeName: "s", CollectionName: "c"}}, nil)
	suite.Require().NoError(err)
}

func (suite *UnitTestSuite) TestConversationalBeginChat() {
	core := &fakeConversationalCoreProvider{}
	core.respond(conversationalSuccess("n1", map[string]interface{}{"chatId": "chat1"}))
	cq := suite.conversationalQuery(core)

	nested := map[string]interface{}{"b": "before"}
	model := &ConversationalModelOptions{Provider: "openai", Raw: map[string]interface{}{"a": "before", "nested": nested}}
	chat, err := cq.BeginChat([]ConversationalKeyspace{{BucketName: "b", ScopeName: "s", CollectionName: "c"}}, &ConversationalBeginChatOptions{
		Model:             model,
		Credential:        &ConversationalAPIKeyModelCredential{Key: "before"},
		InactivityTimeout: 3600*time.Second + 500*time.Millisecond,
		UseKnowledge:      ConversationalUseKnowledgeOff,
	})
	suite.Require().NoError(err)

	suite.Require().Len(core.requests, 1)
	req := core.requests[0]
	suite.Assert().True(req.RequireNodeAffinity)
	suite.Assert().Empty(req.NodeUUID)

	payload := suite.conversationalPayload(req)
	suite.Assert().Equal("BEGIN CHAT WITH {\"keyspaces\":[\"`b`.`s`.`c`\"],\"knowledge\":false,\"timeout\":3601}", payload["statement"])
	suite.Assert().NotContains(payload, "natural_config")
	suite.Assert().NotContains(payload, "natural_chatid")
	suite.Assert().NotContains(payload, "readonly")

	handle, err := chat.Handle()
	suite.Require().NoError(err)
	handleJSON, err := json.Marshal(handle)
	suite.Require().NoError(err)
	suite.Assert().JSONEq(`{"chatId":"chat1","owner":"n1"}`, string(handleJSON))

	// Changing the options after the chat began must not change the chat, including values nested in Raw.
	model.Raw["a"] = "after"
	model.Provider = "after"
	nested["b"] = "after"

	core.respond(conversationalSuccess("n1", nil))
	_, err = chat.Ask("p", nil)
	suite.Require().NoError(err)

	payload = suite.conversationalPayload(core.requests[1])
	suite.Assert().Equal(map[string]interface{}{
		"provider": "openai",
		"a":        "before",
		"nested":   map[string]interface{}{"b": "before"},
		"api_key":  "before",
	}, payload["natural_config"])
}

func (suite *UnitTestSuite) TestConversationalBeginChatNoChatID() {
	core := &fakeConversationalCoreProvider{}
	core.respond(conversationalSuccess("n1", nil))
	cq := suite.conversationalQuery(core)

	_, err := cq.BeginChat([]ConversationalKeyspace{{BucketName: "b", ScopeName: "s", CollectionName: "c"}}, nil)
	suite.Assert().ErrorIs(err, ErrInternalServerFailure)
}

func (suite *UnitTestSuite) TestConversationalBeginChatInvalidArguments() {
	core := &fakeConversationalCoreProvider{}
	cq := suite.conversationalQuery(core)

	_, err := cq.BeginChat(nil, nil)
	suite.Assert().ErrorIs(err, ErrInvalidArgument)

	_, err = cq.BeginChat([]ConversationalKeyspace{{BucketName: "b`", ScopeName: "s", CollectionName: "c"}}, nil)
	suite.Assert().ErrorIs(err, ErrInvalidArgument)

	_, err = cq.BeginChat([]ConversationalKeyspace{{BucketName: "b", ScopeName: "s", CollectionName: "c"}}, &ConversationalBeginChatOptions{
		Credential: ConversationalCapellaModelCredential{},
		Model:      &ConversationalModelOptions{Endpoint: "https://example.com"},
	})
	suite.Assert().ErrorIs(err, ErrInvalidArgument)

	// A Raw value that cannot be encoded fails before the chat begins, without the value in the error.
	_, err = cq.BeginChat([]ConversationalKeyspace{{BucketName: "b", ScopeName: "s", CollectionName: "c"}}, &ConversationalBeginChatOptions{
		Model: &ConversationalModelOptions{Raw: map[string]interface{}{"k": math.NaN()}},
	})
	suite.Assert().ErrorIs(err, ErrInvalidArgument)
	suite.Assert().NotContains(err.Error(), "NaN")

	_, err = cq.AttachChat(ConversationalQueryChatHandle{chatID: "chat1"}, &ConversationalAttachChatOptions{
		Model: &ConversationalModelOptions{Raw: map[string]interface{}{"k": make(chan int)}},
	})
	suite.Assert().ErrorIs(err, ErrInvalidArgument)

	suite.Assert().Empty(core.requests)
}

func (suite *UnitTestSuite) TestConversationalChatsUnsupported() {
	core := &fakeConversationalCoreProvider{capability: gocbcore.CapabilityStatusUnsupported}
	cq := suite.conversationalQuery(core)

	_, err := cq.BeginChat([]ConversationalKeyspace{{BucketName: "b", ScopeName: "s", CollectionName: "c"}}, nil)
	suite.Assert().ErrorIs(err, ErrFeatureNotAvailable)

	// The capability check takes precedence over the missing owner.
	chat := suite.attachConversationalChat(cq, "", nil)
	_, err = chat.Ask("p", nil)
	suite.Assert().ErrorIs(err, ErrFeatureNotAvailable)
	_, err = chat.Pause(nil)
	suite.Assert().ErrorIs(err, ErrFeatureNotAvailable)
	_, err = chat.Resume(nil)
	suite.Assert().ErrorIs(err, ErrFeatureNotAvailable)
	_, err = chat.End(nil)
	suite.Assert().ErrorIs(err, ErrFeatureNotAvailable)

	suite.Assert().Empty(core.requests)
}

func (suite *UnitTestSuite) TestConversationalAsk() {
	core := &fakeConversationalCoreProvider{}
	core.respond(conversationalSuccess("n1", map[string]interface{}{
		"chatTokens": map[string]interface{}{"promptTokens": 1, "completionTokens": 2, "totalTokens": 3},
	}, `1`))
	cq := suite.conversationalQuery(core)
	chat := suite.attachConversationalChat(cq, "n1", &ConversationalAttachChatOptions{
		Credential: ConversationalCapellaModelCredential{Email: "e", Password: "p", OrganizationID: "o"},
	})

	result, err := chat.Ask("Find hotels", &ConversationalAskOptions{Metrics: true})
	suite.Require().NoError(err)

	req := core.requests[0]
	suite.Assert().Equal("n1", req.NodeUUID)
	suite.Assert().False(req.RequireNodeAffinity)

	payload := suite.conversationalPayload(req)
	suite.Assert().Equal("USING AI WITH {} Find hotels", payload["statement"])
	suite.Assert().Equal("chat1", payload["natural_chatid"])
	suite.Assert().Equal("e:p", payload["natural_cred"])
	suite.Assert().NotContains(payload, "metrics")
	suite.Assert().NotContains(payload, "readonly")

	suite.Assert().Empty(result.GeneratedStatement())
	suite.Require().True(result.Next())
	suite.Assert().False(result.Next())

	meta, err := result.MetaData()
	suite.Require().NoError(err)
	suite.Assert().Equal(ConversationalTokenUsage{PromptTokens: 1, CompletionTokens: 2, TotalTokens: 3}, meta.ChatTokens)
}

func (suite *UnitTestSuite) TestConversationalChatUnavailable() {
	type operation struct {
		name string
		fn   func(chat *ConversationalQueryChat) error
	}
	operations := []operation{
		{name: "conversational_query_ask", fn: func(chat *ConversationalQueryChat) error {
			_, err := chat.Ask("p", nil)
			return err
		}},
		{name: "conversational_query_pause", fn: func(chat *ConversationalQueryChat) error {
			_, err := chat.Pause(nil)
			return err
		}},
		{name: "conversational_query_end", fn: func(chat *ConversationalQueryChat) error {
			_, err := chat.End(nil)
			return err
		}},
	}

	for _, op := range operations {
		suite.Run(op.name+"/NoOwner", func() {
			core := &fakeConversationalCoreProvider{}
			chat := suite.attachConversationalChat(suite.conversationalQuery(core), "", nil)

			err := op.fn(chat)
			suite.Assert().ErrorIs(err, ErrConversationalChatCurrentlyUnavailable)

			var chatErr *ConversationalChatError
			suite.Require().ErrorAs(err, &chatErr)
			suite.Assert().Equal("chat1", chatErr.ChatID)
			suite.Assert().Empty(chatErr.Owner)
			suite.Assert().Equal(op.name, chatErr.Operation)
			suite.Assert().Empty(core.requests)
		})

		suite.Run(op.name+"/OwnerUnresolvable", func() {
			core := &fakeConversationalCoreProvider{}
			core.respond(fakeConversationalResponse{err: conversationalUnresolvableErr()})
			chat := suite.attachConversationalChat(suite.conversationalQuery(core), "n1", nil)

			err := op.fn(chat)
			suite.Assert().ErrorIs(err, ErrConversationalChatCurrentlyUnavailable)

			var chatErr *ConversationalChatError
			suite.Require().ErrorAs(err, &chatErr)
			suite.Assert().Equal("n1", chatErr.Owner)
			suite.assertConversationalOwner(chat, "n1")
		})

		suite.Run(op.name+"/NoLiveChat", func() {
			core := &fakeConversationalCoreProvider{}
			noLiveChat := conversationalQueryErr("n1", 19236)
			noLiveChat.InnerError = gocbcore.ErrConversationalChatCurrentlyUnavailable
			core.respond(fakeConversationalResponse{err: noLiveChat})
			chat := suite.attachConversationalChat(suite.conversationalQuery(core), "n1", nil)

			err := op.fn(chat)
			suite.Assert().ErrorIs(err, ErrConversationalChatCurrentlyUnavailable)

			var queryErr *QueryError
			suite.Require().ErrorAs(err, &queryErr)
			suite.Assert().Equal(uint32(19236), queryErr.Errors[0].Code)
			suite.assertConversationalOwner(chat, "n1")
		})
	}
}

func (suite *UnitTestSuite) TestConversationalAskRawReadOnly() {
	for _, readOnly := range []bool{true, false} {
		suite.Run(fmt.Sprintf("%t", readOnly), func() {
			core := &fakeConversationalCoreProvider{}
			chat := suite.attachConversationalChat(suite.conversationalQuery(core), "n1", nil)

			_, err := chat.Ask("p", &ConversationalAskOptions{Raw: map[string]interface{}{"readonly": readOnly}})
			suite.Assert().ErrorIs(err, ErrInvalidArgument)
			suite.Assert().Empty(core.requests)
		})
	}
}

func (suite *UnitTestSuite) TestConversationalAskStreamError() {
	core := &fakeConversationalCoreProvider{}
	resp := conversationalSuccess("n1", nil)
	noLiveChat := conversationalQueryErr("n1", 19236)
	noLiveChat.InnerError = gocbcore.ErrConversationalChatCurrentlyUnavailable
	resp.reader.err = noLiveChat
	core.respond(resp)
	chat := suite.attachConversationalChat(suite.conversationalQuery(core), "n1", nil)

	result, err := chat.Ask("p", nil)
	suite.Require().NoError(err)
	suite.Assert().False(result.Next())
	suite.Assert().ErrorIs(result.Err(), ErrConversationalChatCurrentlyUnavailable)
	suite.Assert().ErrorIs(result.Close(), ErrConversationalChatCurrentlyUnavailable)
}

func (suite *UnitTestSuite) TestConversationalPause() {
	core := &fakeConversationalCoreProvider{}
	core.respond(conversationalSuccess("n1", map[string]interface{}{
		"chatTokens": map[string]interface{}{"promptTokens": 6, "completionTokens": 4, "totalTokens": 10},
	}))
	chat := suite.attachConversationalChat(suite.conversationalQuery(core), "n1", &ConversationalAttachChatOptions{
		Credential: ConversationalAPIKeyModelCredential{Key: "k"},
	})

	meta, err := chat.Pause(nil)
	suite.Require().NoError(err)
	suite.Assert().Equal(ConversationalTokenUsage{PromptTokens: 6, CompletionTokens: 4, TotalTokens: 10}, meta.ChatTokens)

	req := core.requests[0]
	suite.Assert().Equal("n1", req.NodeUUID)
	payload := suite.conversationalPayload(req)
	suite.Assert().Equal("PAUSE CHAT", payload["statement"])
	suite.Assert().Equal("chat1", payload["natural_chatid"])
	suite.Assert().Equal(map[string]interface{}{"api_key": "k"}, payload["natural_config"])

	suite.assertConversationalOwner(chat, "")
}

func (suite *UnitTestSuite) TestConversationalPauseWithoutSummarize() {
	core := &fakeConversationalCoreProvider{}
	core.respond(conversationalSuccess("n1", nil))
	chat := suite.attachConversationalChat(suite.conversationalQuery(core), "n1", &ConversationalAttachChatOptions{
		Credential: ConversationalAPIKeyModelCredential{Key: "k"},
	})

	_, err := chat.Pause(&ConversationalPauseOptions{Summarize: ConversationalSummarizeOff})
	suite.Require().NoError(err)

	payload := suite.conversationalPayload(core.requests[0])
	suite.Assert().Equal("PAUSE CHAT WITH {\"summarize\":false}", payload["statement"])
	suite.Assert().NotContains(payload, "natural_config")
}

func (suite *UnitTestSuite) TestConversationalPauseFailureKeepsOwner() {
	core := &fakeConversationalCoreProvider{}
	core.respond(fakeConversationalResponse{err: conversationalQueryErr("n1", 5000)})
	chat := suite.attachConversationalChat(suite.conversationalQuery(core), "n1", nil)

	_, err := chat.Pause(nil)
	suite.Assert().Error(err)
	suite.assertConversationalOwner(chat, "n1")
}

func (suite *UnitTestSuite) TestConversationalResume() {
	nestedRateLimited := conversationalQueryErr("n1", 19243)
	nestedRateLimited.Errors[0].Reason = map[string]interface{}{"code": float64(19240)}
	nestedRateLimited.InnerError = gocbcore.ErrRateLimitedFailure

	featureNotAvailable := conversationalQueryErr("n1", 19222)
	featureNotAvailable.InnerError = gocbcore.ErrFeatureNotAvailable

	unknownOutcome := &gocbcore.N1QLError{
		InnerError: &gocbcore.TimeoutError{InnerError: gocbcore.ErrAmbiguousTimeout},
		NodeUUID:   "n2",
	}

	tests := []struct {
		name          string
		owner         string
		responses     []fakeConversationalResponse
		expectedErr   error
		expectedOwner string
		// The routing of each request, either a node UUID or "affinity".
		expectedRoutes []string
	}{
		{
			name:           "Owner",
			owner:          "n1",
			responses:      []fakeConversationalResponse{conversationalSuccess("n1", nil)},
			expectedOwner:  "n1",
			expectedRoutes: []string{"n1"},
		},
		{
			name:           "NoOwner",
			responses:      []fakeConversationalResponse{conversationalSuccess("n2", nil)},
			expectedOwner:  "n2",
			expectedRoutes: []string{"affinity"},
		},
		{
			name:  "OwnerUnresolvable",
			owner: "n1",
			responses: []fakeConversationalResponse{
				{err: conversationalUnresolvableErr()},
				conversationalSuccess("n2", nil),
			},
			expectedOwner:  "n2",
			expectedRoutes: []string{"n1", "affinity"},
		},
		{
			name:           "AlreadyLive",
			responses:      []fakeConversationalResponse{{err: conversationalQueryErr("n2", 19255)}},
			expectedErr:    &QueryError{},
			expectedOwner:  "n2",
			expectedRoutes: []string{"affinity"},
		},
		{
			name:           "OwnerCouldNotRestore",
			owner:          "n1",
			responses:      []fakeConversationalResponse{{err: conversationalQueryErr("n1", 19243)}},
			expectedErr:    &QueryError{},
			expectedOwner:  "",
			expectedRoutes: []string{"n1"},
		},
		{
			name:           "OtherNodeCouldNotRestore",
			owner:          "n1",
			responses:      []fakeConversationalResponse{{err: conversationalUnresolvableErr()}, {err: conversationalQueryErr("n2", 19243)}},
			expectedErr:    &QueryError{},
			expectedOwner:  "n1",
			expectedRoutes: []string{"n1", "affinity"},
		},
		{
			name:           "NoChatSlots",
			owner:          "n1",
			responses:      []fakeConversationalResponse{{err: nestedRateLimited}},
			expectedErr:    ErrRateLimitedFailure,
			expectedOwner:  "",
			expectedRoutes: []string{"n1"},
		},
		{
			name:           "UnknownOutcome",
			owner:          "n1",
			responses:      []fakeConversationalResponse{{err: conversationalUnresolvableErr()}, {err: unknownOutcome}},
			expectedErr:    ErrAmbiguousTimeout,
			expectedOwner:  "n2",
			expectedRoutes: []string{"n1", "affinity"},
		},
		{
			name:           "ServerError",
			owner:          "n1",
			responses:      []fakeConversationalResponse{{err: featureNotAvailable}},
			expectedErr:    ErrFeatureNotAvailable,
			expectedOwner:  "n1",
			expectedRoutes: []string{"n1"},
		},
	}

	for _, tt := range tests {
		suite.Run(tt.name, func() {
			core := &fakeConversationalCoreProvider{}
			core.respond(tt.responses...)
			chat := suite.attachConversationalChat(suite.conversationalQuery(core), tt.owner, nil)

			_, err := chat.Resume(nil)
			switch expected := tt.expectedErr.(type) {
			case nil:
				suite.Require().NoError(err)
			case *QueryError:
				suite.Assert().ErrorAs(err, &expected)
			default:
				suite.Assert().ErrorIs(err, expected)
			}

			suite.assertConversationalOwner(chat, tt.expectedOwner)

			suite.Require().Len(core.requests, len(tt.expectedRoutes))
			for i, route := range tt.expectedRoutes {
				req := core.requests[i]
				if route == "affinity" {
					suite.Assert().True(req.RequireNodeAffinity)
					suite.Assert().Empty(req.NodeUUID)
				} else {
					suite.Assert().False(req.RequireNodeAffinity)
					suite.Assert().Equal(route, req.NodeUUID)
				}

				payload := suite.conversationalPayload(req)
				suite.Assert().Equal("RESUME CHAT", payload["statement"])
				suite.Assert().Equal("chat1", payload["natural_chatid"])
				suite.Assert().NotContains(payload, "natural_config")
			}
		})
	}
}

func (suite *UnitTestSuite) TestConversationalEnd() {
	core := &fakeConversationalCoreProvider{}
	core.respond(conversationalSuccess("n1", nil))
	chat := suite.attachConversationalChat(suite.conversationalQuery(core), "n1", &ConversationalAttachChatOptions{
		Credential: ConversationalAPIKeyModelCredential{Key: "k"},
	})

	_, err := chat.End(nil)
	suite.Require().NoError(err)

	payload := suite.conversationalPayload(core.requests[0])
	suite.Assert().Equal("END CHAT", payload["statement"])
	suite.Assert().Equal("chat1", payload["natural_chatid"])
	suite.Assert().NotContains(payload, "natural_config")
	suite.Assert().Equal("n1", core.requests[0].NodeUUID)

	_, err = chat.Handle()
	suite.Assert().ErrorIs(err, ErrInvalidArgument)
	_, err = chat.Ask("p", nil)
	suite.Assert().ErrorIs(err, ErrInvalidArgument)
	_, err = chat.Resume(nil)
	suite.Assert().ErrorIs(err, ErrInvalidArgument)
	_, err = chat.End(nil)
	suite.Assert().ErrorIs(err, ErrInvalidArgument)
	suite.Assert().Len(core.requests, 1)
}

func (suite *UnitTestSuite) TestConversationalErrorMappingQueryTimeout() {
	timeoutErr := func() *gocbcore.N1QLError {
		err := conversationalQueryErr("n1", 1080)
		err.InnerError = gocbcore.ErrUnambiguousTimeout
		return err
	}

	core := &fakeConversationalCoreProvider{}
	core.respond(fakeConversationalResponse{err: timeoutErr()}, fakeConversationalResponse{err: timeoutErr()})
	cq := suite.conversationalQuery(core)

	_, err := cq.Query("p", []ConversationalKeyspace{{BucketName: "b", ScopeName: "s", CollectionName: "c"}}, nil)
	suite.Assert().ErrorIs(err, ErrUnambiguousTimeout)

	chat := suite.attachConversationalChat(cq, "n1", nil)
	_, err = chat.Ask("p", nil)
	suite.Assert().ErrorIs(err, ErrAmbiguousTimeout)
}

func (suite *UnitTestSuite) TestConversationalAttachChat() {
	cq := suite.conversationalQuery(&fakeConversationalCoreProvider{})

	_, err := cq.AttachChat(ConversationalQueryChatHandle{}, nil)
	suite.Assert().ErrorIs(err, ErrInvalidArgument)

	_, err = cq.AttachChat(ConversationalQueryChatHandle{chatID: "chat1"}, &ConversationalAttachChatOptions{
		Model: &ConversationalModelOptions{Raw: map[string]interface{}{"api_key": "k"}},
	})
	suite.Assert().ErrorIs(err, ErrInvalidArgument)
}

func (suite *UnitTestSuite) TestConversationalAttachChatCopiesModel() {
	core := &fakeConversationalCoreProvider{}
	cq := suite.conversationalQuery(core)

	model := &ConversationalModelOptions{Provider: "openai", Raw: map[string]interface{}{"a": "before"}}
	chat := suite.attachConversationalChat(cq, "n1", &ConversationalAttachChatOptions{Model: model})

	// Changing the options after the chat was attached must not change the chat.
	model.Raw["a"] = "after"
	model.Provider = "after"

	core.respond(conversationalSuccess("n1", nil))
	_, err := chat.Ask("p", nil)
	suite.Require().NoError(err)

	payload := suite.conversationalPayload(core.requests[0])
	suite.Assert().Equal(map[string]interface{}{"provider": "openai", "a": "before"}, payload["natural_config"])
}

func (suite *UnitTestSuite) TestConversationalAttachChatNotAvailable() {
	cli := new(mockConnectionManager)
	cli.On("getConversationalQueryProvider").Return(nil, ErrFeatureNotAvailable)
	cli.On("MarkOpBeginning").Return(nil)
	cli.On("MarkOpCompleted").Return()

	_, err := suite.newCluster(cli).ConversationalQuery().AttachChat(ConversationalQueryChatHandle{chatID: "chat1"}, nil)
	suite.Assert().ErrorIs(err, ErrFeatureNotAvailable)
	cli.AssertExpectations(suite.T())
}

func (suite *UnitTestSuite) TestConversationalQueryChatHandleJSON() {
	valid := []struct {
		in            string
		expectedOwner string
		expectedOut   string
	}{
		{in: `{"chatId":"c1","owner":"n1"}`, expectedOwner: "n1", expectedOut: `{"chatId":"c1","owner":"n1"}`},
		{in: `{"chatId":"c1","owner":null,"unknown":1}`, expectedOut: `{"chatId":"c1","owner":null}`},
	}
	for _, tt := range valid {
		var handle ConversationalQueryChatHandle
		suite.Require().NoError(json.Unmarshal([]byte(tt.in), &handle))
		suite.Assert().Equal("c1", handle.chatID)
		suite.Assert().Equal(tt.expectedOwner, handle.owner)

		out, err := json.Marshal(handle)
		suite.Require().NoError(err)
		suite.Assert().JSONEq(tt.expectedOut, string(out))
	}

	invalid := []string{
		`{"chatId":"c1"}`,
		`{"owner":null}`,
		`{"chatId":null,"owner":null}`,
		`{"chatId":"","owner":null}`,
		`{"chatId":1,"owner":null}`,
		`{"chatId":"c1","owner":5}`,
		`[]`,
		`null`,
		`"c1"`,
	}
	for _, in := range invalid {
		var handle ConversationalQueryChatHandle
		suite.Assert().ErrorIs(json.Unmarshal([]byte(in), &handle), ErrInvalidArgument, in)

		_, err := ConversationalQueryChatHandleFromJSON([]byte(in))
		suite.Assert().ErrorIs(err, ErrInvalidArgument, in)
	}

	handle, err := ConversationalQueryChatHandleFromJSON([]byte(`{"chatId":"c1","owner":"n1"}`))
	suite.Require().NoError(err)
	suite.Assert().Equal("c1", handle.chatID)
	suite.Assert().Equal("n1", handle.owner)

	// encoding/json rejects malformed JSON itself, so only ConversationalQueryChatHandleFromJSON can make it
	// ErrInvalidArgument.
	for _, in := range []string{`not json`, `{"chatId":"c1"`, ``} {
		_, err := ConversationalQueryChatHandleFromJSON([]byte(in))
		suite.Assert().ErrorIs(err, ErrInvalidArgument, in)
	}
}

func (suite *UnitTestSuite) TestConversationalRedaction() {
	opts := ConversationalQueryOptions{
		Model:      &ConversationalModelOptions{Provider: "p", Moderation: ConversationalModerationOn, Raw: map[string]interface{}{"k": "rawsecret"}},
		Credential: &ConversationalAPIKeyModelCredential{Key: "keysecret"},
	}
	capella := ConversationalCapellaModelCredential{Email: "e", Password: "passsecret", OrganizationID: "o"}

	cq := suite.conversationalQuery(&fakeConversationalCoreProvider{})
	chat := suite.attachConversationalChat(cq, "n1", &ConversationalAttachChatOptions{Model: opts.Model, Credential: opts.Credential})
	capellaChat := suite.attachConversationalChat(cq, "n1", &ConversationalAttachChatOptions{Credential: capella})

	for _, s := range []string{
		fmt.Sprintf("%v", chat),
		fmt.Sprintf("%+v", chat),
		fmt.Sprintf("%#v", chat),
		fmt.Sprintf("%#v", capellaChat),
		fmt.Sprintf("%v", opts),
		fmt.Sprintf("%+v", opts),
		fmt.Sprintf("%#v", opts),
		fmt.Sprintf("%v", *opts.Model),
		fmt.Sprintf("%+v", *opts.Model),
		fmt.Sprintf("%#v", *opts.Model),
		fmt.Sprintf("%v", opts.Model),
		fmt.Sprintf("%#v", opts.Model),
		fmt.Sprintf("%v", capella),
		fmt.Sprintf("%+v", &capella),
		fmt.Sprintf("%#v", capella),
		fmt.Sprintf("%#v", &capella),
	} {
		suite.Assert().NotContains(s, "secret")
	}
}
