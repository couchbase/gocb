package gocb

import "encoding/json"

func (suite *UnitTestSuite) TestConversationalChatError() {
	aErr := &ConversationalChatError{
		InnerError: ErrConversationalChatCurrentlyUnavailable,
		ChatID:     "chat1",
		Owner:      "node1",
		Operation:  "conversational_query_ask",
	}

	b, err := json.Marshal(aErr)
	suite.Require().NoError(err)

	suite.Assert().Equal(
		"{\"msg\":\"conversational chat currently unavailable\",\"chat_id\":\"chat1\",\"owner\":\"node1\",\"operation\":\"conversational_query_ask\"}",
		string(b),
	)
	suite.Assert().Equal(
		"conversational chat currently unavailable | {\"chat_id\":\"chat1\",\"owner\":\"node1\",\"operation\":\"conversational_query_ask\"}",
		aErr.Error(),
	)
}

func (suite *UnitTestSuite) TestConversationalChatErrorNoOwner() {
	aErr := &ConversationalChatError{
		InnerError: ErrConversationalChatCurrentlyUnavailable,
		ChatID:     "chat1",
		Operation:  "conversational_query_ask",
	}

	b, err := json.Marshal(aErr)
	suite.Require().NoError(err)

	suite.Assert().Equal(
		"{\"msg\":\"conversational chat currently unavailable\",\"chat_id\":\"chat1\",\"operation\":\"conversational_query_ask\"}",
		string(b),
	)
	suite.Assert().Equal(
		"conversational chat currently unavailable | {\"chat_id\":\"chat1\",\"operation\":\"conversational_query_ask\"}",
		aErr.Error(),
	)
}
