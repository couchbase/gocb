package gocb

type conversationalQueryProvider interface {
	Query(prompt string, keyspaces []ConversationalKeyspace, opts *ConversationalQueryOptions) (*ConversationalResult, error)
	BeginChat(keyspaces []ConversationalKeyspace, opts *ConversationalBeginChatOptions) (ConversationalQueryChatHandle, error)
	Ask(chat *ConversationalQueryChat, prompt string, opts *ConversationalAskOptions) (*ConversationalResult, error)
	Pause(chat *ConversationalQueryChat, opts *ConversationalPauseOptions) (*ConversationalMetaData, error)
	Resume(chat *ConversationalQueryChat, opts *ConversationalResumeOptions) (*ConversationalMetaData, error)
	End(chat *ConversationalQueryChat, opts *ConversationalEndOptions) (*ConversationalMetaData, error)
}
