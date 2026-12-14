package cluster

import (
	"sync"

	"github.com/couchbase/gocb/v2"
)

type Connection struct {
	cluster *gocb.Cluster
	tracer  gocb.RequestTracer
	meter   gocb.Meter

	chatsLock sync.Mutex
	chats     map[string]*gocb.ConversationalQueryChat
}

func Connect(hostname string, opts gocb.ClusterOptions) (*Connection, error) {

	c, err := gocb.Connect(hostname, opts)
	if err != nil {
		return nil, err
	}

	conn := &Connection{
		cluster: c,
		tracer:  opts.Tracer,
		meter:   opts.Meter,
		chats:   make(map[string]*gocb.ConversationalQueryChat),
	}

	return conn, nil
}

func (c *Connection) Cluster() *gocb.Cluster {
	return c.cluster
}

func (c *Connection) DefaultBucket() *gocb.Bucket {
	return c.cluster.Bucket("default")
}

func (c *Connection) Bucket(name string) *gocb.Bucket {
	return c.cluster.Bucket(name)
}

func (c *Connection) Collection(bucket, scope, collection string) *gocb.Collection {
	return c.Bucket(bucket).Scope(scope).Collection(collection)
}

func (c *Connection) Tracer() gocb.RequestTracer {
	return c.tracer
}

func (c *Connection) Meter() gocb.Meter {
	return c.meter
}

func (c *Connection) Transactions() *gocb.Transactions {
	return c.cluster.Transactions()
}

func (c *Connection) Disconnect() error {
	return c.cluster.Close(nil)
}

// Chat returns the conversational query chat stored under the given reference.
func (c *Connection) Chat(ref string) (*gocb.ConversationalQueryChat, bool) {
	c.chatsLock.Lock()
	defer c.chatsLock.Unlock()

	chat, ok := c.chats[ref]
	return chat, ok
}

// StoreChat stores the conversational query chat under the given reference, replacing any existing chat.
func (c *Connection) StoreChat(ref string, chat *gocb.ConversationalQueryChat) {
	c.chatsLock.Lock()
	defer c.chatsLock.Unlock()

	c.chats[ref] = chat
}
