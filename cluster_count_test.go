package gocb

import (
	"fmt"
	"sync"
)

type captureLogger struct {
	lock  sync.Mutex
	warns []string
}

func (l *captureLogger) Log(level LogLevel, offset int, format string, v ...interface{}) error {
	if level == LogWarn {
		l.lock.Lock()
		l.warns = append(l.warns, fmt.Sprintf(format, v...))
		l.lock.Unlock()
	}
	return nil
}

func (suite *UnitTestSuite) TestClusterCounterWarning() {
	originalLogger := globalLogger
	defer func() {
		globalLogger = originalLogger
	}()

	suite.Run("default limit warns on second cluster", func() {
		logger := &captureLogger{}
		globalLogger = logger
		counter := &clusterCounter{limit: 1}

		counter.opened()
		suite.Empty(logger.warns)

		counter.opened()
		suite.Require().Len(logger.warns, 1)
		suite.Contains(logger.warns[0], "2 SDK Cluster objects are now open at once, above the warning limit of 1")
		suite.Contains(logger.warns[0], "gocb.SetMaxAllowedInstances")
	})

	suite.Run("raised limit", func() {
		logger := &captureLogger{}
		globalLogger = logger
		counter := &clusterCounter{limit: 1}
		counter.setLimit(2)

		counter.opened()
		counter.opened()
		suite.Empty(logger.warns)

		counter.opened()
		suite.Require().Len(logger.warns, 1)
		suite.Contains(logger.warns[0], "3 SDK Cluster objects are now open at once, above the warning limit of 2")
	})

	suite.Run("closing frees a slot", func() {
		logger := &captureLogger{}
		globalLogger = logger
		counter := &clusterCounter{limit: 1}

		counter.opened()
		counter.closed()
		counter.opened()
		suite.Empty(logger.warns)
	})
}

func (suite *UnitTestSuite) TestClusterCloseCountsOnce() {
	originalLogger := globalLogger
	originalOpen := openClusterCounter.open
	defer func() {
		globalLogger = originalLogger
		openClusterCounter.open = originalOpen
	}()
	globalLogger = &captureLogger{}

	suite.Run("double close decrements once", func() {
		openClusterCounter.open = 1

		cli := new(mockConnectionManager)
		cli.On("close").Return(nil).Once()
		cli.On("close").Return(ErrShutdown)
		c := &Cluster{connectionManager: cli}

		suite.Require().NoError(c.Close(nil))
		suite.Require().ErrorIs(c.Close(nil), ErrShutdown)
		suite.Equal(uint(0), openClusterCounter.open)
	})

	suite.Run("empty cluster is not counted", func() {
		openClusterCounter.open = 0

		c := &Cluster{}
		suite.Require().NoError(c.Close(nil))
		suite.Equal(uint(0), openClusterCounter.open)
	})
}
