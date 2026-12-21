package gocb

import (
	"context"
	"crypto/x509"
	"errors"
	"time"

	gocbconnstr "github.com/couchbaselabs/gocbconnstr/v2"
)

// Cluster represents a connection to a specific Couchbase cluster.
type Cluster struct {
	connectionManager connectionManager
}

// IoConfig specifies IO related configuration options.
type IoConfig struct {
	DisableMutationTokens  bool
	DisableServerDurations bool

	// EnableTCPNoDelay controls whether TCP_NODELAY is enabled on KV connections.
	// It is disabled by default.
	EnableTCPNoDelay bool
}

// TimeoutsConfig specifies options for various operation timeouts.
type TimeoutsConfig struct {
	ConnectTimeout   time.Duration
	KVTimeout        time.Duration
	KVDurableTimeout time.Duration
	// Volatile: This option is subject to change at any time.
	KVScanTimeout     time.Duration
	ViewTimeout       time.Duration
	QueryTimeout      time.Duration
	AnalyticsTimeout  time.Duration
	SearchTimeout     time.Duration
	ManagementTimeout time.Duration
}

type ObservabilitySemanticConvention uint8

const (
	// ObservabilitySemanticConventionDatabase specifies that the client should only emit the stable database
	// semantic conventions, and stop emitting the legacy ones.
	ObservabilitySemanticConventionDatabase ObservabilitySemanticConvention = iota + 1

	// ObservabilitySemanticConventionDatabaseDup specifies that the client should emit both the stable database
	// semantic conventions. This is intended to allow a phased transition to the stable conventions.
	// This option has higher precedence than ObservabilitySemanticConventionDatabase if both are specified.
	ObservabilitySemanticConventionDatabaseDup
)

// ObservabilityConfig specifies options for controlling the spans and metrics emitted to the Tracer and Meter.
type ObservabilityConfig struct {
	// SemanticConventionOptIn allows controlling which semantic conventions (span attribute names, metric names, etc.)
	// the client should emit. By default, the legacy conventions are emitted for backwards compatibility. This option
	// can be used to opt in to stable conventions and/or opt out of legacy ones.
	SemanticConventionOptIn []ObservabilitySemanticConvention
}

// OrphanReporterConfig specifies options for controlling the orphan
// reporter which records when the SDK receives responses for requests
// that are no longer in the system (usually due to being timed out).
type OrphanReporterConfig struct {
	Disabled       bool
	ReportInterval time.Duration
	SampleSize     uint32
}

// SecurityConfig specifies options for controlling security related
// items such as TLS root certificates and verification skipping.
type SecurityConfig struct {
	TLSRootCAs    *x509.CertPool
	TLSSkipVerify bool

	// AllowedSaslMechanisms is the list of mechanisms that the SDK can use to attempt authentication.
	// Note that if you add PLAIN to the list, this will cause credential leakage on the network
	// since PLAIN sends the credentials in cleartext. It is disabled by default to prevent downgrade attacks. We
	// recommend using a TLS connection if using PLAIN.
	// Any AuthMechanisms specified here must also be supported by the provided AuthProvider and will override any
	// mechanisms that the provider specifies via AuthMechanismProvider.
	AllowedSaslMechanisms []SaslMechanism
}

// CompressionConfig specifies options for controlling compression applied to documents before sending to Couchbase
// Server.
type CompressionConfig struct {
	Disabled bool

	// MinSize specifies the minimum size of the document to consider compression.
	MinSize uint32
	// MinRatio specifies the minimal compress ratio (compressed / original) for the document to be sent compressed.
	MinRatio float64
}

// AppTelemetryConfig specifies options related to application telemetry capture.
// Volatile: These options are subject to change at any time.
type AppTelemetryConfig struct {
	// Disabled specifies whether application telemetry capture should be disabled. Application telemetry is enabled by default.
	Disabled bool

	// ExternalEndpoint specifies an external websocket endpoint to send application telemetry data to, instead of ns_server.
	ExternalEndpoint string

	// Backoff specifies the duration to wait before reconnecting to an app telemetry endpoint.
	Backoff time.Duration

	// PingInterval specifies the duration between consecutive pings to the app telemetry endpoint.
	PingInterval time.Duration

	// PingTimeout specifies how long to wait to receive a Pong before closing the connection to the app telemetry endpoint and attempting to reconnect.
	PingTimeout time.Duration
}

// InternalConfig specifies options for controlling various internal
// items.
// Internal: This should never be used and is not supported.
type InternalConfig struct {
	TLSRootCAProvider    func() *x509.CertPool
	ConnectionBufferSize uint
}

// ClusterOptions is the set of options available for creating a Cluster.
type ClusterOptions struct {
	// Authenticator specifies the authenticator to use with the cluster.
	Authenticator Authenticator

	// Username & Password specifies the cluster username and password to
	// authenticate with.  This is equivalent to passing PasswordAuthenticator
	// as the Authenticator parameter with the same values.
	Username string
	Password string

	// Timeouts specifies various operation timeouts.
	TimeoutsConfig TimeoutsConfig

	// Transcoder is used for trancoding data used in KV operations.
	Transcoder Transcoder

	// RetryStrategy is used to automatically retry operations if they fail.
	RetryStrategy RetryStrategy

	// Tracer specifies the tracer to use for requests.
	Tracer RequestTracer

	// Meter specifies the meter to use for metrics reporting.
	Meter Meter

	// ObservabilityConfig specifies options related to the spans and metrics emitted to the Tracer and Meter.
	ObservabilityConfig ObservabilityConfig

	// OrphanReporterConfig specifies options for the orphan reporter.
	OrphanReporterConfig OrphanReporterConfig

	// CircuitBreakerConfig specifies options for the circuit breakers.
	CircuitBreakerConfig CircuitBreakerConfig

	// IoConfig specifies IO related configuration options.
	IoConfig IoConfig

	// SecurityConfig specifies security related configuration options.
	SecurityConfig SecurityConfig

	// TransactionsConfig specifies transactions related configuration options.
	TransactionsConfig TransactionsConfig

	// CompressionConfig specifies compression related configuration options.
	CompressionConfig CompressionConfig

	// AppTelemetryConfig specifies app telemetry related configuration options.
	// VOLATILE: This API is subject to change at any time.
	AppTelemetryConfig AppTelemetryConfig

	// PreferredServerGroup specifies the name of the server group to use with operations supporting ReadPreference.
	// UNCOMMITTED: This API may change in the future.
	PreferredServerGroup string

	// Internal: This should never be used and is not supported.
	InternalConfig InternalConfig
}

// ClusterCloseOptions is the set of options available when
// disconnecting from a Cluster.
type ClusterCloseOptions struct {
}

// Connect creates and returns a Cluster instance created using the
// provided options and a connection string.
func Connect(connStr string, opts ClusterOptions) (*Cluster, error) {
	warnIfLoggingDisabled()

	connSpec, err := gocbconnstr.Parse(connStr)
	if err != nil {
		return nil, err
	}

	if connSpec.Scheme == "http" {
		return nil, errors.New("http scheme is not supported")
	}

	if tlsVerificationDisabled(connSpec.Scheme, opts.SecurityConfig) {
		logWarnf("Server certificate verification is disabled (SecurityConfig.TLSSkipVerify=true), " +
			"so the SDK cannot detect a man-in-the-middle. Use this for testing only.")
	}

	connectionMgrOpts := connectionMgrOptionsFromOptions(opts)
	connectionMgrOpts.cSpec = connSpec

	err = connectionMgrOpts.parseExtraConnStrOptions(connSpec)
	if err != nil {
		return nil, err
	}

	cli, err := connectConnectionMgr(connSpec.Scheme, connectionMgrOpts)
	if err != nil {
		return nil, err
	}

	cluster := &Cluster{
		connectionManager: cli,
	}

	err = cli.initTransactions(cluster)
	if err != nil {
		return nil, err
	}

	openClusterCounter.opened()

	return cluster, nil
}

// tlsVerificationDisabled reports whether TLS is in use without server certificate verification.
func tlsVerificationDisabled(scheme string, config SecurityConfig) bool {
	tlsEnabled := scheme == "couchbases" || scheme == "couchbase2"
	return tlsEnabled && config.TLSSkipVerify
}

// Bucket connects the cluster to server(s) and returns a new Bucket instance.
func (c *Cluster) Bucket(bucketName string) *Bucket {
	b := newBucket(bucketName, c.connectionManager, c.Transactions)
	err := c.connectionManager.openBucket(bucketName)
	if err != nil {
		b.setBootstrapError(err)
	}

	return b
}

// WaitUntilReadyOptions is the set of options available to the WaitUntilReady operations.
type WaitUntilReadyOptions struct {
	DesiredState ClusterState
	ServiceTypes []ServiceType

	// Using a deadlined Context with WaitUntilReady will cause the shorter of the provided timeout and context deadline
	// to cause cancellation.
	Context context.Context

	// VOLATILE: This API is subject to change at any time.
	RetryStrategy RetryStrategy
}

// WaitUntilReady will wait for the cluster object to be ready for use.
// At present this will wait until memd connections have been established with the server and are ready
// to be used before performing a ping against the specified services which also
// exist in the cluster map.
// If no services are specified then ServiceTypeManagement, ServiceTypeQuery, ServiceTypeSearch, ServiceTypeAnalytics
// will be pinged.
// Valid service types are: ServiceTypeManagement, ServiceTypeQuery, ServiceTypeSearch, ServiceTypeAnalytics.
//
// When using the couchbase2 protocol this instead sends gRPC health checks until the server reports that it is serving.
// DesiredState and ServiceTypes are ignored. Success does not indicate that the provided credentials are valid.
func (c *Cluster) WaitUntilReady(timeout time.Duration, opts *WaitUntilReadyOptions) error {
	return autoOpControlErrorOnly(c.waitUntilReadyController(), "", func(provider waitUntilReadyProvider) error {
		if opts == nil {
			opts = &WaitUntilReadyOptions{}
		}

		err := provider.WaitUntilReady(
			opts.Context,
			time.Now().Add(timeout),
			opts,
		)
		if err != nil {
			return maybeEnhanceCoreErr(err)
		}

		return nil
	})
}

// SetAuthenticatorOptions is the set of options available to SetAuthenticator.
type SetAuthenticatorOptions struct {
	Authenticator Authenticator
}

// SetAuthenticator updates the Authenticator used by this client.
// For KV the new Authenticator does not take effect until connections are re-established.
// For HTTP the behaviour depends on the Authenticator type.
// Authenticators which apply authentication per-request (such as PasswordAuthenticator) will take effect immediately
// but transport level Authenticators (such as CertificateAuthenticator) will not take effect until new connections
// are created.
func (c *Cluster) SetAuthenticator(opts SetAuthenticatorOptions) error {
	return c.connectionManager.SetAuthenticator(opts)
}

// Close shuts down all buckets in this cluster and invalidates any references this cluster has.
func (c *Cluster) Close(opts *ClusterCloseOptions) error {
	var overallErr error

	if c.connectionManager != nil {
		err := c.connectionManager.close()
		if !errors.Is(err, ErrShutdown) {
			openClusterCounter.closed()
		}
		if err != nil {
			logWarnf("Failed to close cluster connectionManager in cluster close: %s", err)
			overallErr = err
		}
	}

	return overallErr
}

func (c *Cluster) waitUntilReadyController() *providerController[waitUntilReadyProvider] {
	return &providerController[waitUntilReadyProvider]{
		get: func() (waitUntilReadyProvider, error) {
			return c.connectionManager.getWaitUntilReadyProvider("")
		},
		opController: c.connectionManager,
	}
}

func (c *Cluster) analyticsController() *providerController[analyticsProvider] {
	return &providerController[analyticsProvider]{
		get:          c.connectionManager.getAnalyticsProvider,
		opController: c.connectionManager,

		getMeter: c.connectionManager.getMeter,
		service:  serviceAttribValueAnalytics,
	}
}

func (c *Cluster) diagnosticsController() *providerController[diagnosticsProvider] {
	return &providerController[diagnosticsProvider]{
		get: func() (diagnosticsProvider, error) {
			return c.connectionManager.getDiagnosticsProvider("")
		},
		opController: c.connectionManager,
	}
}

func (c *Cluster) queryController() *providerController[queryProvider] {
	return &providerController[queryProvider]{
		get:          c.connectionManager.getQueryProvider,
		opController: c.connectionManager,

		getMeter: c.connectionManager.getMeter,
		service:  serviceAttribValueQuery,
	}
}

func (c *Cluster) conversationalQueryController() *providerController[conversationalQueryProvider] {
	return &providerController[conversationalQueryProvider]{
		get:          c.connectionManager.getConversationalQueryProvider,
		opController: c.connectionManager,

		getMeter: c.connectionManager.getMeter,
		service:  serviceAttribValueQuery,
	}
}

func (c *Cluster) searchController() *providerController[searchProvider] {
	return &providerController[searchProvider]{
		get:          c.connectionManager.getSearchProvider,
		opController: c.connectionManager,

		getMeter: c.connectionManager.getMeter,
		service:  serviceAttribValueSearch,
	}
}

func (c *Cluster) internalController() *providerController[internalProvider] {
	return &providerController[internalProvider]{
		get:          c.connectionManager.getInternalProvider,
		opController: c.connectionManager,
	}
}

func (c *Cluster) transactionsController() *providerController[transactionsProvider] {
	return &providerController[transactionsProvider]{
		get:          c.connectionManager.getTransactionsProvider,
		opController: c.connectionManager,
	}
}

// Users returns a UserManager for managing users.
func (c *Cluster) Users() *UserManager {
	return &UserManager{
		controller: &providerController[userManagerProvider]{
			get:          c.connectionManager.getUserManagerProvider,
			opController: c.connectionManager,

			getMeter: c.connectionManager.getMeter,
			service:  serviceAttribValueManagement,
		},
	}
}

// Buckets returns a BucketManager for managing buckets.
func (c *Cluster) Buckets() *BucketManager {
	return &BucketManager{
		controller: &providerController[bucketManagementProvider]{
			get:          c.connectionManager.getBucketManagementProvider,
			opController: c.connectionManager,

			getMeter: c.connectionManager.getMeter,
			service:  serviceAttribValueManagement,
		},
	}
}

// AnalyticsIndexes returns an AnalyticsIndexManager for managing analytics indexes.
func (c *Cluster) AnalyticsIndexes() *AnalyticsIndexManager {
	return &AnalyticsIndexManager{
		controller: &providerController[analyticsIndexProvider]{
			get:          c.connectionManager.getAnalyticsIndexProvider,
			opController: c.connectionManager,

			getMeter: c.connectionManager.getMeter,
			service:  serviceAttribValueAnalytics,
		},
	}
}

// QueryIndexes returns a QueryIndexManager for managing query indexes.
func (c *Cluster) QueryIndexes() *QueryIndexManager {
	return &QueryIndexManager{
		controller: &providerController[queryIndexProvider]{
			get:          c.connectionManager.getQueryIndexProvider,
			opController: c.connectionManager,

			getMeter: c.connectionManager.getMeter,
			service:  serviceAttribValueQuery,
		},
	}
}

// SearchIndexes returns a SearchIndexManager for managing cluster-level search indexes.
func (c *Cluster) SearchIndexes() *SearchIndexManager {
	return &SearchIndexManager{
		controller: &providerController[searchIndexProvider]{
			get:          c.connectionManager.getSearchIndexProvider,
			opController: c.connectionManager,

			getMeter: c.connectionManager.getMeter,
			service:  serviceAttribValueSearch,
		},
	}
}

// EventingFunctions returns a EventingFunctionManager for managing eventing functions.
//
// # UNCOMMITTED
//
// This API is UNCOMMITTED and may change in the future.
func (c *Cluster) EventingFunctions() *EventingFunctionManager {
	return &EventingFunctionManager{
		controller: &providerController[eventingManagementProvider]{
			get:          c.connectionManager.getEventingManagementProvider,
			opController: c.connectionManager,

			getMeter: c.connectionManager.getMeter,
			service:  serviceAttribValueEventing,
		},
	}
}

// Transactions returns a Transactions instance for performing transactions.
func (c *Cluster) Transactions() *Transactions {
	return &Transactions{
		controller: c.transactionsController(),
	}
}
