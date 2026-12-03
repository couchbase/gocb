package gocb

import (
	"fmt"

	"github.com/couchbase/gocbcore/v10"
)

func (suite *UnitTestSuite) TestAuthenticatorDefaultSaslMechanisms() {
	type testCase struct {
		name          string
		tlsEnabled    bool
		authenticator Authenticator
		expected      []SaslMechanism
	}

	testCases := []testCase{
		{
			name:          "PasswordAuthenticatorNoTLS",
			tlsEnabled:    false,
			authenticator: PasswordAuthenticator{"username", "password"},
			expected:      []SaslMechanism{ScramSha512SaslMechanism, ScramSha256SaslMechanism, ScramSha1SaslMechanism},
		},
		{
			name:          "PasswordAuthenticatorTLS",
			tlsEnabled:    true,
			authenticator: PasswordAuthenticator{"username", "password"},
			expected:      []SaslMechanism{PlainSaslMechanism},
		},
		{
			name:          "CertificateAuthenticator",
			tlsEnabled:    true,
			authenticator: CertificateAuthenticator{},
			expected:      []SaslMechanism{},
		},
		{
			name:          "JWTAuthenticator",
			tlsEnabled:    true,
			authenticator: JWTAuthenticator{"token"},
			expected:      []SaslMechanism{OAuthBearerSaslMechasnism},
		},
	}

	for _, tc := range testCases {
		suite.Run(tc.name, func() {
			suite.Assert().Equal(tc.expected, tc.authenticator.DefaultSaslMechanisms(tc.tlsEnabled))

			// Also verify that the core will get the same
			expectedCoreMechanisms, err := saslMechanismsToCore(tc.expected)
			suite.Require().NoError(err)

			var coreMechanismProvider gocbcore.AuthMechanismProvider = &coreAuthWrapper{auth: tc.authenticator}
			suite.Assert().Equal(expectedCoreMechanisms, coreMechanismProvider.DefaultAuthMechanisms(tc.tlsEnabled))
		})
	}
}

func saslMechanismsToCore(authMechanisms []SaslMechanism) ([]gocbcore.AuthMechanism, error) {
	var out []gocbcore.AuthMechanism
	for _, mechanism := range authMechanisms {
		// Intentionally not just doing `gocbcore.AuthMechanism(mechanism)` so we can verify the
		// gocb-to-gocbcore mapping in the SDK is correct.
		switch mechanism {
		case ScramSha512SaslMechanism:
			out = append(out, gocbcore.ScramSha512AuthMechanism)
		case ScramSha256SaslMechanism:
			out = append(out, gocbcore.ScramSha256AuthMechanism)
		case ScramSha1SaslMechanism:
			out = append(out, gocbcore.ScramSha1AuthMechanism)
		case PlainSaslMechanism:
			out = append(out, gocbcore.PlainAuthMechanism)
		case OAuthBearerSaslMechasnism:
			out = append(out, gocbcore.OAuthBearerAuthMechanism)
		default:
			return nil, fmt.Errorf("unknown mechanism: %v", mechanism)
		}
	}
	return out, nil
}
