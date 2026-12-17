package jwt_test

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"testing"

	"github.com/buildbarn/bb-storage/pkg/jwt"
	configuration "github.com/buildbarn/bb-storage/pkg/proto/configuration/jwt"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/go-jose/go-jose/v4"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNewAuthorizationHeaderParserFromConfigurationMaximumCacheSize(t *testing.T) {
	// An omitted maximum_cache_size field defaults to zero under
	// proto3 semantics. A non-positive value must be rejected at
	// configuration load time, as a value of zero or less would
	// otherwise cause the eviction loop in ParseAuthorizationHeaders
	// to operate on an empty eviction set and panic on the first
	// request carrying an Authorization header.
	for _, testCase := range []struct {
		maximumCacheSize int32
		wantError        error
	}{
		{
			maximumCacheSize: -1,
			wantError:        status.Error(codes.InvalidArgument, "maximum_cache_size must be greater than zero"),
		},
		{
			maximumCacheSize: 0,
			wantError:        status.Error(codes.InvalidArgument, "maximum_cache_size must be greater than zero"),
		},
		{
			// A strictly positive value must pass the cache
			// size validation and proceed to subsequent
			// checks, where it fails because no JWKS is
			// provided.
			maximumCacheSize: 1,
			wantError:        status.Error(codes.InvalidArgument, "No key type provided"),
		},
	} {
		testCase := testCase
		t.Run(fmt.Sprintf("MaximumCacheSize%d", testCase.maximumCacheSize), func(t *testing.T) {
			config := &configuration.AuthorizationHeaderParserConfiguration{
				MaximumCacheSize: testCase.maximumCacheSize,
			}
			_, err := jwt.NewAuthorizationHeaderParserFromConfiguration(config, nil)
			testutil.RequireEqualStatus(t, testCase.wantError, err)
		})
	}
}

// TestNewSignatureValidatorFromJSONWebKeySet checks that keys of identity
// providers are loaded correctly. The key set is written out in full, so
// that the test doesn't depend on how the JOSE library generates it.
func TestNewSignatureValidatorFromJSONWebKeySet(t *testing.T) {
	encode := base64.RawURLEncoding.EncodeToString
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	ecdsaKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	ed25519PublicKey, ed25519PrivateKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	rsaJWK := fmt.Sprintf(
		`{"kty": "RSA", "use": "sig", "alg": "RS256", "kid": "rsa", "n": %#v, "e": %#v, "issuer": "https://example.com/"}`,
		encode(rsaKey.N.Bytes()),
		encode(big.NewInt(int64(rsaKey.E)).Bytes()),
	)
	ecdsaJWK := fmt.Sprintf(
		`{"kty": "EC", "use": "sig", "crv": "P-256", "kid": "ecdsa", "x": %#v, "y": %#v}`,
		encode(ecdsaKey.X.FillBytes(make([]byte, 32))),
		encode(ecdsaKey.Y.FillBytes(make([]byte, 32))),
	)
	ed25519JWK := fmt.Sprintf(
		`{"kty": "OKP", "use": "sig", "crv": "Ed25519", "kid": "ed25519", "x": %#v}`,
		encode(ed25519PublicKey),
	)
	load := func(jwks string) (jwt.SignatureValidator, error) {
		var keySet jose.JSONWebKeySet
		if err := json.Unmarshal([]byte(jwks), &keySet); err != nil {
			return nil, err
		}
		return jwt.NewSignatureValidatorFromJSONWebKeySet(&keySet)
	}

	t.Run("Success", func(t *testing.T) {
		signatureValidator, err := load(`{"keys": [` + rsaJWK + `, ` + ecdsaJWK + `, ` + ed25519JWK + `]}`)
		require.NoError(t, err)

		message := "header.payload"
		hash := sha256.Sum256([]byte(message))
		rsaSignature, err := rsa.SignPKCS1v15(rand.Reader, rsaKey, crypto.SHA256, hash[:])
		require.NoError(t, err)
		r, s, err := ecdsa.Sign(rand.Reader, ecdsaKey, hash[:])
		require.NoError(t, err)
		ecdsaSignature := append(r.FillBytes(make([]byte, 32)), s.FillBytes(make([]byte, 32))...)

		for _, testCase := range []struct {
			algorithm string
			keyID     string
			signature []byte
		}{
			{algorithm: "RS256", keyID: "rsa", signature: rsaSignature},
			{algorithm: "ES256", keyID: "ecdsa", signature: ecdsaSignature},
			{algorithm: "EdDSA", keyID: "ed25519", signature: ed25519.Sign(ed25519PrivateKey, []byte(message))},
		} {
			t.Run(testCase.algorithm, func(t *testing.T) {
				otherKeyID := "other"
				require.True(t, signatureValidator.ValidateSignature(testCase.algorithm, &testCase.keyID, message, testCase.signature))
				require.True(t, signatureValidator.ValidateSignature(testCase.algorithm, nil, message, testCase.signature))
				require.False(t, signatureValidator.ValidateSignature(testCase.algorithm, &otherKeyID, message, testCase.signature))
				require.False(t, signatureValidator.ValidateSignature(testCase.algorithm, &testCase.keyID, "header.forged", testCase.signature))
			})
		}
	})

	for name, jwks := range map[string]string{
		"SymmetricKey":          `{"keys": [{"kty": "oct", "kid": "oct", "k": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}]}`,
		"UnknownKeyType":        `{"keys": [` + rsaJWK + `, {"kty": "unknown", "kid": "unknown"}]}`,
		"DuplicateKeyID":        `{"keys": [` + rsaJWK + `, ` + rsaJWK + `]}`,
		"TruncatedEd25519Key":   `{"keys": [{"kty": "OKP", "crv": "Ed25519", "x": "AAAA"}]}`,
		"RSAKeyWithoutExponent": `{"keys": [{"kty": "RSA", "n": "AQAB"}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := load(jwks)
			require.Error(t, err)
		})
	}
}
