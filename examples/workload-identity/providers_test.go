package main

import (
	"context"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/cntryl/fitz-go/fitz"
	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
)

type stsDouble func(context.Context, *sts.GetWebIdentityTokenInput) (*sts.GetWebIdentityTokenOutput, error)

func (s stsDouble) GetWebIdentityToken(ctx context.Context, params *sts.GetWebIdentityTokenInput, _ ...func(*sts.Options)) (*sts.GetWebIdentityTokenOutput, error) {
	return s(ctx, params)
}

type entraDouble func(context.Context, policy.TokenRequestOptions) (azcore.AccessToken, error)

func (e entraDouble) GetToken(ctx context.Context, params policy.TokenRequestOptions) (azcore.AccessToken, error) {
	return e(ctx, params)
}

func providerDouble(t *testing.T, identity string, acquire func(context.Context) (string, time.Time, error)) fitz.TokenProvider {
	t.Helper()
	switch identity {
	case "aws":
		return awsProvider(stsDouble(func(ctx context.Context, request *sts.GetWebIdentityTokenInput) (*sts.GetWebIdentityTokenOutput, error) {
			if len(request.Audience) != 1 || request.Audience[0] != "https://fitz.example.com/worker" ||
				aws.ToString(request.SigningAlgorithm) != "RS256" || aws.ToInt32(request.DurationSeconds) != 300 {
				t.Error("unexpected STS token request")
			}
			token, expires, err := acquire(ctx)
			return &sts.GetWebIdentityTokenOutput{WebIdentityToken: &token, Expiration: &expires}, err
		}), "https://fitz.example.com/worker")
	case "azure":
		return azureProvider(entraDouble(func(ctx context.Context, request policy.TokenRequestOptions) (azcore.AccessToken, error) {
			if len(request.Scopes) != 1 || request.Scopes[0] != "api://fitz/.default" {
				t.Error("unexpected Entra token request")
			}
			token, expires, err := acquire(ctx)
			return azcore.AccessToken{Token: token, ExpiresOn: expires}, err
		}), "api://fitz/.default")
	default:
		t.Fatalf("unexpected identity %q", identity)
		return nil
	}
}

func TestShouldRejectNearExpiryProviderToken(t *testing.T) {
	for _, identity := range []string{"aws", "azure"} {
		t.Run(identity, func(t *testing.T) {
			// Arrange
			provider := providerDouble(t, identity, func(context.Context) (string, time.Time, error) {
				return "near-expiry", time.Now().Add(15 * time.Second), nil
			})

			// Act
			token, err := provider(t.Context())

			// Assert
			require.ErrorContains(t, err, "no usable token")
			require.Empty(t, token)
		})
	}
}

func TestShouldPropagateCanceledContextToProvider(t *testing.T) {
	for _, identity := range []string{"aws", "azure"} {
		t.Run(identity, func(t *testing.T) {
			// Arrange
			ctx, cancel := context.WithCancel(t.Context())
			provider := providerDouble(t, identity, func(providerCtx context.Context) (string, time.Time, error) {
				cancel()
				return "", time.Time{}, providerCtx.Err()
			})

			// Act
			_, err := provider(ctx)

			// Assert
			require.ErrorIs(t, err, context.Canceled)
		})
	}
}

func TestShouldReopenRotatedProjectedToken(t *testing.T) {
	// Arrange
	path := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(path, []byte("first\n"), 0o600))
	provider := projectedProvider(path)

	// Act
	first, firstErr := provider(t.Context())
	require.NoError(t, os.WriteFile(path+".next", []byte("next\n"), 0o600))
	require.NoError(t, os.Rename(path+".next", path))
	next, nextErr := provider(t.Context())

	// Assert
	require.NoError(t, errors.Join(firstErr, nextErr))
	require.Equal(t, []string{"first", "next"}, []string{first, next})
}

type metadataDouble func(context.Context, string) (string, error)

func (m metadataDouble) GetWithContext(ctx context.Context, suffix string) (string, error) {
	return m(ctx, suffix)
}

func TestShouldRequestTheBrokerAudienceFromGoogleMetadata(t *testing.T) {
	// Arrange
	const audience = "https://fitz.example.com/worker"
	claims := jwt.RegisteredClaims{ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Minute))}
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte("loopback-test-secret"))
	require.NoError(t, err)
	provider := googleProvider(metadataDouble(func(_ context.Context, suffix string) (string, error) {
		path, query, _ := strings.Cut(suffix, "?")
		require.Equal(t, "instance/service-accounts/default/identity", path)
		values, err := url.ParseQuery(query)
		require.NoError(t, err)
		require.Equal(t, audience, values.Get("audience"))
		return token, nil
	}), audience)

	// Act
	actual, err := provider(t.Context())

	// Assert
	require.NoError(t, err)
	require.Equal(t, token, actual)
}
