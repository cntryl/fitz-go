package main

import (
	"context"
	"errors"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/cntryl/fitz-go/fitz"
	"github.com/golang-jwt/jwt/v5"
)

type stsClient interface {
	GetWebIdentityToken(context.Context, *sts.GetWebIdentityTokenInput, ...func(*sts.Options)) (*sts.GetWebIdentityTokenOutput, error)
}

func awsProvider(client stsClient, audience string) fitz.TokenProvider {
	return func(ctx context.Context) (string, error) {
		response, err := client.GetWebIdentityToken(ctx, &sts.GetWebIdentityTokenInput{
			Audience: []string{audience}, SigningAlgorithm: aws.String("RS256"), DurationSeconds: aws.Int32(300),
		})
		if err != nil {
			return "", err
		}
		return requireFresh(aws.ToString(response.WebIdentityToken), aws.ToTime(response.Expiration))
	}
}

func azureProvider(credential azcore.TokenCredential, scope string) fitz.TokenProvider {
	return func(ctx context.Context) (string, error) {
		response, err := credential.GetToken(ctx, policy.TokenRequestOptions{Scopes: []string{scope}})
		if err != nil {
			return "", err
		}
		return requireFresh(response.Token, response.ExpiresOn)
	}
}

type metadataClient interface {
	GetWithContext(context.Context, string) (string, error)
}

func googleProvider(client metadataClient, audience string) fitz.TokenProvider {
	query := url.Values{"audience": {audience}}
	return func(ctx context.Context) (string, error) {
		token, err := client.GetWithContext(ctx, "instance/service-accounts/default/identity?"+query.Encode())
		if err != nil {
			return "", err
		}
		// Only read the lifetime here. Fitz verifies the token's signature and claims.
		claims := jwt.RegisteredClaims{}
		if _, _, err := jwt.NewParser().ParseUnverified(token, &claims); err != nil || claims.ExpiresAt == nil {
			return "", errors.New("Google metadata returned an invalid ID token")
		}
		return requireFresh(token, claims.ExpiresAt.Time)
	}
}

func projectedProvider(path string) fitz.TokenProvider {
	return func(ctx context.Context) (string, error) {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		body, err := os.ReadFile(path)
		if err != nil {
			return "", err
		}
		if err := ctx.Err(); err != nil {
			return "", err
		}
		token := strings.TrimSpace(string(body))
		if token == "" {
			return "", errors.New("the projected ServiceAccount token file is empty")
		}
		return token, nil
	}
}

func requireFresh(token string, expiry time.Time) (string, error) {
	if strings.TrimSpace(token) == "" || !expiry.After(time.Now().Add(30*time.Second)) {
		return "", errors.New("the identity provider returned no usable token")
	}
	return token, nil
}
