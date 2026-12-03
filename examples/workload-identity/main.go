package main

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"cloud.google.com/go/compute/metadata"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/cntryl/fitz-go/fitz"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil && ctx.Err() == nil {
		// Credential errors can contain provider response details.
		fmt.Fprintln(os.Stderr, "Fitz connection failed. Check the endpoint, identity, and broker grant.")
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	endpoint := os.Getenv("FITZ_ENDPOINT")
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Scheme != "wss" || parsed.Hostname() == "" || parsed.User != nil {
		return errors.New("FITZ_ENDPOINT must be a wss:// URL without user information")
	}
	token, err := provider(ctx)
	if err != nil {
		return err
	}
	client := fitz.NewClient(endpoint, token)
	defer client.Close()
	if err := client.Connect(ctx); err != nil {
		return err
	}
	fmt.Println("Connected to Fitz. Press Ctrl+C to close.")
	<-ctx.Done()
	return nil
}

func provider(ctx context.Context) (fitz.TokenProvider, error) {
	audience := strings.TrimSpace(os.Getenv("FITZ_AUDIENCE"))
	switch os.Getenv("FITZ_IDENTITY") {
	case "aws":
		region := strings.TrimSpace(os.Getenv("AWS_REGION"))
		if region == "" || strings.EqualFold(region, "aws-global") || audience == "" {
			return nil, errors.New("set AWS_REGION to a regional endpoint and set FITZ_AUDIENCE")
		}
		cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(region))
		if err != nil {
			return nil, err
		}
		return awsProvider(sts.NewFromConfig(cfg), audience), nil
	case "azure":
		scope := strings.TrimSpace(os.Getenv("FITZ_AZURE_SCOPE"))
		if !strings.HasSuffix(scope, "/.default") {
			return nil, errors.New("FITZ_AZURE_SCOPE must end in /.default")
		}
		opts := azidentity.ManagedIdentityCredentialOptions{}
		if clientID := os.Getenv("AZURE_CLIENT_ID"); clientID != "" {
			opts.ID = azidentity.ClientID(clientID)
		}
		credential, err := azidentity.NewManagedIdentityCredential(&opts)
		if err != nil {
			return nil, err
		}
		return azureProvider(credential, scope), nil
	case "google":
		if audience == "" {
			return nil, errors.New("set FITZ_AUDIENCE")
		}
		return googleProvider(metadata.NewClient(nil), audience), nil
	case "kubernetes":
		if path := os.Getenv("FITZ_TOKEN_FILE"); path != "" {
			return projectedProvider(path), nil
		}
		return nil, errors.New("set FITZ_TOKEN_FILE")
	default:
		return nil, errors.New("FITZ_IDENTITY must be aws, azure, google, or kubernetes")
	}
}
