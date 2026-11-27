package auth

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
)

const gdriveScope = "https://www.googleapis.com/auth/drive"

// GDriveOAuthConfig constructs an OAuth2 configuration for Google Drive.
func GDriveOAuthConfig(clientID, clientSecret, redirectURL string) *oauth2.Config {
	if redirectURL == "" {
		redirectURL = "http://localhost:8085/callback"
	}
	return &oauth2.Config{
		ClientID:     clientID,
		ClientSecret: clientSecret,
		RedirectURL:  redirectURL,
		Scopes:       []string{gdriveScope},
		Endpoint:     google.Endpoint,
	}
}

// AuthenticateGDriveHeadless runs a headless OAuth2 PKCE flow where the user pastes the callback URL or code.
func AuthenticateGDriveHeadless(ctx context.Context, cfg *oauth2.Config, in io.Reader, out io.Writer) (*oauth2.Token, error) {
	state, err := randomState()
	if err != nil {
		return nil, fmt.Errorf("generate oauth state: %w", err)
	}
	verifier := oauth2.GenerateVerifier()
	authURL := cfg.AuthCodeURL(
		state,
		oauth2.AccessTypeOffline,
		oauth2.ApprovalForce,
		oauth2.S256ChallengeOption(verifier),
	)

	if _, err := fmt.Fprintf(out, "\nOpen this URL in any browser and authorize Google Drive:\n\n%s\n\nPaste the full redirect URL (or authorization code) here: ", authURL); err != nil {
		return nil, fmt.Errorf("write prompt: %w", err)
	}

	line, err := readLine(ctx, in)
	if err != nil {
		return nil, err
	}
	code, err := ExtractAuthCode(line, state)
	if err != nil {
		return nil, err
	}
	tok, err := cfg.Exchange(ctx, code, oauth2.VerifierOption(verifier))
	if err != nil {
		return nil, fmt.Errorf("exchange google auth code: %w", err)
	}
	return tok, nil
}

// ExtractAuthCode extracts an authorization code from either a pasted redirect URL or a raw code string.
func ExtractAuthCode(rawInput, expectedState string) (string, error) {
	trimmed := strings.TrimSpace(rawInput)
	if trimmed == "" {
		return "", errors.New("empty authorization input")
	}
	if strings.HasPrefix(trimmed, "http://") || strings.HasPrefix(trimmed, "https://") {
		parsed, err := url.Parse(trimmed)
		if err != nil {
			return "", fmt.Errorf("parse redirect URL: %w", err)
		}
		q := parsed.Query()
		if errDesc := q.Get("error"); errDesc != "" {
			return "", fmt.Errorf("oauth provider error: %s", errDesc)
		}
		if expectedState != "" && q.Get("state") != expectedState {
			return "", errors.New("oauth state mismatch")
		}
		code := strings.TrimSpace(q.Get("code"))
		if code == "" {
			return "", errors.New("redirect URL missing code parameter")
		}
		return code, nil
	}
	return trimmed, nil
}

func randomState() (string, error) {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func readLine(ctx context.Context, r io.Reader) (string, error) {
	type readRes struct {
		line string
		err  error
	}
	ch := make(chan readRes, 1)
	go func() {
		reader := bufio.NewReader(r)
		line, err := reader.ReadString('\n')
		if errors.Is(err, io.EOF) && strings.TrimSpace(line) != "" {
			err = nil
		}
		ch <- readRes{line: line, err: err}
	}()

	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case res := <-ch:
		if res.err != nil {
			return "", fmt.Errorf("read authorization input: %w", res.err)
		}
		return res.line, nil
	}
}
