package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"golang.org/x/oauth2"
)

const (
	defaultMicrosoftAuthBase = "https://login.microsoftonline.com"
	oneDriveScopes           = "Files.ReadWrite.All offline_access User.Read"
)

// OneDriveOAuthConfig returns an OAuth2 configuration for Microsoft Graph / OneDrive.
func OneDriveOAuthConfig(clientID, clientSecret, tenantID, redirectURL string) *oauth2.Config {
	if tenantID == "" {
		tenantID = "common"
	}
	if redirectURL == "" {
		redirectURL = "http://localhost:8085/callback"
	}
	base := fmt.Sprintf("%s/%s/oauth2/v2.0", defaultMicrosoftAuthBase, url.PathEscape(tenantID))
	return &oauth2.Config{
		ClientID:     clientID,
		ClientSecret: clientSecret,
		RedirectURL:  redirectURL,
		Scopes:       strings.Fields(oneDriveScopes),
		Endpoint: oauth2.Endpoint{
			AuthURL:  base + "/authorize",
			TokenURL: base + "/token",
		},
	}
}

// DeviceCodeResponse mirrors Microsoft's OAuth2 device authorization payload.
type DeviceCodeResponse struct {
	DeviceCode      string `json:"device_code"`
	UserCode        string `json:"user_code"`
	VerificationURI string `json:"verification_uri"`
	ExpiresIn       int    `json:"expires_in"`
	Interval        int    `json:"interval"`
	Message         string `json:"message"`
}

// DeviceFlowClient executes Microsoft OAuth2 Device Code authentication.
type DeviceFlowClient struct {
	HTTPClient *http.Client
	BaseURL    string
}

// AuthenticateOneDriveDeviceCode prompts the user with a verification URL/code and polls for the token.
func AuthenticateOneDriveDeviceCode(ctx context.Context, dc DeviceFlowClient, clientID, tenantID string, out io.Writer) (*oauth2.Token, error) {
	resp, err := dc.RequestDeviceCode(ctx, clientID, tenantID)
	if err != nil {
		return nil, err
	}
	msg := resp.Message
	if msg == "" {
		msg = fmt.Sprintf("Open %s and enter code %s to sign in.", resp.VerificationURI, resp.UserCode)
	}
	if _, err := fmt.Fprintf(out, "\n%s\nWaiting for authorization...\n", msg); err != nil {
		return nil, fmt.Errorf("write device code prompt: %w", err)
	}
	return dc.PollDeviceToken(ctx, clientID, tenantID, resp)
}

// RequestDeviceCode initiates Microsoft's device authorization flow.
func (dc DeviceFlowClient) RequestDeviceCode(ctx context.Context, clientID, tenantID string) (DeviceCodeResponse, error) {
	if tenantID == "" {
		tenantID = "common"
	}
	base := dc.baseURL()
	client := dc.httpClient()

	form := url.Values{
		"client_id": {clientID},
		"scope":     {oneDriveScopes},
	}
	endpoint := fmt.Sprintf("%s/%s/oauth2/v2.0/devicecode", base, url.PathEscape(tenantID))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return DeviceCodeResponse{}, fmt.Errorf("build devicecode request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	res, err := client.Do(req)
	if err != nil {
		return DeviceCodeResponse{}, fmt.Errorf("request device code: %w", err)
	}
	defer res.Body.Close()

	body, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if err != nil {
		return DeviceCodeResponse{}, fmt.Errorf("read devicecode response: %w", err)
	}
	if res.StatusCode != http.StatusOK {
		return DeviceCodeResponse{}, fmt.Errorf("devicecode endpoint status %d: %s", res.StatusCode, strings.TrimSpace(string(body)))
	}

	var parsed DeviceCodeResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return DeviceCodeResponse{}, fmt.Errorf("decode devicecode response: %w", err)
	}
	if parsed.DeviceCode == "" {
		return DeviceCodeResponse{}, errors.New("devicecode response missing device_code")
	}
	return parsed, nil
}

// PollDeviceToken polls Microsoft's token endpoint until the user finishes signing in.
func (dc DeviceFlowClient) PollDeviceToken(ctx context.Context, clientID, tenantID string, codeResp DeviceCodeResponse) (*oauth2.Token, error) {
	if tenantID == "" {
		tenantID = "common"
	}
	base := dc.baseURL()
	client := dc.httpClient()

	interval := time.Duration(codeResp.Interval) * time.Second
	if interval <= 0 {
		interval = 5 * time.Second
	}
	deadline := time.Now().Add(time.Duration(codeResp.ExpiresIn) * time.Second)
	if codeResp.ExpiresIn <= 0 {
		deadline = time.Now().Add(15 * time.Minute)
	}

	endpoint := fmt.Sprintf("%s/%s/oauth2/v2.0/token", base, url.PathEscape(tenantID))
	timer := time.NewTimer(interval)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
		}
		if time.Now().After(deadline) {
			return nil, errors.New("device code expired before authorization completed")
		}

		form := url.Values{
			"grant_type":  {"urn:ietf:params:oauth:grant-type:device_code"},
			"client_id":   {clientID},
			"device_code": {codeResp.DeviceCode},
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
		if err != nil {
			return nil, fmt.Errorf("build token poll request: %w", err)
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

		res, err := client.Do(req)
		if err != nil {
			return nil, fmt.Errorf("poll device token: %w", err)
		}
		body, readErr := io.ReadAll(io.LimitReader(res.Body, 1<<20))
		_ = res.Body.Close()
		if readErr != nil {
			return nil, fmt.Errorf("read token poll response: %w", readErr)
		}

		if res.StatusCode == http.StatusOK {
			var tokPayload struct {
				AccessToken  string `json:"access_token"`
				RefreshToken string `json:"refresh_token"`
				TokenType    string `json:"token_type"`
				ExpiresIn    int    `json:"expires_in"`
			}
			if err := json.Unmarshal(body, &tokPayload); err != nil {
				return nil, fmt.Errorf("decode device token: %w", err)
			}
			return &oauth2.Token{
				AccessToken:  tokPayload.AccessToken,
				RefreshToken: tokPayload.RefreshToken,
				TokenType:    tokPayload.TokenType,
				Expiry:       time.Now().Add(time.Duration(tokPayload.ExpiresIn) * time.Second),
			}, nil
		}

		var errPayload struct {
			Error            string `json:"error"`
			ErrorDescription string `json:"error_description"`
		}
		_ = json.Unmarshal(body, &errPayload)
		switch errPayload.Error {
		case "authorization_pending":
			timer.Reset(interval)
		case "slow_down":
			interval += 5 * time.Second
			timer.Reset(interval)
		default:
			return nil, fmt.Errorf("device token error (%s): %s", errPayload.Error, errPayload.ErrorDescription)
		}
	}
}

func (dc DeviceFlowClient) baseURL() string {
	if dc.BaseURL != "" {
		return strings.TrimRight(dc.BaseURL, "/")
	}
	return defaultMicrosoftAuthBase
}

func (dc DeviceFlowClient) httpClient() *http.Client {
	if dc.HTTPClient != nil {
		return dc.HTTPClient
	}
	return &http.Client{Timeout: 30 * time.Second}
}
