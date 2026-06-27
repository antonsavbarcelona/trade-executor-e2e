package tests

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"TradeExecutore2e/internal/client"
)

// minimalValidBody отправляем валидное тело во всех auth-тестах,
// чтобы доказать что реджект идёт именно от auth, а не от validation.
func minimalValidBody() client.ExecutionRequest {
	return client.ExecutionRequest{
		CommandID:   fmt.Sprintf("auth-cmd-%d", time.Now().UnixNano()),
		AccountID:   "account-auth-test",
		Environment: "testnet",
		Market:      "BTC",
		Side:        "buy",
		OrderType:   "market",
		Size:        &client.SizeInput{Type: "quote", Currency: "USD", Amount: "100.00"},
	}
}

func assertUnauthorized(t *testing.T, resp *http.Response) {
	t.Helper()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("status = %d, want 401", resp.StatusCode)
	}
	body, err := client.DecodeJSON[client.ErrorResponse](resp)
	if err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Error != "UNAUTHORIZED" {
		t.Errorf("error = %q, want UNAUTHORIZED", body.Error)
	}
}

// 1.1 POST без Authorization
func TestAuth_NoToken_Returns401(t *testing.T) {
	resp, err := apiClient.CreateExecutionWithAuthHeader(minimalValidBody(), "")
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	assertUnauthorized(t, resp)
}

// 1.2 POST с неправильным токеном
func TestAuth_WrongToken_Returns401(t *testing.T) {
	resp, err := apiClient.CreateExecutionWithAuthHeader(minimalValidBody(), "Bearer wrong-token")
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	assertUnauthorized(t, resp)
}

// 1.3 POST с неправильным форматом Authorization
func TestAuth_WrongFormat_Returns401(t *testing.T) {
	cases := []struct {
		name   string
		header string
	}{
		{"token_scheme", "Token abc"},
		{"basic_scheme", "Basic abc"},
		{"bearer_no_value", "Bearer"},
		{"bearer_empty_value", "Bearer "},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := apiClient.CreateExecutionWithAuthHeader(minimalValidBody(), tc.header)
			if err != nil {
				t.Fatalf("request failed: %v", err)
			}
			defer resp.Body.Close()

			assertUnauthorized(t, resp)
		})
	}
}

// 1.4 POST с правильным токеном, но невалидным body → не 401, а 400
// Доказывает что auth реально отрабатывает и пропускает запрос дальше.
func TestAuth_ValidToken_InvalidBody_Returns400(t *testing.T) {
	resp, err := apiClient.CreateExecution(map[string]interface{}{}, true)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusUnauthorized {
		t.Fatal("got 401 — auth rejected valid token, something is wrong")
	}
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", resp.StatusCode)
	}
}
