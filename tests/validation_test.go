package tests

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"TradeExecutore2e/internal/client"
)

func assertValidationError(t *testing.T, resp *http.Response, field string) {
	t.Helper()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", resp.StatusCode)
		return
	}
	body, err := client.DecodeJSON[client.ErrorResponse](resp)
	if err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Error != "VALIDATION_ERROR" {
		t.Errorf("error = %q, want VALIDATION_ERROR", body.Error)
	}
	if field == "" {
		return
	}
	for _, d := range body.Details {
		if d.Field == field {
			return
		}
	}
	t.Errorf("expected error for field %q, got details: %+v", field, body.Details)
}

func baseRequest() client.ExecutionRequest {
	return client.ExecutionRequest{
		CommandID:   fmt.Sprintf("val-cmd-%d", time.Now().UnixNano()),
		AccountID:   "account-val",
		Environment: "testnet",
		Market:      "BTC",
		Side:        "buy",
		OrderType:   "market",
		Size:        &client.SizeInput{Type: "quote", Currency: "USD", Amount: "100.00"},
	}
}

// 2.1 Missing required fields

func TestValidation_MissingField(t *testing.T) {
	cases := []struct {
		name  string
		field string
		build func() client.ExecutionRequest
	}{
		{
			"command_id",
			"command_id",
			func() client.ExecutionRequest { r := baseRequest(); r.CommandID = ""; return r },
		},
		{
			"account_id",
			"account_id",
			func() client.ExecutionRequest { r := baseRequest(); r.AccountID = ""; return r },
		},
		{
			"environment",
			"environment",
			func() client.ExecutionRequest { r := baseRequest(); r.Environment = ""; return r },
		},
		{
			"market",
			"market",
			func() client.ExecutionRequest { r := baseRequest(); r.Market = ""; return r },
		},
		{
			"side",
			"side",
			func() client.ExecutionRequest { r := baseRequest(); r.Side = ""; return r },
		},
		{
			"order_type",
			"order_type",
			func() client.ExecutionRequest { r := baseRequest(); r.OrderType = ""; return r },
		},
		{
			"size",
			"size",
			func() client.ExecutionRequest { r := baseRequest(); r.Size = nil; return r },
		},
		{
			"size_amount",
			"size.amount",
			func() client.ExecutionRequest {
				r := baseRequest()
				r.Size = &client.SizeInput{Type: "quote", Currency: "USD", Amount: ""}
				return r
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := apiClient.CreateExecution(tc.build(), true)
			if err != nil {
				t.Fatalf("request failed: %v", err)
			}
			defer resp.Body.Close()
			assertValidationError(t, resp, tc.field)
		})
	}
}

// 2.2 Invalid enums

func TestValidation_InvalidEnum(t *testing.T) {
	cases := []struct {
		name  string
		field string
		build func() client.ExecutionRequest
	}{
		{
			"environment_prod",
			"environment",
			func() client.ExecutionRequest { r := baseRequest(); r.Environment = "prod"; return r },
		},
		{
			"side_long",
			"side",
			func() client.ExecutionRequest { r := baseRequest(); r.Side = "long"; return r },
		},
		{
			"order_type_stop",
			"order_type",
			func() client.ExecutionRequest { r := baseRequest(); r.OrderType = "stop"; return r },
		},
		{
			"size_type_base",
			"size.type",
			func() client.ExecutionRequest {
				r := baseRequest()
				r.Size = &client.SizeInput{Type: "base", Currency: "USD", Amount: "100"}
				return r
			},
		},
		{
			"size_currency_eur",
			"size.currency",
			func() client.ExecutionRequest {
				r := baseRequest()
				r.Size = &client.SizeInput{Type: "quote", Currency: "EUR", Amount: "100"}
				return r
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := apiClient.CreateExecution(tc.build(), true)
			if err != nil {
				t.Fatalf("request failed: %v", err)
			}
			defer resp.Body.Close()
			assertValidationError(t, resp, tc.field)
		})
	}
}

// 2.3 Invalid amount

func TestValidation_InvalidAmount(t *testing.T) {
	cases := []struct {
		name   string
		amount string
		// wantStatus позволяет зафиксировать known deviation от 400.
		wantStatus int
	}{
		{"zero", "0", http.StatusBadRequest},
		{"negative", "-1", http.StatusBadRequest},
		{"not_a_number", "abc", http.StatusBadRequest},
		{"empty_string", "", http.StatusBadRequest},
		{"comma_decimal", "25,00", http.StatusBadRequest},
		// "1e10" принимается Rust f64::parse — это gap: сервис должен
		// ограничить формат только decimal-строками без экспоненты.
		{"scientific_notation", "1e10", http.StatusBadRequest},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := baseRequest()
			r.Size = &client.SizeInput{Type: "quote", Currency: "USD", Amount: tc.amount}

			resp, err := apiClient.CreateExecution(r, true)
			if err != nil {
				t.Fatalf("request failed: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != tc.wantStatus {
				t.Errorf("amount=%q: status = %d, want %d", tc.amount, resp.StatusCode, tc.wantStatus)
			}
		})
	}
}

// 2.4 Payload too large (> 64 KB)

func TestValidation_PayloadTooLarge(t *testing.T) {
	r := baseRequest()
	r.Metadata = strings.Repeat("x", 70_000)

	resp, err := apiClient.CreateExecution(r, true)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Errorf("status = %d, want 413", resp.StatusCode)
	}
	body, err := client.DecodeJSON[client.ErrorResponse](resp)
	if err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Error != "PAYLOAD_TOO_LARGE" {
		t.Errorf("error = %q, want PAYLOAD_TOO_LARGE", body.Error)
	}
}

// 2.5 Malformed JSON

func TestValidation_MalformedJSON(t *testing.T) {
	bearer := "Bearer " + testEnv.apiToken
	resp, err := apiClient.PostRaw(
		"/v1/executions",
		[]byte(`{"command_id": "x", "broken`),
		"application/json",
		bearer,
	)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", resp.StatusCode)
	}
}

// 2.6 Wrong Content-Type
// Текущее поведение: 400 (Axum JsonRejection обёрнут в bad_request).
// Желаемое: 415 Unsupported Media Type — TODO в сервисе.

func TestValidation_WrongContentType(t *testing.T) {
	bearer := "Bearer " + testEnv.apiToken
	resp, err := apiClient.PostRaw(
		"/v1/executions",
		[]byte(`{"command_id":"x"}`),
		"text/plain",
		bearer,
	)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	// Фиксируем текущее поведение: 400.
	// Когда сервис будет возвращать 415 — поменять на http.StatusUnsupportedMediaType.
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("status = %d, want 400 (TODO: 415)", resp.StatusCode)
	}
}
