package tests

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"TradeExecutore2e/internal/client"
)

// 10. Metadata-only replay — metadata не входит в fingerprint.
// Тот же command_id + те же execution-поля + разный metadata → 200 replay, не 409.

func TestFingerprint_MetadataOnlyChange_Returns200Replay(t *testing.T) {
	commandID := fmt.Sprintf("fp-meta-%d", time.Now().UnixNano())

	base := client.ExecutionRequest{
		CommandID:   commandID,
		AccountID:   "account-fp",
		Environment: "testnet",
		Market:      "BTC",
		Side:        "buy",
		OrderType:   "market",
		Size:        &client.SizeInput{Type: "quote", Currency: "USD", Amount: "100.00"},
		Metadata:    map[string]string{"trace_id": "abc-111"},
	}

	resp1, err := apiClient.CreateExecution(base, true)
	if err != nil {
		t.Fatalf("first request: %v", err)
	}
	resp1.Body.Close()
	if resp1.StatusCode != http.StatusAccepted {
		t.Fatalf("first status = %d, want 202", resp1.StatusCode)
	}

	second := base
	second.Metadata = map[string]string{"trace_id": "def-222"}

	resp2, err := apiClient.CreateExecution(second, true)
	if err != nil {
		t.Fatalf("second request: %v", err)
	}
	defer resp2.Body.Close()

	if resp2.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want 200 (metadata не должна влиять на fingerprint)", resp2.StatusCode)
	}

	body, err := client.DecodeJSON[client.ExecutionResponse](resp2)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !body.IdempotentReplay {
		t.Error("idempotent_replay = false, want true")
	}
}

// 11. Fingerprint conflict — каждое execution-поле входит в fingerprint.
// Тот же command_id + изменён один из execution-полей → 409.

func TestFingerprint_ConflictPerField(t *testing.T) {
	boolTrue := true
	slippage := 200

	cases := []struct {
		name   string
		modify func(r *client.ExecutionRequest)
	}{
		{
			"account_id",
			func(r *client.ExecutionRequest) { r.AccountID = "different-account" },
		},
		{
			"environment",
			func(r *client.ExecutionRequest) { r.Environment = "mainnet" },
		},
		{
			"market",
			func(r *client.ExecutionRequest) { r.Market = "ETH" },
		},
		{
			"side",
			func(r *client.ExecutionRequest) { r.Side = "sell" },
		},
		{
			"order_type",
			func(r *client.ExecutionRequest) { r.OrderType = "limit" },
		},
		{
			"size_amount",
			func(r *client.ExecutionRequest) { r.Size.Amount = "999.00" },
		},
		{
			"reduce_only",
			func(r *client.ExecutionRequest) {
				r.Constraints = &client.Constraints{ReduceOnly: &boolTrue}
			},
		},
		{
			"slippage_bps",
			func(r *client.ExecutionRequest) {
				r.Constraints = &client.Constraints{SlippageBps: &slippage}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			commandID := fmt.Sprintf("fp-conflict-%s-%d", tc.name, time.Now().UnixNano())

			base := client.ExecutionRequest{
				CommandID:   commandID,
				AccountID:   "account-fp",
				Environment: "testnet",
				Market:      "BTC",
				Side:        "buy",
				OrderType:   "market",
				Size:        &client.SizeInput{Type: "quote", Currency: "USD", Amount: "100.00"},
			}

			resp1, err := apiClient.CreateExecution(base, true)
			if err != nil {
				t.Fatalf("first request: %v", err)
			}
			resp1.Body.Close()
			if resp1.StatusCode != http.StatusAccepted {
				t.Fatalf("first status = %d, want 202", resp1.StatusCode)
			}

			modified := base
			modified.Size = &client.SizeInput{
				Type:     base.Size.Type,
				Currency: base.Size.Currency,
				Amount:   base.Size.Amount,
			}
			tc.modify(&modified)

			resp2, err := apiClient.CreateExecution(modified, true)
			if err != nil {
				t.Fatalf("second request: %v", err)
			}
			defer resp2.Body.Close()

			if resp2.StatusCode != http.StatusConflict {
				t.Errorf("changed %s: status = %d, want 409", tc.name, resp2.StatusCode)
			}
			body, err := client.DecodeJSON[client.ErrorResponse](resp2)
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			if body.Error != "IDEMPOTENCY_CONFLICT" {
				t.Errorf("error = %q, want IDEMPOTENCY_CONFLICT", body.Error)
			}
		})
	}
}
