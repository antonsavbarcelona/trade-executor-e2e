package tests

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// 8. DB constraints — база сама держит границу независимо от application-валидации.

func insertExecution(ctx context.Context, overrides map[string]interface{}) error {
	base := map[string]interface{}{
		"id":                  fmt.Sprintf("exec_%d", time.Now().UnixNano()),
		"command_id":          fmt.Sprintf("db-cmd-%d", time.Now().UnixNano()),
		"account_id":          "account-db-test",
		"environment":         "testnet",
		"market":              "BTC",
		"side":                "buy",
		"order_type":          "market",
		"size_type":           "quote",
		"size_currency":       "USD",
		"size_amount":         "100.00",
		"reduce_only":         false,
		"slippage_bps":        50,
		"status":              "accepted",
		"raw_command_json":    `{}`,
		"command_fingerprint": fmt.Sprintf("fp-%d", time.Now().UnixNano()),
	}
	for k, v := range overrides {
		base[k] = v
	}

	_, err := dbPool.Exec(ctx, `
		INSERT INTO executions
			(id, command_id, account_id, environment, market, side, order_type,
			 size_type, size_currency, size_amount, reduce_only, slippage_bps,
			 status, raw_command_json, command_fingerprint)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)`,
		base["id"], base["command_id"], base["account_id"], base["environment"],
		base["market"], base["side"], base["order_type"], base["size_type"],
		base["size_currency"], base["size_amount"], base["reduce_only"],
		base["slippage_bps"], base["status"], base["raw_command_json"],
		base["command_fingerprint"],
	)
	return err
}

func TestDBConstraints(t *testing.T) {
	skipIfNoDB(t)
	ctx := context.Background()

	cases := []struct {
		name     string
		override map[string]interface{}
	}{
		{"environment_prod", map[string]interface{}{"environment": "prod"}},
		{"side_long", map[string]interface{}{"side": "long"}},
		{"order_type_stop", map[string]interface{}{"order_type": "stop"}},
		{"size_type_base", map[string]interface{}{"size_type": "base"}},
		{"size_currency_eur", map[string]interface{}{"size_currency": "EUR"}},
		{"size_amount_zero", map[string]interface{}{"size_amount": "0"}},
		{"size_amount_negative", map[string]interface{}{"size_amount": "-1"}},
		{"size_amount_text", map[string]interface{}{"size_amount": "abc"}},
		{"status_filled", map[string]interface{}{"status": "filled"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := insertExecution(ctx, tc.override)
			if err == nil {
				t.Errorf("INSERT with %v should have failed but succeeded", tc.override)
			}
		})
	}
}

func TestDBConstraints_ValidInsert_Succeeds(t *testing.T) {
	skipIfNoDB(t)
	ctx := context.Background()

	if err := insertExecution(ctx, nil); err != nil {
		t.Errorf("valid INSERT failed: %v", err)
	}
}
