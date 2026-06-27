package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"TradeExecutore2e/internal/client"
)

// 1. Full happy path pipeline — главный regression-тест всего слоя.

func TestHappyPath_FullPipeline(t *testing.T) {
	skipIfNoDB(t)

	ctx := context.Background()

	req := client.ExecutionRequest{
		CommandID:   fmt.Sprintf("happy-%d", time.Now().UnixNano()),
		AccountID:   "account-happy",
		Environment: "testnet",
		Market:      "BTC",
		Side:        "buy",
		OrderType:   "market",
		Size:        &client.SizeInput{Type: "quote", Currency: "USD", Amount: "150.00"},
	}

	resp, err := apiClient.CreateExecution(req, true)
	if err != nil {
		t.Fatalf("POST /v1/executions: %v", err)
	}
	body, err := client.DecodeJSON[client.ExecutionResponse](resp)
	if err != nil {
		t.Fatalf("decode response: %v", err)
	}

	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", resp.StatusCode)
	}
	if body.ExecutionID == "" {
		t.Fatal("execution_id is empty")
	}
	if body.CommandID != req.CommandID {
		t.Errorf("command_id = %q, want %q", body.CommandID, req.CommandID)
	}
	if body.IdempotentReplay {
		t.Error("idempotent_replay should be false on first request")
	}

	// DB: статус queued или processing (worker может уже забрать задачу)
	var status string
	if err := dbPool.QueryRow(ctx,
		"SELECT status FROM executions WHERE id = $1", body.ExecutionID,
	).Scan(&status); err != nil {
		t.Fatalf("query status: %v", err)
	}
	if status != "queued" && status != "processing" {
		t.Errorf("status = %q, want queued or processing", status)
	}

	// DB: COMMAND_ACCEPTED
	if n := countEvents(t, body.ExecutionID, "COMMAND_ACCEPTED"); n != 1 {
		t.Errorf("COMMAND_ACCEPTED count = %d, want 1", n)
	}

	// DB: EXECUTION_QUEUED
	if n := countEvents(t, body.ExecutionID, "EXECUTION_QUEUED"); n != 1 {
		t.Errorf("EXECUTION_QUEUED count = %d, want 1", n)
	}

	// DB: WORKER_JOB_RECEIVED (eventually)
	if err := waitForEvent(ctx, body.ExecutionID, "WORKER_JOB_RECEIVED", 15*time.Second); err != nil {
		t.Fatalf("worker did not process job: %v", err)
	}

	// DB: stream_message_id заполнен в WORKER_JOB_RECEIVED
	var payload []byte
	if err := dbPool.QueryRow(ctx,
		"SELECT payload_json FROM execution_events WHERE execution_id = $1 AND type = 'WORKER_JOB_RECEIVED'",
		body.ExecutionID,
	).Scan(&payload); err != nil {
		t.Fatalf("query payload: %v", err)
	}
	var data map[string]interface{}
	if err := json.Unmarshal(payload, &data); err != nil {
		t.Fatalf("parse payload: %v", err)
	}
	if streamMsgID, _ := data["stream_msg_id"].(string); streamMsgID == "" {
		t.Error("stream_msg_id is empty in WORKER_JOB_RECEIVED payload")
	}
}

// 12. API и worker смотрят в одну БД.
// Если API пишет в один DB, а worker в другой — WORKER_JOB_RECEIVED никогда не появится.

func TestEnvMismatch_WorkerAndAPIShareDB(t *testing.T) {
	skipIfNoDB(t)

	ctx := context.Background()

	req := client.ExecutionRequest{
		CommandID:   fmt.Sprintf("env-check-%d", time.Now().UnixNano()),
		AccountID:   "account-env",
		Environment: "testnet",
		Market:      "ETH",
		Side:        "sell",
		OrderType:   "market",
		Size:        &client.SizeInput{Type: "quote", Currency: "USD", Amount: "50.00"},
	}

	resp, err := apiClient.CreateExecution(req, true)
	if err != nil {
		t.Fatalf("create execution: %v", err)
	}
	body, err := client.DecodeJSON[client.ExecutionResponse](resp)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", resp.StatusCode)
	}

	// Execution должна существовать в той же DB что видит тест.
	if n := countExecutions(t, req.CommandID); n != 1 {
		t.Fatalf("execution not found in DB — API and test may use different databases")
	}

	// Worker должен записать event в ту же DB.
	if err := waitForEvent(ctx, body.ExecutionID, "WORKER_JOB_RECEIVED", 15*time.Second); err != nil {
		t.Errorf("worker event not found — API/worker may use different DB or Redis: %v", err)
	}
}
