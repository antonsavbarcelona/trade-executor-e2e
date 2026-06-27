package tests

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"TradeExecutore2e/internal/client"
)

func skipIfNoDB(t *testing.T) {
	t.Helper()
	if dbPool == nil {
		t.Skip("TEST_DB_URL not set — skipping DB assertions")
	}
}

func countExecutions(t *testing.T, commandID string) int {
	t.Helper()
	var n int
	err := dbPool.QueryRow(context.Background(),
		"SELECT COUNT(*) FROM executions WHERE command_id = $1", commandID,
	).Scan(&n)
	if err != nil {
		t.Fatalf("count executions: %v", err)
	}
	return n
}

func countEvents(t *testing.T, executionID, eventType string) int {
	t.Helper()
	var n int
	err := dbPool.QueryRow(context.Background(),
		"SELECT COUNT(*) FROM execution_events WHERE execution_id = $1 AND type = $2",
		executionID, eventType,
	).Scan(&n)
	if err != nil {
		t.Fatalf("count events: %v", err)
	}
	return n
}

func executionIDByCommandID(t *testing.T, commandID string) string {
	t.Helper()
	var id string
	err := dbPool.QueryRow(context.Background(),
		"SELECT id FROM executions WHERE command_id = $1", commandID,
	).Scan(&id)
	if err != nil {
		t.Fatalf("get execution id: %v", err)
	}
	return id
}

// 4.1 Sequential replay

func TestIdempotency_SequentialReplay(t *testing.T) {
	req := client.ExecutionRequest{
		CommandID:   fmt.Sprintf("idem-seq-%d", time.Now().UnixNano()),
		AccountID:   "account-idem",
		Environment: "testnet",
		Market:      "BTC",
		Side:        "buy",
		OrderType:   "market",
		Size:        &client.SizeInput{Type: "quote", Currency: "USD", Amount: "100.00"},
	}

	resp1, err := apiClient.CreateExecution(req, true)
	if err != nil {
		t.Fatalf("first request: %v", err)
	}
	first, err := client.DecodeJSON[client.ExecutionResponse](resp1)
	if err != nil {
		t.Fatalf("decode first: %v", err)
	}
	if resp1.StatusCode != http.StatusAccepted {
		t.Fatalf("first status = %d, want 202", resp1.StatusCode)
	}

	resp2, err := apiClient.CreateExecution(req, true)
	if err != nil {
		t.Fatalf("second request: %v", err)
	}
	second, err := client.DecodeJSON[client.ExecutionResponse](resp2)
	if err != nil {
		t.Fatalf("decode second: %v", err)
	}

	if resp2.StatusCode != http.StatusOK {
		t.Errorf("replay status = %d, want 200", resp2.StatusCode)
	}
	if second.ExecutionID != first.ExecutionID {
		t.Errorf("replay execution_id = %q, want %q", second.ExecutionID, first.ExecutionID)
	}
	if !second.IdempotentReplay {
		t.Error("idempotent_replay = false, want true")
	}

	skipIfNoDB(t)

	if n := countExecutions(t, req.CommandID); n != 1 {
		t.Errorf("executions count = %d, want 1", n)
	}
	if n := countEvents(t, first.ExecutionID, "COMMAND_ACCEPTED"); n != 1 {
		t.Errorf("COMMAND_ACCEPTED count = %d, want 1", n)
	}
	if n := countEvents(t, first.ExecutionID, "EXECUTION_QUEUED"); n != 1 {
		t.Errorf("EXECUTION_QUEUED count = %d, want 1", n)
	}
}

// 4.2 Same command_id, different body
// Сервис сейчас возвращает 200 replay — это gap.
// Тест зафиксирует желаемое поведение: 409 IDEMPOTENCY_CONFLICT.

func TestIdempotency_DifferentBody_Returns409(t *testing.T) {
	commandID := fmt.Sprintf("idem-diff-%d", time.Now().UnixNano())

	first := client.ExecutionRequest{
		CommandID:   commandID,
		AccountID:   "account-idem",
		Environment: "testnet",
		Market:      "BTC",
		Side:        "buy",
		OrderType:   "market",
		Size:        &client.SizeInput{Type: "quote", Currency: "USD", Amount: "25.00"},
	}
	second := client.ExecutionRequest{
		CommandID:   commandID,
		AccountID:   "account-idem",
		Environment: "testnet",
		Market:      "ETH",
		Side:        "sell",
		OrderType:   "market",
		Size:        &client.SizeInput{Type: "quote", Currency: "USD", Amount: "999.00"},
	}

	resp1, err := apiClient.CreateExecution(first, true)
	if err != nil {
		t.Fatalf("first request: %v", err)
	}
	resp1.Body.Close()
	if resp1.StatusCode != http.StatusAccepted {
		t.Fatalf("first status = %d, want 202", resp1.StatusCode)
	}

	resp2, err := apiClient.CreateExecution(second, true)
	if err != nil {
		t.Fatalf("second request: %v", err)
	}
	defer resp2.Body.Close()

	// TODO: сервис должен вернуть 409 IDEMPOTENCY_CONFLICT.
	// Сейчас возвращает 200 — нужно добавить сравнение raw_command_json в repository.
	if resp2.StatusCode != http.StatusConflict {
		t.Errorf("status = %d, want 409 (known gap — service returns 200 replay regardless of body diff)", resp2.StatusCode)
	}
	body, err := client.DecodeJSON[client.ErrorResponse](resp2)
	if err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Error != "IDEMPOTENCY_CONFLICT" {
		t.Errorf("error = %q, want IDEMPOTENCY_CONFLICT", body.Error)
	}
}

// 4.3 Concurrent same command_id

func TestIdempotency_ConcurrentSameCommandID(t *testing.T) {
	const n = 20
	req := client.ExecutionRequest{
		CommandID:   fmt.Sprintf("idem-conc-%d", time.Now().UnixNano()),
		AccountID:   "account-idem",
		Environment: "testnet",
		Market:      "BTC",
		Side:        "buy",
		OrderType:   "market",
		Size:        &client.SizeInput{Type: "quote", Currency: "USD", Amount: "50.00"},
	}

	type result struct {
		status      int
		executionID string
	}
	results := make([]result, n)
	var wg sync.WaitGroup

	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			resp, err := apiClient.CreateExecution(req, true)
			if err != nil {
				results[i] = result{status: -1}
				return
			}
			body, _ := client.DecodeJSON[client.ExecutionResponse](resp)
			results[i] = result{status: resp.StatusCode, executionID: body.ExecutionID}
		}(i)
	}
	wg.Wait()

	var accepted, replayed int
	executionIDs := map[string]bool{}
	for _, r := range results {
		switch r.status {
		case http.StatusAccepted:
			accepted++
		case http.StatusOK:
			replayed++
		default:
			t.Errorf("unexpected status %d", r.status)
		}
		if r.executionID != "" {
			executionIDs[r.executionID] = true
		}
	}

	if accepted != 1 {
		t.Errorf("202 count = %d, want 1", accepted)
	}
	if replayed != n-1 {
		t.Errorf("200 count = %d, want %d", replayed, n-1)
	}
	if len(executionIDs) != 1 {
		t.Errorf("distinct execution_ids = %d, want 1", len(executionIDs))
	}

	skipIfNoDB(t)

	if count := countExecutions(t, req.CommandID); count != 1 {
		t.Errorf("executions count = %d, want 1", count)
	}
	execID := executionIDByCommandID(t, req.CommandID)
	if n := countEvents(t, execID, "COMMAND_ACCEPTED"); n != 1 {
		t.Errorf("COMMAND_ACCEPTED count = %d, want 1", n)
	}
	if n := countEvents(t, execID, "EXECUTION_QUEUED"); n != 1 {
		t.Errorf("EXECUTION_QUEUED count = %d, want 1", n)
	}
}

// 4.4 Concurrent different command_ids

func TestIdempotency_ConcurrentDifferentCommandIDs(t *testing.T) {
	const n = 20
	base := time.Now().UnixNano()

	type result struct {
		commandID   string
		executionID string
		status      int
	}
	results := make([]result, n)
	var wg sync.WaitGroup
	var errCount atomic.Int32

	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			req := client.ExecutionRequest{
				CommandID:   fmt.Sprintf("idem-diff-conc-%d-%d", base, i),
				AccountID:   "account-idem",
				Environment: "testnet",
				Market:      "BTC",
				Side:        "buy",
				OrderType:   "market",
				Size:        &client.SizeInput{Type: "quote", Currency: "USD", Amount: "10.00"},
			}
			resp, err := apiClient.CreateExecution(req, true)
			if err != nil {
				errCount.Add(1)
				return
			}
			body, _ := client.DecodeJSON[client.ExecutionResponse](resp)
			results[i] = result{
				commandID:   req.CommandID,
				executionID: body.ExecutionID,
				status:      resp.StatusCode,
			}
		}(i)
	}
	wg.Wait()

	if errCount.Load() > 0 {
		t.Fatalf("%d requests failed with network error", errCount.Load())
	}

	for _, r := range results {
		if r.status != http.StatusAccepted {
			t.Errorf("command %s: status = %d, want 202", r.commandID, r.status)
		}
	}

	skipIfNoDB(t)

	ctx := context.Background()
	for _, r := range results {
		if r.commandID == "" {
			continue
		}
		if count := countExecutions(t, r.commandID); count != 1 {
			t.Errorf("command %s: executions count = %d, want 1", r.commandID, count)
		}
		if count := countEvents(t, r.executionID, "COMMAND_ACCEPTED"); count != 1 {
			t.Errorf("execution %s: COMMAND_ACCEPTED count = %d, want 1", r.executionID, count)
		}
		if count := countEvents(t, r.executionID, "EXECUTION_QUEUED"); count != 1 {
			t.Errorf("execution %s: EXECUTION_QUEUED count = %d, want 1", r.executionID, count)
		}
		if err := waitForEvent(ctx, r.executionID, "WORKER_JOB_RECEIVED", 30*time.Second); err != nil {
			t.Errorf("execution %s: %v", r.executionID, err)
		}
	}
}
