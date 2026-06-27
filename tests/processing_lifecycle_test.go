package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"TradeExecutore2e/internal/client"
)

// processingReq builds a valid execution request for processing lifecycle tests.
func processingReq(suffix string) client.ExecutionRequest {
	return client.ExecutionRequest{
		CommandID:   fmt.Sprintf("proc-%s-%d", suffix, time.Now().UnixNano()),
		AccountID:   "account-processing",
		Environment: "testnet",
		Market:      "BTC",
		Side:        "buy",
		OrderType:   "market",
		Size:        &client.SizeInput{Type: "quote", Currency: "USD", Amount: "100.00"},
	}
}

// waitForStatus polls until executions.status equals want.
func waitForStatus(ctx context.Context, executionID, want string, timeout time.Duration) error {
	if dbPool == nil {
		return fmt.Errorf("TEST_DB_URL is not set")
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var got string
		err := dbPool.QueryRow(ctx, "SELECT status FROM executions WHERE id = $1", executionID).Scan(&got)
		if err != nil {
			return fmt.Errorf("query status: %w", err)
		}
		if got == want {
			return nil
		}
		time.Sleep(300 * time.Millisecond)
	}
	return fmt.Errorf("execution %s: status did not reach %q within %s", executionID, want, timeout)
}

type executionRow struct {
	status              string
	attempts            int
	workerID            *string
	processingStartedAt *time.Time
}

// queryExecutionRow fetches processing-related fields from the executions table.
func queryExecutionRow(t *testing.T, executionID string) executionRow {
	t.Helper()
	var row executionRow
	err := dbPool.QueryRow(context.Background(), `
		SELECT status, attempts, worker_id, processing_started_at
		FROM executions WHERE id = $1`, executionID,
	).Scan(&row.status, &row.attempts, &row.workerID, &row.processingStartedAt)
	if err != nil {
		t.Fatalf("query execution row %s: %v", executionID, err)
	}
	return row
}

// eventTimestamp returns created_at for a single event type on an execution.
func eventTimestamp(t *testing.T, ctx context.Context, executionID, eventType string) time.Time {
	t.Helper()
	var ts time.Time
	err := dbPool.QueryRow(ctx,
		"SELECT created_at FROM execution_events WHERE execution_id = $1 AND type = $2",
		executionID, eventType,
	).Scan(&ts)
	if err != nil {
		t.Fatalf("query timestamp for %s on %s: %v", eventType, executionID, err)
	}
	return ts
}

// insertExecutionWithStatus inserts an execution directly in the DB with given status and attempts.
// Useful when we need to bypass the API to avoid race conditions with the worker.
func insertExecutionWithStatus(t *testing.T, ctx context.Context, status string, attempts int) (execID, cmdID string) {
	t.Helper()
	execID = fmt.Sprintf("exec_direct_%d", time.Now().UnixNano())
	cmdID = fmt.Sprintf("cmd_direct_%d", time.Now().UnixNano())
	_, err := dbPool.Exec(ctx, `
		INSERT INTO executions
			(id, command_id, account_id, environment, market, side, order_type,
			 size_type, size_currency, size_amount, reduce_only, slippage_bps,
			 status, attempts, raw_command_json, command_fingerprint)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)`,
		execID, cmdID, "account-processing", "testnet", "BTC", "buy", "market",
		"quote", "USD", "100.00", false, 50, status, attempts, `{}`,
		fmt.Sprintf("fp-%d", time.Now().UnixNano()),
	)
	if err != nil {
		t.Fatalf("insertExecutionWithStatus (%s, attempts=%d): %v", status, attempts, err)
	}
	return execID, cmdID
}

// Test 1 — Happy path: queued → processing with all DB fields and event ordering verified.

func TestProcessingLifecycle_HappyPath(t *testing.T) {
	skipIfNoDB(t)

	ctx := context.Background()

	resp, err := apiClient.CreateExecution(processingReq("happy"), true)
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

	// Wait for worker to start processing.
	if err := waitForEvent(ctx, body.ExecutionID, "EXECUTION_PROCESSING_STARTED", 20*time.Second); err != nil {
		t.Fatalf("processing not started: %v", err)
	}

	// DB: processing fields.
	row := queryExecutionRow(t, body.ExecutionID)
	if row.status != "processing" {
		t.Errorf("status = %q, want processing", row.status)
	}
	if row.attempts != 1 {
		t.Errorf("attempts = %d, want 1", row.attempts)
	}
	if row.workerID == nil || *row.workerID == "" {
		t.Error("worker_id is null or empty")
	}
	if row.processingStartedAt == nil {
		t.Error("processing_started_at is null")
	}

	// All four lifecycle events must exist exactly once.
	for _, eventType := range []string{
		"COMMAND_ACCEPTED",
		"EXECUTION_QUEUED",
		"WORKER_JOB_RECEIVED",
		"EXECUTION_PROCESSING_STARTED",
	} {
		if n := countEvents(t, body.ExecutionID, eventType); n != 1 {
			t.Errorf("%s count = %d, want 1", eventType, n)
		}
	}

	// Event ordering: each event's created_at must be <= the next one's.
	orderedEvents := []string{
		"COMMAND_ACCEPTED",
		"EXECUTION_QUEUED",
		"WORKER_JOB_RECEIVED",
		"EXECUTION_PROCESSING_STARTED",
	}
	timestamps := make([]time.Time, len(orderedEvents))
	for i, evType := range orderedEvents {
		timestamps[i] = eventTimestamp(t, ctx, body.ExecutionID, evType)
	}
	for i := 1; i < len(orderedEvents); i++ {
		if timestamps[i].Before(timestamps[i-1]) {
			t.Errorf("event order violated: %s.created_at < %s.created_at",
				orderedEvents[i], orderedEvents[i-1])
		}
	}
}

// Test 2 — EXECUTION_PROCESSING_STARTED payload contains all required fields.

func TestProcessingLifecycle_ProcessingEventPayload(t *testing.T) {
	skipIfNoDB(t)

	ctx := context.Background()
	req := processingReq("payload")

	resp, err := apiClient.CreateExecution(req, true)
	if err != nil {
		t.Fatalf("POST /v1/executions: %v", err)
	}
	body, err := client.DecodeJSON[client.ExecutionResponse](resp)
	if err != nil {
		t.Fatalf("decode response: %v", err)
	}

	if err := waitForEvent(ctx, body.ExecutionID, "EXECUTION_PROCESSING_STARTED", 20*time.Second); err != nil {
		t.Fatalf("processing not started: %v", err)
	}

	var payloadJSON []byte
	if err := dbPool.QueryRow(ctx, `
		SELECT payload_json FROM execution_events
		WHERE execution_id = $1 AND type = 'EXECUTION_PROCESSING_STARTED'`,
		body.ExecutionID,
	).Scan(&payloadJSON); err != nil {
		t.Fatalf("query payload: %v", err)
	}

	var payload map[string]interface{}
	if err := json.Unmarshal(payloadJSON, &payload); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}

	if execID, _ := payload["execution_id"].(string); execID != body.ExecutionID {
		t.Errorf("execution_id = %q, want %q", execID, body.ExecutionID)
	}
	if cmdID, _ := payload["command_id"].(string); cmdID != req.CommandID {
		t.Errorf("command_id = %q, want %q", cmdID, req.CommandID)
	}
	if workerID, _ := payload["worker_id"].(string); workerID == "" {
		t.Error("worker_id is empty in EXECUTION_PROCESSING_STARTED payload")
	}
	if attempt, _ := payload["attempt"].(float64); int(attempt) != 1 {
		t.Errorf("attempt = %v, want 1", payload["attempt"])
	}
	if streamMsgID, _ := payload["stream_message_id"].(string); streamMsgID == "" {
		t.Error("stream_message_id is empty in EXECUTION_PROCESSING_STARTED payload")
	}
}

// Test 3 — Worker skips and ACKs a message when the execution is not in queued status.

func TestProcessingLifecycle_NonQueuedExecutionNotProcessed(t *testing.T) {
	skipIfNoDB(t)
	skipIfNoRedis(t)

	ctx := context.Background()

	// Insert execution directly with status=processing to avoid races with the worker.
	execID, _ := insertExecutionWithStatus(t, ctx, "processing", 1)

	// Inject a Redis stream message targeting this execution.
	if err := redisClient.XAdd(ctx, &redis.XAddArgs{
		Stream: redisStreamName,
		Values: map[string]interface{}{"execution_id": execID},
	}).Err(); err != nil {
		t.Fatalf("XADD: %v", err)
	}

	// Give the worker time to receive and handle the message.
	time.Sleep(3 * time.Second)

	row := queryExecutionRow(t, execID)
	if row.status != "processing" {
		t.Errorf("status = %q, want processing (must not change)", row.status)
	}
	if row.attempts != 1 {
		t.Errorf("attempts = %d, want 1 (must not increment on non-queued execution)", row.attempts)
	}
	if n := countEvents(t, execID, "EXECUTION_PROCESSING_STARTED"); n != 0 {
		t.Errorf("EXECUTION_PROCESSING_STARTED count = %d, want 0", n)
	}
}

// Test 4 — Duplicate stream message for an already-processing execution is idempotent.

func TestProcessingLifecycle_DuplicateStreamMessageNoDoubleProcess(t *testing.T) {
	skipIfNoDB(t)
	skipIfNoRedis(t)

	ctx := context.Background()

	resp, err := apiClient.CreateExecution(processingReq("dup-proc"), true)
	if err != nil {
		t.Fatalf("create execution: %v", err)
	}
	body, err := client.DecodeJSON[client.ExecutionResponse](resp)
	if err != nil {
		t.Fatalf("decode response: %v", err)
	}

	if err := waitForEvent(ctx, body.ExecutionID, "EXECUTION_PROCESSING_STARTED", 20*time.Second); err != nil {
		t.Fatalf("processing not started: %v", err)
	}

	// Inject a duplicate stream message for the same execution_id.
	if err := redisClient.XAdd(ctx, &redis.XAddArgs{
		Stream: redisStreamName,
		Values: map[string]interface{}{"execution_id": body.ExecutionID},
	}).Err(); err != nil {
		t.Fatalf("XADD duplicate: %v", err)
	}

	time.Sleep(3 * time.Second)

	row := queryExecutionRow(t, body.ExecutionID)
	if row.status != "processing" {
		t.Errorf("status = %q, want processing", row.status)
	}
	if row.attempts != 1 {
		t.Errorf("attempts = %d, want 1 (duplicate must not increment)", row.attempts)
	}
	if n := countEvents(t, body.ExecutionID, "EXECUTION_PROCESSING_STARTED"); n != 1 {
		t.Errorf("EXECUTION_PROCESSING_STARTED count = %d, want 1 (no duplicate event)", n)
	}
}

// Test 5 — Concurrent duplicate processing claim: only one handler can claim queued → processing.

func TestProcessingLifecycle_ConcurrentClaimOnlyOneSucceeds(t *testing.T) {
	skipIfNoDB(t)
	skipIfNoRedis(t)

	ctx := context.Background()

	resp, err := apiClient.CreateExecution(processingReq("conc-claim"), true)
	if err != nil {
		t.Fatalf("create execution: %v", err)
	}
	body, err := client.DecodeJSON[client.ExecutionResponse](resp)
	if err != nil {
		t.Fatalf("decode response: %v", err)
	}

	// Inject several duplicate messages concurrently to stress the claim.
	const duplicates = 5
	var wg sync.WaitGroup
	for range duplicates {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = redisClient.XAdd(ctx, &redis.XAddArgs{
				Stream: redisStreamName,
				Values: map[string]interface{}{"execution_id": body.ExecutionID},
			}).Err()
		}()
	}
	wg.Wait()

	// Wait for at least one processing claim to complete.
	if err := waitForEvent(ctx, body.ExecutionID, "EXECUTION_PROCESSING_STARTED", 20*time.Second); err != nil {
		t.Fatalf("processing not started: %v", err)
	}

	// Allow time for any duplicate messages to be handled.
	time.Sleep(3 * time.Second)

	row := queryExecutionRow(t, body.ExecutionID)
	if row.status != "processing" {
		t.Errorf("status = %q, want processing", row.status)
	}
	if row.attempts != 1 {
		t.Errorf("attempts = %d, want 1 (only one claim must succeed)", row.attempts)
	}
	if n := countEvents(t, body.ExecutionID, "EXECUTION_PROCESSING_STARTED"); n != 1 {
		t.Errorf("EXECUTION_PROCESSING_STARTED count = %d, want 1", n)
	}
}

// Test 6 — Redis message is ACKed only after the processing DB write is complete.

func TestProcessingLifecycle_XACKAfterProcessingDBWrite(t *testing.T) {
	skipIfNoDB(t)
	skipIfNoRedis(t)

	ctx := context.Background()

	resp, err := apiClient.CreateExecution(processingReq("xack"), true)
	if err != nil {
		t.Fatalf("create execution: %v", err)
	}
	body, err := client.DecodeJSON[client.ExecutionResponse](resp)
	if err != nil {
		t.Fatalf("decode response: %v", err)
	}

	if err := waitForEvent(ctx, body.ExecutionID, "EXECUTION_PROCESSING_STARTED", 20*time.Second); err != nil {
		t.Fatalf("processing not started: %v", err)
	}

	// DB state must be fully written before we check the PEL.
	row := queryExecutionRow(t, body.ExecutionID)
	if row.status != "processing" {
		t.Fatalf("status = %q, want processing (DB write incomplete)", row.status)
	}
	if n := countEvents(t, body.ExecutionID, "EXECUTION_PROCESSING_STARTED"); n != 1 {
		t.Fatalf("EXECUTION_PROCESSING_STARTED missing — DB write incomplete")
	}

	streamMsgID := streamMsgIDForExecution(t, body.ExecutionID)

	pending, err := redisClient.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: redisStreamName,
		Group:  redisGroupName,
		Start:  "-",
		End:    "+",
		Count:  1000,
	}).Result()
	if err != nil {
		t.Fatalf("XPENDING: %v", err)
	}
	for _, p := range pending {
		if p.ID == streamMsgID {
			t.Errorf("stream message %s still in PEL after processing — ACK not sent", streamMsgID)
		}
	}
}

// Test 7 — Worker crash before processing DB write leaves message pending.
// Requires DOCKER_COMPOSE_MODE=true and worker support for WORKER_FAIL_BEFORE_PROCESSING_STARTED.

func TestProcessingLifecycle_DBFailureBeforeProcessingLeavesMessagePending(t *testing.T) {
	skipIfNotDockerCompose(t)
	skipIfNoDB(t)
	skipIfNoRedis(t)

	ctx := context.Background()

	// Stop normal worker and start a faulty instance with fault injection enabled.
	if err := dockerCompose("stop", "worker"); err != nil {
		t.Fatalf("stop worker: %v", err)
	}
	t.Cleanup(func() {
		// Ensure normal worker is running when test ends.
		_ = dockerCompose("start", "worker")
	})

	// Create execution while worker is stopped so it accumulates in Redis.
	resp, err := apiClient.CreateExecution(processingReq("db-fail"), true)
	if err != nil {
		t.Fatalf("create execution: %v", err)
	}
	body, err := client.DecodeJSON[client.ExecutionResponse](resp)
	if err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", resp.StatusCode)
	}

	// Start faulty worker that fails before writing EXECUTION_PROCESSING_STARTED.
	if err := dockerCompose("run", "-d", "--no-deps",
		"-e", "WORKER_FAIL_BEFORE_PROCESSING_STARTED=true",
		"worker",
	); err != nil {
		t.Skipf("could not start worker with fault flag — WORKER_FAIL_BEFORE_PROCESSING_STARTED may not be supported: %v", err)
	}

	// Give faulty worker enough time to receive the message and fail.
	time.Sleep(4 * time.Second)

	// Status must remain queued — processing was not committed.
	var status string
	if err := dbPool.QueryRow(ctx, "SELECT status FROM executions WHERE id = $1", body.ExecutionID).Scan(&status); err != nil {
		t.Fatalf("query status: %v", err)
	}
	if status != "queued" {
		t.Errorf("status = %q, want queued (DB failure must not commit status change)", status)
	}
	if n := countEvents(t, body.ExecutionID, "EXECUTION_PROCESSING_STARTED"); n != 0 {
		t.Errorf("EXECUTION_PROCESSING_STARTED count = %d, want 0 after DB failure", n)
	}

	// If WORKER_JOB_RECEIVED was written, confirm the stream message is still pending.
	var payloadBytes []byte
	err = dbPool.QueryRow(ctx,
		"SELECT payload_json FROM execution_events WHERE execution_id = $1 AND type = 'WORKER_JOB_RECEIVED'",
		body.ExecutionID,
	).Scan(&payloadBytes)
	if err == nil {
		var data map[string]interface{}
		if json.Unmarshal(payloadBytes, &data) == nil {
			if streamMsgID, _ := data["stream_msg_id"].(string); streamMsgID != "" {
				pending, err := redisClient.XPendingExt(ctx, &redis.XPendingExtArgs{
					Stream: redisStreamName,
					Group:  redisGroupName,
					Start:  streamMsgID,
					End:    streamMsgID,
					Count:  1,
				}).Result()
				if err != nil {
					t.Fatalf("XPENDING: %v", err)
				}
				if len(pending) == 0 {
					t.Error("stream message not in PEL — was incorrectly ACKed despite DB failure")
				}
			}
		}
	}

	// Stop faulty worker and restart normal worker.
	_ = dockerCompose("stop", "worker")
	if err := dockerCompose("start", "worker"); err != nil {
		t.Fatalf("restart normal worker: %v", err)
	}

	// Normal worker must now process the pending execution successfully.
	if err := waitForEvent(ctx, body.ExecutionID, "EXECUTION_PROCESSING_STARTED", 20*time.Second); err != nil {
		t.Errorf("after restart: processing not started: %v", err)
	}
	row := queryExecutionRow(t, body.ExecutionID)
	if row.status != "processing" {
		t.Errorf("after restart: status = %q, want processing", row.status)
	}
}

// Test 8 — DB migration: 'processing' is accepted; invalid status values are rejected.

func TestProcessingLifecycle_MigrationConstraints(t *testing.T) {
	skipIfNoDB(t)
	ctx := context.Background()

	t.Run("processing_accepted", func(t *testing.T) {
		if err := insertExecution(ctx, map[string]interface{}{"status": "processing"}); err != nil {
			t.Errorf("INSERT with status=processing should succeed but got: %v", err)
		}
	})

	for _, status := range []string{"processing_started", "in_progress", "filled", "failed"} {
		status := status
		t.Run("reject_"+status, func(t *testing.T) {
			if err := insertExecution(ctx, map[string]interface{}{"status": status}); err == nil {
				t.Errorf("INSERT with status=%q should be rejected but succeeded", status)
			}
		})
	}
}

// Test 9 — Idempotent replay of a processing execution returns 200 without re-queuing.

func TestProcessingLifecycle_ReplayAfterProcessing(t *testing.T) {
	skipIfNoDB(t)
	skipIfNoRedis(t)

	ctx := context.Background()
	req := processingReq("replay-proc")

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

	if err := waitForEvent(ctx, first.ExecutionID, "EXECUTION_PROCESSING_STARTED", 20*time.Second); err != nil {
		t.Fatalf("processing not started: %v", err)
	}

	// Replay identical request.
	resp2, err := apiClient.CreateExecution(req, true)
	if err != nil {
		t.Fatalf("replay request: %v", err)
	}
	second, err := client.DecodeJSON[client.ExecutionResponse](resp2)
	if err != nil {
		t.Fatalf("decode replay: %v", err)
	}

	if resp2.StatusCode != http.StatusOK {
		t.Errorf("replay status = %d, want 200", resp2.StatusCode)
	}
	if !second.IdempotentReplay {
		t.Error("idempotent_replay = false, want true")
	}
	if second.ExecutionID != first.ExecutionID {
		t.Errorf("replay execution_id = %q, want %q", second.ExecutionID, first.ExecutionID)
	}

	// Processing state must be unchanged.
	row := queryExecutionRow(t, first.ExecutionID)
	if row.status != "processing" {
		t.Errorf("status = %q, want processing", row.status)
	}
	if row.attempts != 1 {
		t.Errorf("attempts = %d, want 1 (replay must not increment)", row.attempts)
	}

	// Replay must not push a new job to Redis (EXECUTION_QUEUED must remain exactly 1).
	if n := countEvents(t, first.ExecutionID, "EXECUTION_QUEUED"); n != 1 {
		t.Errorf("EXECUTION_QUEUED count = %d, want 1 (replay must not re-queue)", n)
	}
}

// Test 10 — Same command_id with different body after processing returns 409 IDEMPOTENCY_CONFLICT.

func TestProcessingLifecycle_DifferentBodyAfterProcessing_Returns409(t *testing.T) {
	skipIfNoDB(t)

	ctx := context.Background()
	commandID := fmt.Sprintf("proc-diff-body-%d", time.Now().UnixNano())

	firstReq := client.ExecutionRequest{
		CommandID:   commandID,
		AccountID:   "account-processing",
		Environment: "testnet",
		Market:      "BTC",
		Side:        "buy",
		OrderType:   "market",
		Size:        &client.SizeInput{Type: "quote", Currency: "USD", Amount: "100.00"},
	}

	resp1, err := apiClient.CreateExecution(firstReq, true)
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

	if err := waitForEvent(ctx, first.ExecutionID, "EXECUTION_PROCESSING_STARTED", 20*time.Second); err != nil {
		t.Fatalf("processing not started: %v", err)
	}

	// Same command_id, different body.
	secondReq := client.ExecutionRequest{
		CommandID:   commandID,
		AccountID:   "account-processing",
		Environment: "testnet",
		Market:      "ETH",
		Side:        "sell",
		OrderType:   "market",
		Size:        &client.SizeInput{Type: "quote", Currency: "USD", Amount: "999.00"},
	}

	resp2, err := apiClient.CreateExecution(secondReq, true)
	if err != nil {
		t.Fatalf("second request: %v", err)
	}
	errBody, err := client.DecodeJSON[client.ErrorResponse](resp2)
	if err != nil {
		t.Fatalf("decode error response: %v", err)
	}

	if resp2.StatusCode != http.StatusConflict {
		t.Errorf("status = %d, want 409", resp2.StatusCode)
	}
	if errBody.Error != "IDEMPOTENCY_CONFLICT" {
		t.Errorf("error = %q, want IDEMPOTENCY_CONFLICT", errBody.Error)
	}

	// Original execution must remain in processing state unchanged.
	row := queryExecutionRow(t, first.ExecutionID)
	if row.status != "processing" {
		t.Errorf("status = %q, want processing", row.status)
	}

	// No re-queuing must have happened.
	if n := countEvents(t, first.ExecutionID, "EXECUTION_QUEUED"); n != 1 {
		t.Errorf("EXECUTION_QUEUED count = %d, want 1 (conflict must not re-queue)", n)
	}
}
