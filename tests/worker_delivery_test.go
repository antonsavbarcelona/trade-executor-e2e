package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"TradeExecutore2e/internal/client"
)

const (
	redisStreamName = "execution_jobs_stream"
	redisGroupName  = "execution_workers"
	composeFile     = "../docker-compose.test.yml"
)

func skipIfNoRedis(t *testing.T) {
	t.Helper()
	if redisClient == nil {
		t.Skip("REDIS_URL not set — skipping Redis assertions")
	}
}

func skipIfNotDockerCompose(t *testing.T) {
	t.Helper()
	if os.Getenv("DOCKER_COMPOSE_MODE") != "true" {
		t.Skip("requires DOCKER_COMPOSE_MODE=true (local docker-compose only)")
	}
}

func workerExecRequest(suffix string) client.ExecutionRequest {
	return client.ExecutionRequest{
		CommandID:   fmt.Sprintf("worker-del-%s-%d", suffix, time.Now().UnixNano()),
		AccountID:   "account-worker-delivery",
		Environment: "testnet",
		Market:      "BTC",
		Side:        "buy",
		OrderType:   "market",
		Size:        &client.SizeInput{Type: "quote", Currency: "USD", Amount: "10.00"},
	}
}

func streamMsgIDForExecution(t *testing.T, executionID string) string {
	t.Helper()
	var payload []byte
	err := dbPool.QueryRow(context.Background(),
		"SELECT payload_json FROM execution_events WHERE execution_id = $1 AND type = 'WORKER_JOB_RECEIVED'",
		executionID,
	).Scan(&payload)
	if err != nil {
		t.Fatalf("query stream_msg_id: %v", err)
	}
	var data map[string]interface{}
	if err := json.Unmarshal(payload, &data); err != nil {
		t.Fatalf("parse payload_json: %v", err)
	}
	id, ok := data["stream_msg_id"].(string)
	if !ok {
		t.Fatal("stream_msg_id missing from payload_json")
	}
	return id
}

func dockerCompose(args ...string) error {
	full := append([]string{"compose", "-f", composeFile}, args...)
	return exec.Command("docker", full...).Run()
}

// 5.1 Worker stopped — API queues jobs, worker picks them up on restart.
// Только в docker-compose режиме: требует DOCKER_COMPOSE_MODE=true.

func TestWorkerDelivery_WorkerStoppedQueuesJobs(t *testing.T) {
	skipIfNotDockerCompose(t)
	skipIfNoDB(t)

	ctx := context.Background()

	if err := dockerCompose("stop", "worker"); err != nil {
		t.Fatalf("stop worker: %v", err)
	}
	defer dockerCompose("start", "worker")

	const n = 5
	executionIDs := make([]string, n)
	for i := range n {
		resp, err := apiClient.CreateExecution(workerExecRequest("stopped"), true)
		if err != nil {
			t.Fatalf("create execution %d: %v", i, err)
		}
		body, err := client.DecodeJSON[client.ExecutionResponse](resp)
		if err != nil {
			t.Fatalf("decode execution %d: %v", i, err)
		}
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("execution %d status = %d, want 202", i, resp.StatusCode)
		}
		executionIDs[i] = body.ExecutionID
	}

	// До старта worker: queued, нет WORKER_JOB_RECEIVED
	for _, execID := range executionIDs {
		var status string
		dbPool.QueryRow(ctx, "SELECT status FROM executions WHERE id = $1", execID).Scan(&status)
		if status != "queued" {
			t.Errorf("execution %s: status = %q, want queued", execID, status)
		}
		if n := countEvents(t, execID, "WORKER_JOB_RECEIVED"); n != 0 {
			t.Errorf("execution %s: WORKER_JOB_RECEIVED count = %d, want 0 (worker is stopped)", execID, n)
		}
	}

	if err := dockerCompose("start", "worker"); err != nil {
		t.Fatalf("start worker: %v", err)
	}

	for _, execID := range executionIDs {
		if err := waitForEvent(ctx, execID, "WORKER_JOB_RECEIVED", 20*time.Second); err != nil {
			t.Errorf("%v", err)
		}
	}
}

// 5.2 Consumer group создаётся с offset 0, а не $
// Только в docker-compose режиме.

func TestWorkerDelivery_ConsumerGroupReadsHistorical(t *testing.T) {
	skipIfNotDockerCompose(t)
	skipIfNoDB(t)

	ctx := context.Background()

	// Останавливаем worker чтобы накопить сообщения без group.
	if err := dockerCompose("stop", "worker"); err != nil {
		t.Fatalf("stop worker: %v", err)
	}
	defer dockerCompose("start", "worker")

	// Отправляем команду пока group не существует (или пуста).
	resp, err := apiClient.CreateExecution(workerExecRequest("historical"), true)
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

	// Стартуем worker — он должен прочитать сообщение с offset 0.
	if err := dockerCompose("start", "worker"); err != nil {
		t.Fatalf("start worker: %v", err)
	}

	if err := waitForEvent(ctx, body.ExecutionID, "WORKER_JOB_RECEIVED", 20*time.Second); err != nil {
		t.Errorf("worker не получил историческое сообщение: %v", err)
	}
}

// 7. Poison message — worker получает execution_id которого нет в DB.
// Ожидание: сообщение ACKнуто (не висит в PEL), WORKER_JOB_RECEIVED не создан.

func TestWorkerDelivery_PoisonMessage(t *testing.T) {
	skipIfNoRedis(t)

	ctx := context.Background()
	nonExistentID := fmt.Sprintf("exec_nonexistent_%d", time.Now().UnixNano())

	msgID, err := redisClient.XAdd(ctx, &redis.XAddArgs{
		Stream: redisStreamName,
		Values: map[string]interface{}{"execution_id": nonExistentID},
	}).Result()
	if err != nil {
		t.Fatalf("XADD poison message: %v", err)
	}

	// Даём worker-у время обработать.
	time.Sleep(3 * time.Second)

	// Сообщение должно быть ACKнуто (не в PEL).
	pending, err := redisClient.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: redisStreamName,
		Group:  redisGroupName,
		Start:  msgID,
		End:    msgID,
		Count:  1,
	}).Result()
	if err != nil {
		t.Fatalf("XPENDING: %v", err)
	}
	if len(pending) > 0 {
		t.Errorf("poison message %s still in PEL — worker did not ACK it", msgID)
	}

	// Если есть DB — проверяем что событие не создалось.
	if dbPool != nil {
		var count int
		dbPool.QueryRow(ctx,
			"SELECT COUNT(*) FROM execution_events WHERE execution_id = $1", nonExistentID,
		).Scan(&count)
		if count != 0 {
			t.Errorf("events count = %d, want 0 for nonexistent execution", count)
		}
	}
}

// 5.3 Worker делает ACK только после успешной записи в DB.

func TestWorkerDelivery_ACKAfterDBWrite(t *testing.T) {
	skipIfNoDB(t)
	skipIfNoRedis(t)

	ctx := context.Background()

	resp, err := apiClient.CreateExecution(workerExecRequest("ack"), true)
	if err != nil {
		t.Fatalf("create execution: %v", err)
	}
	body, err := client.DecodeJSON[client.ExecutionResponse](resp)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}

	if err := waitForEvent(ctx, body.ExecutionID, "WORKER_JOB_RECEIVED", 15*time.Second); err != nil {
		t.Fatalf("worker не обработал job: %v", err)
	}

	streamMsgID := streamMsgIDForExecution(t, body.ExecutionID)

	// Сообщение должно быть удалено из PEL после ACK.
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
			t.Errorf("stream message %s всё ещё в PEL — ACK не был отправлен", streamMsgID)
		}
	}
}

// 5.4 Дублированное stream message не создаёт дубль WORKER_JOB_RECEIVED.

func TestWorkerDelivery_DuplicateStreamMessage(t *testing.T) {
	skipIfNoDB(t)
	skipIfNoRedis(t)

	ctx := context.Background()

	resp, err := apiClient.CreateExecution(workerExecRequest("dup"), true)
	if err != nil {
		t.Fatalf("create execution: %v", err)
	}
	body, err := client.DecodeJSON[client.ExecutionResponse](resp)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}

	if err := waitForEvent(ctx, body.ExecutionID, "WORKER_JOB_RECEIVED", 15*time.Second); err != nil {
		t.Fatalf("worker не обработал первый job: %v", err)
	}

	// Инжектируем дубль с тем же execution_id прямо в стрим.
	if err := redisClient.XAdd(ctx, &redis.XAddArgs{
		Stream: redisStreamName,
		Values: map[string]interface{}{"execution_id": body.ExecutionID},
	}).Err(); err != nil {
		t.Fatalf("XADD duplicate: %v", err)
	}

	// Даём worker-у время обработать дубль.
	time.Sleep(3 * time.Second)

	if n := countEvents(t, body.ExecutionID, "WORKER_JOB_RECEIVED"); n != 1 {
		t.Errorf("WORKER_JOB_RECEIVED count = %d, want 1 (дубль не должен создавать новый event)", n)
	}
}
