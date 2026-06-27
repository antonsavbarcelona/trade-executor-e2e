package tests

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
	"github.com/redis/go-redis/v9"

	"TradeExecutore2e/internal/client"
)

type env struct {
	apiURL   string
	apiToken string
	dbURL    string
}

var (
	testEnv     env
	apiClient   *client.Client
	dbPool      *pgxpool.Pool // nil when TEST_DB_URL is not set
	redisClient *redis.Client // nil when REDIS_URL is not set
)

func TestMain(m *testing.M) {
	_ = godotenv.Load("../.env.test")

	testEnv = env{
		apiURL:   getEnv("API_URL", "http://localhost:3001"),
		apiToken: getEnv("EXECUTOR_API_TOKEN", "e2e-test-token"),
		dbURL:    os.Getenv("TEST_DB_URL"),
	}

	apiClient = client.New(testEnv.apiURL, testEnv.apiToken)

	if err := waitForAPI(30 * time.Second); err != nil {
		fmt.Fprintf(os.Stderr, "API not ready: %v\n", err)
		os.Exit(1)
	}

	if testEnv.dbURL != "" {
		ctx := context.Background()
		pool, err := pgxpool.New(ctx, testEnv.dbURL)
		if err != nil {
			fmt.Fprintf(os.Stderr, "DB connect failed: %v\n", err)
			os.Exit(1)
		}
		dbPool = pool
		defer pool.Close()
	}

	if redisURL := os.Getenv("REDIS_URL"); redisURL != "" {
		opts, err := redis.ParseURL(redisURL)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Redis URL invalid: %v\n", err)
			os.Exit(1)
		}
		redisClient = redis.NewClient(opts)
		defer redisClient.Close()
	}

	os.Exit(m.Run())
}

func waitForAPI(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := http.Get(testEnv.apiURL + "/health")
		if err == nil && resp.StatusCode == http.StatusOK {
			resp.Body.Close()
			return nil
		}
		if resp != nil {
			resp.Body.Close()
		}
		time.Sleep(500 * time.Millisecond)
	}
	return fmt.Errorf("API at %s did not become ready within %s", testEnv.apiURL, timeout)
}

func waitForEvent(ctx context.Context, executionID, eventType string, timeout time.Duration) error {
	if dbPool == nil {
		return fmt.Errorf("TEST_DB_URL is not set — cannot query DB")
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var count int
		err := dbPool.QueryRow(ctx,
			"SELECT COUNT(*) FROM execution_events WHERE execution_id = $1 AND type = $2",
			executionID, eventType,
		).Scan(&count)
		if err != nil {
			return fmt.Errorf("query error: %w", err)
		}
		if count > 0 {
			return nil
		}
		time.Sleep(300 * time.Millisecond)
	}
	return fmt.Errorf("event %s for execution %s not found within %s", eventType, executionID, timeout)
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
