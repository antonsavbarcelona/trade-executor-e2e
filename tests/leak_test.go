package tests

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"TradeExecutore2e/internal/client"
)

// 9. Response leak — response никогда не должен содержать данные из запроса.

func TestLeak_WrongTokenNotEchoed(t *testing.T) {
	const secret = "SHOULD_NOT_LEAK_TOKEN"

	resp, err := apiClient.CreateExecutionWithAuthHeader(minimalValidBody(), "Bearer "+secret)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("status = %d, want 401", resp.StatusCode)
	}

	body, _ := io.ReadAll(resp.Body)
	if strings.Contains(string(body), secret) {
		t.Errorf("response leaks token: %s", body)
	}
}

func TestLeak_MetadataNotEchoedOnValidationError(t *testing.T) {
	const secret = "SHOULD_NOT_LEAK_METADATA"

	req := client.ExecutionRequest{
		// Намеренно невалидный запрос (нет обязательных полей)
		// чтобы получить 400 и проверить что metadata не утекает в ответ.
		Metadata: map[string]string{"secret": secret},
	}

	resp, err := apiClient.CreateExecution(req, true)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", resp.StatusCode)
	}

	body, _ := io.ReadAll(resp.Body)
	if strings.Contains(string(body), secret) {
		t.Errorf("response leaks metadata: %s", body)
	}
}

func TestLeak_RawBodyNotEchoedOnMalformedJSON(t *testing.T) {
	const secret = "SHOULD_NOT_LEAK_RAW"

	bearer := "Bearer " + testEnv.apiToken
	resp, err := apiClient.PostRaw(
		"/v1/executions",
		[]byte(`{"execution_id": "`+secret+`"`), // broken JSON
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

	body, _ := io.ReadAll(resp.Body)
	if strings.Contains(string(body), secret) {
		t.Errorf("response leaks raw body content: %s", body)
	}
}
