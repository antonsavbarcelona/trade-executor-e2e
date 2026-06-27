package client

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

type Client struct {
	baseURL string
	token   string
	http    *http.Client
}

func New(baseURL, token string) *Client {
	return &Client{
		baseURL: baseURL,
		token:   token,
		http:    &http.Client{},
	}
}

type ExecutionRequest struct {
	CommandID   string       `json:"command_id,omitempty"`
	AccountID   string       `json:"account_id,omitempty"`
	Environment string       `json:"environment,omitempty"`
	Market      string       `json:"market,omitempty"`
	Side        string       `json:"side,omitempty"`
	OrderType   string       `json:"order_type,omitempty"`
	Size        *SizeInput   `json:"size,omitempty"`
	Constraints *Constraints `json:"constraints,omitempty"`
	Metadata    interface{}  `json:"metadata,omitempty"`
}

type SizeInput struct {
	Type     string `json:"type,omitempty"`
	Currency string `json:"currency,omitempty"`
	Amount   string `json:"amount,omitempty"`
}

type Constraints struct {
	ReduceOnly  *bool `json:"reduce_only,omitempty"`
	SlippageBps *int  `json:"slippage_bps,omitempty"`
}

type ExecutionResponse struct {
	ExecutionID      string `json:"execution_id"`
	CommandID        string `json:"command_id"`
	Status           string `json:"status"`
	IdempotentReplay bool   `json:"idempotent_replay"`
}

type ErrorResponse struct {
	Error   string       `json:"error"`
	Message string       `json:"message"`
	Details []FieldError `json:"details"`
}

type FieldError struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

func (c *Client) Health() (*http.Response, error) {
	return c.http.Get(c.baseURL + "/health")
}

func (c *Client) CreateExecution(req interface{}, withAuth bool) (*http.Response, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshal request: %w", err)
	}
	httpReq, err := http.NewRequest(http.MethodPost, c.baseURL+"/v1/executions", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if withAuth {
		httpReq.Header.Set("Authorization", "Bearer "+c.token)
	}
	return c.http.Do(httpReq)
}

func (c *Client) CreateExecutionWithToken(req interface{}, token string) (*http.Response, error) {
	return c.CreateExecutionWithAuthHeader(req, "Bearer "+token)
}

func (c *Client) CreateExecutionWithAuthHeader(req interface{}, authHeader string) (*http.Response, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshal request: %w", err)
	}
	httpReq, err := http.NewRequest(http.MethodPost, c.baseURL+"/v1/executions", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if authHeader != "" {
		httpReq.Header.Set("Authorization", authHeader)
	}
	return c.http.Do(httpReq)
}

func (c *Client) PostRaw(path string, body []byte, contentType string, authHeader string) (*http.Response, error) {
	req, err := http.NewRequest(http.MethodPost, c.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if authHeader != "" {
		req.Header.Set("Authorization", authHeader)
	}
	return c.http.Do(req)
}

func DecodeJSON[T any](resp *http.Response) (T, error) {
	var result T
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return result, fmt.Errorf("read body: %w", err)
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return result, fmt.Errorf("decode json: %w\nbody: %s", err, body)
	}
	return result, nil
}
