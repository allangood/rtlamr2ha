// Package supervisor talks to the Home Assistant Supervisor API, available
// to add-ons. It is used to discover the MQTT broker so add-on users do not
// have to configure one.
package supervisor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

// DefaultBaseURL is the Supervisor API as seen from inside an add-on.
const DefaultBaseURL = "http://supervisor"

// TokenEnv is the environment variable the Supervisor sets for add-ons.
const TokenEnv = "SUPERVISOR_TOKEN"

// MQTTService is the broker the Supervisor's MQTT service (usually the
// Mosquitto add-on) provides.
type MQTTService struct {
	Host     string
	Port     int
	Username string
	Password string
	SSL      bool
}

// Client calls the Supervisor API.
type Client struct {
	BaseURL string // DefaultBaseURL when empty
	Token   string
	HTTP    *http.Client // 10 s timeout when nil
}

// MQTT returns the MQTT service details (GET /services/mqtt).
func (c *Client) MQTT(ctx context.Context) (MQTTService, error) {
	var body struct {
		Result  string `json:"result"`
		Message string `json:"message"`
		Data    struct {
			Host     string `json:"host"`
			Port     int    `json:"port"`
			Username string `json:"username"`
			Password string `json:"password"`
			SSL      bool   `json:"ssl"`
		} `json:"data"`
	}
	if err := c.get(ctx, "/services/mqtt", &body); err != nil {
		return MQTTService{}, fmt.Errorf("get MQTT service from Supervisor: %w", err)
	}
	if body.Data.Host == "" || body.Data.Port == 0 {
		return MQTTService{}, errors.New("get MQTT service from Supervisor: response has no host/port")
	}
	return MQTTService{
		Host:     body.Data.Host,
		Port:     body.Data.Port,
		Username: body.Data.Username,
		Password: body.Data.Password,
		SSL:      body.Data.SSL,
	}, nil
}

func (c *Client) get(ctx context.Context, path string, out any) error {
	base := c.BaseURL
	if base == "" {
		base = DefaultBaseURL
	}
	httpClient := c.HTTP
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 10 * time.Second}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)

	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		var e struct {
			Message string `json:"message"`
		}
		if json.Unmarshal(data, &e) == nil && e.Message != "" {
			return fmt.Errorf("%s: %s", resp.Status, e.Message)
		}
		return errors.New(resp.Status)
	}
	return json.Unmarshal(data, out)
}
