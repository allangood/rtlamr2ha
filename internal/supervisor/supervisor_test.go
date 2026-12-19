package supervisor

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMQTTService(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/services/mqtt" {
			http.NotFound(w, r)
			return
		}
		if got := r.Header.Get("Authorization"); got != "Bearer tok123" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"result":"ok","data":{"addon":"core_mosquitto","host":"core-mosquitto",
			"port":1883,"ssl":false,"protocol":"3.1.1","username":"addons","password":"s3cret"}}`))
	}))
	defer srv.Close()

	c := &Client{BaseURL: srv.URL, Token: "tok123"}
	got, err := c.MQTT(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := MQTTService{Host: "core-mosquitto", Port: 1883, Username: "addons", Password: "s3cret"}
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestMQTTServiceNotAvailable(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"result":"error","message":"No mqtt service available"}`))
	}))
	defer srv.Close()

	_, err := (&Client{BaseURL: srv.URL, Token: "t"}).MQTT(context.Background())
	if err == nil || !strings.Contains(err.Error(), "No mqtt service available") {
		t.Fatalf("err = %v, want the Supervisor's message", err)
	}
}

func TestMQTTServiceIncompleteData(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"result":"ok","data":{}}`))
	}))
	defer srv.Close()

	if _, err := (&Client{BaseURL: srv.URL, Token: "t"}).MQTT(context.Background()); err == nil {
		t.Fatal("expected an error for a response without a host")
	}
}

func TestErrorsDoNotLeakToken(t *testing.T) {
	c := &Client{BaseURL: "http://127.0.0.1:1", Token: "supersecrettoken"}
	_, err := c.MQTT(context.Background())
	if err == nil {
		t.Fatal("expected a connection error")
	}
	if strings.Contains(err.Error(), "supersecrettoken") {
		t.Fatalf("token in error: %v", err)
	}
}
