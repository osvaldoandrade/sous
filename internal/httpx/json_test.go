package httpx

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestReadWriteJSON(t *testing.T) {
	reqBody := bytes.NewBufferString(`{"x":1}`)
	req := httptest.NewRequest(http.MethodPost, "/", reqBody)
	var payload map[string]any
	if err := ReadJSON(req, &payload); err != nil {
		t.Fatalf("unexpected read error: %v", err)
	}
	if payload["x"].(float64) != 1 {
		t.Fatalf("unexpected payload: %+v", payload)
	}

	badReq := httptest.NewRequest(http.MethodPost, "/", bytes.NewBufferString(`{"x":1,"y":2}`))
	var strict struct {
		X int `json:"x"`
	}
	if err := ReadJSON(badReq, &strict); err == nil {
		t.Fatal("expected unknown field error")
	}

	rr := httptest.NewRecorder()
	WriteJSON(rr, http.StatusCreated, map[string]any{"ok": true})
	if rr.Code != http.StatusCreated {
		t.Fatalf("unexpected status: %d", rr.Code)
	}
	var out map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out["ok"] != true {
		t.Fatalf("unexpected body: %+v", out)
	}
}
