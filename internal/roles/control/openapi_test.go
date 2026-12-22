package control

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
	"gopkg.in/yaml.v3"

	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/openapitest"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// openAPIRouter is the router of a control plane whose dependencies answer,
// so that the public routes the check calls do not fail.
func openAPIRouter(t *testing.T) chi.Router {
	t.Helper()
	s := newControlServer(&testutil.FakePersistence{}, &testutil.FakeMessaging{})
	router, ok := s.router(oneToken{token: "t", principal: authz.Principal{}}).(chi.Router)
	if !ok {
		t.Fatal("the router of the control plane is not a chi router")
	}
	return router
}

func TestTheOpenAPIDocumentDescribesEveryControlRoute(t *testing.T) {
	openapitest.CheckRoutes(t, openAPIRouter(t), openapitest.ControlServer)
}

// The query parameters the handlers read are the ones the document declares.
// The schemas of the answers are checked against the types of package api in
// api/openapi, and the handlers write those types (see wire.go).
func TestTheOpenAPIDocumentDeclaresTheQueryParametersOfTheControlHandlers(t *testing.T) {
	openapitest.CheckQueryParameters(t, openAPIRouter(t), openapitest.ControlServer, ".")
}

func TestTheControlPlaneServesTheOpenAPIDocumentWithoutAToken(t *testing.T) {
	router := openAPIRouter(t)
	for _, c := range []struct {
		path, contentType string
		parse             func([]byte, any) error
	}{
		{"/v1/openapi.json", "application/json", json.Unmarshal},
		{"/v1/openapi.yaml", "application/yaml", yaml.Unmarshal},
	} {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, c.path, nil))
		if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != c.contentType {
			t.Fatalf("GET %s: %d %q %s", c.path, rec.Code, rec.Header().Get("Content-Type"), rec.Body.String())
		}
		var doc map[string]any
		if err := c.parse(rec.Body.Bytes(), &doc); err != nil || doc["openapi"] != "3.1.0" {
			t.Fatalf("GET %s: the body is not the document: %v", c.path, err)
		}
	}
}
