package gateway

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
	"gopkg.in/yaml.v3"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/openapitest"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// openAPIRouter is the router of a gateway whose dependencies answer, so that
// the public routes the check calls do not fail.
func openAPIRouter(t *testing.T) chi.Router {
	t.Helper()
	s := &server{cfg: config.Config{}, store: &testutil.FakePersistence{}, broker: &testutil.FakeMessaging{}}
	router, ok := s.router(caller{}).(chi.Router)
	if !ok {
		t.Fatal("the router of the gateway is not a chi router")
	}
	return router
}

func TestTheOpenAPIDocumentDescribesEveryGatewayRoute(t *testing.T) {
	openapitest.CheckRoutes(t, openAPIRouter(t), openapitest.GatewayServer)
}

// The gateway reads no query parameter: the query goes to the function.
func TestTheOpenAPIDocumentDeclaresTheQueryParametersOfTheGatewayHandlers(t *testing.T) {
	openapitest.CheckQueryParameters(t, openAPIRouter(t), openapitest.GatewayServer, ".")
}

func TestTheGatewayServesTheOpenAPIDocumentWithoutAToken(t *testing.T) {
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
