package client

import (
	"context"
	"fmt"
	"iter"
	"net/http"

	"github.com/osvaldoandrade/sous/api"
)

// VersionsService publishes and reads the versions of the functions of the
// client's namespace.
type VersionsService struct{ c *Client }

// Publish makes a version of a draft: POST .../functions/{name}/versions.
// Config limits left at 0 take the manifest's. A draft keeps its version
// number, so publishing it again returns the version it made. When the
// installation requires signatures, the call needs the option Signature.
func (s *VersionsService) Publish(ctx context.Context, function string, req api.PublishVersionRequest, opts ...CallOption) (api.VersionPublished, error) {
	var out api.VersionPublished
	path, err := s.c.namespacePath("/functions/%s/versions", function)
	if err != nil {
		return out, err
	}
	err = s.c.t.doJSON(ctx, &call{method: http.MethodPost, path: path}, req, &out, opts)
	return out, err
}

// ListPage reads a page of the versions of a function, by number.
func (s *VersionsService) ListPage(ctx context.Context, function string, opts ListOptions) (api.List[api.Version], error) {
	path, err := s.c.namespacePath("/functions/%s/versions", function)
	if err != nil {
		return api.List[api.Version]{Items: []api.Version{}}, err
	}
	return listPage[api.Version](ctx, s.c, path, nil, opts)
}

// List yields every version of a function, from the page opts selects on.
func (s *VersionsService) List(ctx context.Context, function string, opts ListOptions) iter.Seq2[api.Version, error] {
	return all(ctx, opts, func(ctx context.Context, o ListOptions) (api.List[api.Version], error) {
		return s.ListPage(ctx, function, o)
	})
}

// Get reads a version of a function.
func (s *VersionsService) Get(ctx context.Context, function string, version int64, opts ...CallOption) (api.Version, error) {
	var out api.Version
	path, err := s.versionPath(function, version, "")
	if err != nil {
		return out, err
	}
	err = s.c.t.get(ctx, path, nil, &out, opts)
	return out, err
}

// SBOM returns the SBOM of a version as the server keeps it: a CycloneDX 1.5
// JSON document.
func (s *VersionsService) SBOM(ctx context.Context, function string, version int64, opts ...CallOption) ([]byte, error) {
	path, err := s.versionPath(function, version, "/sbom")
	if err != nil {
		return nil, err
	}
	a, err := s.c.t.do(ctx, &call{method: http.MethodGet, path: path, accept: contentTypeSBOM + ", " + contentTypeJSON}, opts)
	if err != nil {
		return nil, err
	}
	return a.body, nil
}

func (s *VersionsService) versionPath(function string, version int64, suffix string) (string, error) {
	if version < 1 {
		return "", fmt.Errorf("%w: version %d: versions are numbered from 1", ErrInvalidArgument, version)
	}
	return s.c.namespacePath("/functions/%s/versions/%s"+suffix, function, itoa64(version))
}

// AliasesService points the aliases of the functions of the client's
// namespace at their versions.
type AliasesService struct{ c *Client }

// Set points an alias of a function at a version, creating the alias when it
// does not exist.
func (s *AliasesService) Set(ctx context.Context, function, alias string, version int64, opts ...CallOption) (api.Alias, error) {
	var out api.Alias
	path, err := s.c.namespacePath("/functions/%s/aliases/%s", function, alias)
	if err != nil {
		return out, err
	}
	err = s.c.t.doJSON(ctx, &call{method: http.MethodPut, path: path}, api.SetAliasRequest{Version: version}, &out, opts)
	return out, err
}

// Get reads an alias of a function.
func (s *AliasesService) Get(ctx context.Context, function, alias string, opts ...CallOption) (api.Alias, error) {
	var out api.Alias
	path, err := s.c.namespacePath("/functions/%s/aliases/%s", function, alias)
	if err != nil {
		return out, err
	}
	err = s.c.t.get(ctx, path, nil, &out, opts)
	return out, err
}

// ListPage reads a page of the aliases of a function, by name.
func (s *AliasesService) ListPage(ctx context.Context, function string, opts ListOptions) (api.List[api.Alias], error) {
	path, err := s.c.namespacePath("/functions/%s/aliases", function)
	if err != nil {
		return api.List[api.Alias]{Items: []api.Alias{}}, err
	}
	return listPage[api.Alias](ctx, s.c, path, nil, opts)
}

// List yields every alias of a function, from the page opts selects on.
func (s *AliasesService) List(ctx context.Context, function string, opts ListOptions) iter.Seq2[api.Alias, error] {
	return all(ctx, opts, func(ctx context.Context, o ListOptions) (api.List[api.Alias], error) {
		return s.ListPage(ctx, function, o)
	})
}

// Delete deletes an alias of a function. The version stays.
func (s *AliasesService) Delete(ctx context.Context, function, alias string, opts ...CallOption) error {
	path, err := s.c.namespacePath("/functions/%s/aliases/%s", function, alias)
	if err != nil {
		return err
	}
	return s.c.t.doJSON(ctx, &call{method: http.MethodDelete, path: path}, nil, nil, opts)
}
