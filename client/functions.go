package client

import (
	"context"
	"encoding/base64"
	"fmt"
	"iter"
	"net/http"

	"github.com/osvaldoandrade/sous/api"
)

// FunctionsService manages the functions of the client's namespace and their
// drafts.
type FunctionsService struct{ c *Client }

// Create creates a function: POST .../functions. Creating one that exists
// with the same runtime, entry and handler returns the existing record; with
// others it is an *APIError CS_ALREADY_EXISTS (IsConflict).
func (s *FunctionsService) Create(ctx context.Context, req api.CreateFunctionRequest, opts ...CallOption) (api.Function, error) {
	var out api.Function
	path, err := s.c.namespacePath("/functions")
	if err != nil {
		return out, err
	}
	err = s.c.t.doJSON(ctx, &call{method: http.MethodPost, path: path}, req, &out, opts)
	return out, err
}

// ListPage reads a page of the functions of the namespace, by name.
func (s *FunctionsService) ListPage(ctx context.Context, opts ListOptions) (api.List[api.Function], error) {
	path, err := s.c.namespacePath("/functions")
	if err != nil {
		return api.List[api.Function]{Items: []api.Function{}}, err
	}
	return listPage[api.Function](ctx, s.c, path, nil, opts)
}

// List yields every function of the namespace, from the page opts selects on.
func (s *FunctionsService) List(ctx context.Context, opts ListOptions) iter.Seq2[api.Function, error] {
	return all(ctx, opts, s.ListPage)
}

// Get reads a function, its aliases and its latest version. A function whose
// delete has not finished is CS_NOT_FOUND (IsNotFound) unless the call has the
// option IncludeDeleted.
func (s *FunctionsService) Get(ctx context.Context, name string, opts ...CallOption) (api.FunctionDetail, error) {
	var out api.FunctionDetail
	path, err := s.c.namespacePath("/functions/%s", name)
	if err != nil {
		return out, err
	}
	err = s.c.t.get(ctx, path, nil, &out, opts)
	return out, err
}

// Delete deletes a function, its versions, aliases and drafts, and what runs
// it: its schedules, subscriptions and the activities of worker bindings.
func (s *FunctionsService) Delete(ctx context.Context, name string, opts ...CallOption) error {
	path, err := s.c.namespacePath("/functions/%s", name)
	if err != nil {
		return err
	}
	return s.c.t.doJSON(ctx, &call{method: http.MethodDelete, path: path}, nil, nil, opts)
}

// Draft is the body of an upload of a draft: the files of the bundle, or the
// bundle as a gzip tar. Set one of the two.
type Draft struct {
	// Files are the files of the bundle by their paths in it, such as
	// manifest.json and function.js. They are sent as JSON, each in base64.
	Files map[string][]byte
	// TarGz is the bundle as a .tar.gz, such as tar -C dir -czf makes. It is
	// sent as it is, as application/gzip.
	TarGz []byte
}

// UploadDraft uploads the files of a new draft of the function: PUT
// .../functions/{name}/draft. Each upload makes a draft with an ID of its
// own, which Versions.Publish makes a version of until it expires.
func (s *FunctionsService) UploadDraft(ctx context.Context, name string, draft Draft, opts ...CallOption) (api.DraftUploaded, error) {
	var out api.DraftUploaded
	path, err := s.c.namespacePath("/functions/%s/draft", name)
	if err != nil {
		return out, err
	}
	switch {
	case len(draft.Files) > 0 && len(draft.TarGz) > 0:
		return out, fmt.Errorf("%w: a draft has files or a gzip tar, not both", ErrInvalidArgument)
	case len(draft.TarGz) > 0:
		c := &call{method: http.MethodPut, path: path, body: draft.TarGz, contentType: contentTypeGzip}
		err = s.c.t.doJSON(ctx, c, nil, &out, opts)
	case len(draft.Files) > 0:
		files := make(map[string]string, len(draft.Files))
		for name, data := range draft.Files {
			files[name] = base64.StdEncoding.EncodeToString(data)
		}
		err = s.c.t.doJSON(ctx, &call{method: http.MethodPut, path: path}, api.UploadDraftRequest{Files: files}, &out, opts)
	default:
		return out, fmt.Errorf("%w: a draft needs its files or a gzip tar of them", ErrInvalidArgument)
	}
	return out, err
}
