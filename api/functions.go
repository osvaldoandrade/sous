package api

// CreateFunctionRequest is the body of POST .../functions.
type CreateFunctionRequest struct {
	Name string `json:"name"`
	// Runtime is cs-js when empty.
	Runtime string `json:"runtime"`
	// Entry is the entry file, function.js when empty.
	Entry string `json:"entry"`
	// Handler is default when empty.
	Handler string `json:"handler"`
}

// Function is a function of a namespace, the answer of POST .../functions.
type Function struct {
	Tenant      string `json:"tenant"`
	Namespace   string `json:"namespace"`
	Name        string `json:"name"`
	Runtime     string `json:"runtime"`
	Entry       string `json:"entry"`
	Handler     string `json:"handler"`
	CreatedAtMS int64  `json:"created_at_ms"`
	// DeletedAtMS is when the delete of the function started, or nil.
	DeletedAtMS *int64 `json:"deleted_at_ms"`
}

// FunctionDetail is the answer of GET .../functions/{name}: the function, its
// aliases and its newest version.
type FunctionDetail struct {
	Aliases  []Alias  `json:"aliases"`
	Function Function `json:"function"`
	// LatestVersion is nil when no version was published.
	LatestVersion *Version `json:"latest_version"`
}

// UploadDraftRequest is the body of PUT .../functions/{name}/draft: the files
// of the bundle by path, each in standard base64.
type UploadDraftRequest struct {
	Files map[string]string `json:"files"`
}

// DraftUploaded is the answer of PUT .../functions/{name}/draft.
type DraftUploaded struct {
	DraftID     string `json:"draft_id"`
	ExpiresAtMS int64  `json:"expires_at_ms"`
	// SHA256 is the digest of the canonical bundle of the files, in hex.
	SHA256    string `json:"sha256"`
	SizeBytes int    `json:"size_bytes"`
}

// SetAliasRequest is the body of PUT .../functions/{name}/aliases/{alias}.
type SetAliasRequest struct {
	Version int64 `json:"version"`
}

// Alias is a name that points at a version of a function. It is the answer
// of PUT .../functions/{name}/aliases/{alias}.
type Alias struct {
	Alias       string `json:"alias"`
	Version     int64  `json:"version"`
	UpdatedAtMS int64  `json:"updated_at_ms"`
}

// AliasList is the answer of GET .../functions/{name}/aliases.
type AliasList struct {
	Aliases []Alias `json:"aliases"`
}
