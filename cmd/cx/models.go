package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// Nil means unknown throughout this contract. An empty slice is a confirmed
// empty catalog (or a model confirmed to have no named reasoning efforts).
type modelInfo struct {
	ID            string   `json:"id"`
	Efforts       []string `json:"efforts"`
	DefaultEffort *string  `json:"default_effort"`
	Hidden        *bool    `json:"hidden,omitempty"`
}

type engineModels struct {
	Status      string      `json:"status"`
	Models      []modelInfo `json:"models"`
	Installed   *bool       `json:"installed"`
	LoginStatus *string     `json:"login_status"`
	Error       string      `json:"error,omitempty"`
}

type hostModels struct {
	Host       string                  `json:"host"`
	Profile    string                  `json:"profile"`
	ConfigMode string                  `json:"config_mode"`
	Engines    map[string]engineModels `json:"engines"`
}

type hostLimits struct {
	Host    string                     `json:"host"`
	Profile string                     `json:"profile"`
	Result  map[string]json.RawMessage `json:"result"`
}

// Stop querying after 30 seconds. The node call reserves a further minute for
// managedCommand.finish: process/Job Object exit, marked descendants and pipes
// are all joined before responding, including after cancellation.
const modelsQueryTimeout = 30 * time.Second
const modelsCleanupTimeout = time.Minute
const modelsNodeTimeout = modelsQueryTimeout + modelsCleanupTimeout

func modelsCLI(ctx context.Context, fs *flag.FlagSet, root *string, args []string) error {
	engine := fs.String("engine", "", "query one engine (default all)")
	profile := fs.String("profile", "", "credential profile (default host default_profile)")
	sandbox := fs.String("sandbox", defaultSandbox, "execution configuration mode")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("models accepts --engine ENGINE, --profile NAME and --sandbox MODE, without a job")
	}
	result, err := queryHostModels(ctx, *root, *engine, *profile, *sandbox)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}

func accountLimitsCLI(ctx context.Context, fs *flag.FlagSet, root *string, args []string) error {
	profile := fs.String("profile", "", "credential profile (default host default_profile)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("account-limits accepts only --profile NAME")
	}
	ctx, cancel := context.WithTimeout(ctx, modelsQueryTimeout)
	defer cancel()
	name, account, err := selectedProfile(*root, *profile, true)
	if err != nil {
		return err
	}
	env, err := account.probeEnv(*root)
	if err != nil {
		return errors.New("cannot read host account query environment")
	}
	result := hostLimits{Host: "local", Profile: name}
	if err = queryCodexAccount(ctx, env, aliases["limits"], fields{}, &result.Result); err != nil {
		return err
	}
	if len(result.Result) == 0 {
		return errors.New("account rate limits missing from Codex response")
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}

// modelConfigMode mirrors the job configuration: only read-only jobs isolate OpenCode from
// the account's configuration.
func modelConfigMode(sandbox string) string {
	if sandbox == "read-only" {
		return "isolated"
	}
	return "global"
}

func checkModelSandbox(sandbox string) error {
	switch sandbox {
	case "", "read-only", defaultSandbox, dangerFullAccess:
		return nil
	default:
		return fmt.Errorf("unknown sandbox %q", sandbox)
	}
}

func queryHostModels(ctx context.Context, root, engine, requestedProfile, sandbox string) (hostModels, error) {
	result := hostModels{Host: "local", ConfigMode: modelConfigMode(sandbox), Engines: map[string]engineModels{}}
	if err := checkModelSandbox(sandbox); err != nil {
		return result, err
	}
	if engine != "" {
		if _, err := lookupEngine(engine); err != nil {
			return result, err
		}
	}
	queryCtx, cancel := context.WithTimeout(ctx, modelsQueryTimeout)
	defer cancel()
	if err := queryCtx.Err(); err != nil {
		return result, err
	}
	name, profile, err := selectedProfile(root, requestedProfile, true)
	if err != nil {
		return result, err
	}
	result.Profile = name
	env, err := profile.probeEnv(root)
	if err != nil {
		return result, errors.New("cannot read host model query environment")
	}
	dir, lease, err := modelQueryDirectory(queryCtx, root, name, result.ConfigMode)
	if err != nil {
		return result, err
	}
	defer closeBestEffort(lease)
	facts := engineFacts(queryCtx, env, false, engine)
	type row struct {
		name string
		info engineModels
	}
	rows := make(chan row, len(engines))
	count := 0
	for _, e := range engines {
		if engine != "" && e.name != engine {
			continue
		}
		count++
		go func() {
			info, _ := facts[e.name].(fields)
			c := config{Dir: filepath.Join(dir, e.name), Sandbox: sandbox, localEnv: env}
			rows <- row{e.name, queryEngineModels(queryCtx, e, info, c)}
		}()
	}
	for range count {
		got := <-rows
		result.Engines[got.name] = got.info
	}
	// Parent cancellation is an interrupted observation, not a catalog result.
	return result, ctx.Err()
}

// A stable private location prevents OpenCode accumulating a location per
// observation. The profile/mode lease covers both initialization and cleanup;
// only the existing directory and file-lock contracts are needed.
func modelQueryDirectory(ctx context.Context, root, profile, mode string) (string, *os.File, error) {
	root, err := filepath.Abs(root)
	if err != nil {
		return "", nil, err
	}
	if err = os.MkdirAll(root, 0700); err != nil {
		return "", nil, err
	}
	dir := root
	for _, part := range []string{"tmp", "models", snapSum([]byte(profile)), mode} {
		dir = filepath.Join(dir, part)
		if err = ensurePrivateEngineDir(dir); err != nil {
			return "", nil, err
		}
	}
	lock := filepath.Join(dir, ".query.lock")
	if info, statErr := os.Lstat(lock); statErr == nil && !info.Mode().IsRegular() {
		return "", nil, fmt.Errorf("model query lock is not a regular file: %s", lock)
	} else if statErr != nil && !os.IsNotExist(statErr) {
		return "", nil, statErr
	}
	lease, err := lockUntil(ctx, lock)
	return dir, lease, err
}

func ensurePrivateEngineDir(dir string) error {
	if err := ensureCacheDir(dir); err != nil {
		return err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !privateSSHDir(info) {
		return fmt.Errorf("engine directory must be private: %s", dir)
	}
	return nil
}

func queryEngineModels(ctx context.Context, e engineSpec, facts fields, c config) engineModels {
	result := engineModels{Status: "unknown"}
	if login, ok := facts["login_status"].(string); ok {
		result.LoginStatus = &login
	}
	path, known := facts["path"]
	if known {
		installed := path != nil
		result.Installed = &installed
	}
	if known && path == nil {
		result.Status = "not_installed"
		return result
	}
	if !known {
		return result
	}
	if e.models == nil {
		result.Status = "unsupported"
		return result
	}
	err := ensurePrivateEngineDir(c.Dir)
	if err == nil {
		c.secret, err = modelQuerySecrets(c)
		if err == nil {
			result.Models, err = e.models(ctx, c)
			if err != nil {
				// Keep partial IDs when metadata could not be confirmed.
				result.Error = c.secret.text(err.Error())
			}
		}
	}
	if err != nil {
		result.Status = "error"
		if result.Error == "" {
			result.Error = c.secret.text(err.Error())
		}
	}
	if result.Models != nil {
		// Metadata enrichment may fail after the engine confirmed the ID set.
		// The catalog remains usable for IDs, with unknown efforts and a
		// diagnostic explaining the partial observation.
		result.Status = "available"
	}
	return result
}

// agyModels lists `agy models` IDs. Reasoning effort is part of each model ID.
func agyModels(ctx context.Context, c config) ([]modelInfo, error) {
	cmd := engineCommand("agy", "models")
	cmd.Dir = c.Dir
	cmd.Env = overrideEnv(cmd.Environ(), c.localEnv)
	var out bytes.Buffer
	cmd.Stdout = &out
	if _, err := runBoundedCommand(ctx, nil, engineLoginTimeout, cmd, nil, nil); err != nil {
		return nil, fmt.Errorf("agy models: %w", err)
	}
	models := make([]modelInfo, 0)
	for line := range strings.SplitSeq(out.String(), "\n") {
		id, _, _ := strings.Cut(strings.TrimSpace(line), "\t")
		if id == "" || strings.ContainsAny(id, " .:") {
			continue
		}
		models = append(models, modelInfo{ID: id})
	}
	if len(models) == 0 {
		return nil, errors.New("agy models returned no model IDs")
	}
	return models, nil
}

func codexModels(ctx context.Context, c config) (models []modelInfo, err error) {
	err = withCodexServer(ctx, c, func(s *server) error {
		var queryErr error
		models, queryErr = readCodexModels(ctx, s.query)
		return queryErr
	})
	return models, err
}

// Authentication is a provider capability, not an inference request. A nil
// answer means this app-server did not supply requiresOpenaiAuth.
func codexAuthenticationRequired(ctx context.Context, env []string) (*bool, error) {
	ctx, cancel := context.WithTimeout(ctx, engineLoginTimeout)
	defer cancel()
	var account struct {
		RequiresOpenaiAuth *bool `json:"requiresOpenaiAuth"`
	}
	if err := queryCodexAccount(ctx, env, "account/read", fields{"refreshToken": false}, &account); err != nil {
		return nil, err
	}
	return account.RequiresOpenaiAuth, nil
}

func queryCodexAccount(ctx context.Context, env []string, method string, params fields, result any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "cx-codex-account-")
	if err != nil {
		return err
	}
	defer removeTreeBestEffort(dir)
	return withCodexServer(ctx, config{Dir: dir, localEnv: env}, func(s *server) error {
		return s.query(ctx, method, params, result)
	})
}

// Job-independent Codex observations share initialization, diagnostics and bounded cleanup.
func withCodexServer(ctx context.Context, c config, query func(*server) error) (err error) {
	if err = ctx.Err(); err != nil {
		return err
	}
	c.secret, err = modelQuerySecrets(c)
	if err != nil {
		return err
	}
	cmd := engineCommand("codex", "app-server", "--listen", "stdio://")
	cmd.Dir = c.Dir
	cmd.Env = overrideEnv(cmd.Environ(), c.localEnv)
	s, finish, err := startModelServer(c, cmd)
	if err != nil {
		return err
	}
	defer func() { err = finish(err) }()
	if err = s.query(ctx, "initialize", initializeParams(), nil); err != nil {
		return err
	}
	if err = s.sendContext(ctx, fields{"method": "initialized"}); err != nil {
		return err
	}
	return query(s)
}

func modelQuerySecrets(c config, extra ...string) (*secretFilter, error) {
	values := map[string]string{}
	if c.secret != nil {
		for i, value := range c.secret.values {
			values[fmt.Sprint(i)] = value
		}
	}
	for _, entry := range append(append([]string{}, c.localEnv...), extra...) {
		key, value, _ := strings.Cut(entry, "=")
		values[key] = value
	}
	return newSecretFilter(values)
}

func startModelServer(c config, cmd *exec.Cmd) (*server, func(error) error, error) {
	log := &queryDiagnosticLog{}
	stderr, flush := c.secret.output(cmd, log)
	cmd.Stderr = stderr
	s, err := startServer(c, cmd, true)
	if err != nil {
		return nil, nil, errors.Join(err, flush())
	}
	return s, func(queryErr error) error {
		err := errors.Join(queryErr, s.closeQuery())
		if detail := log.text(); err != nil && detail != "" {
			return fmt.Errorf("%w; stderr: %s", err, detail)
		}
		return err
	}, nil
}

type modelQuery func(context.Context, string, any, any) error

func readCodexModels(ctx context.Context, query modelQuery) ([]modelInfo, error) {
	models := make([]modelInfo, 0)
	var cursor *string
	seen := map[string]bool{}
	for {
		var page struct {
			Data []struct {
				ID, Model                 string
				SupportedReasoningEfforts []struct{ ReasoningEffort *string }
				DefaultReasoningEffort    *string
				Hidden                    *bool
			}
			NextCursor *string
		}
		if err := query(ctx, "model/list", fields{"cursor": cursor, "limit": 100, "includeHidden": true}, &page); err != nil {
			return nil, err
		}
		if page.Data == nil {
			return nil, nil
		}
		for _, model := range page.Data {
			id := model.Model
			if id == "" {
				id = model.ID
			}
			if id == "" {
				return nil, errors.New("model/list returned a model without an ID")
			}
			info := modelInfo{ID: id, DefaultEffort: nonemptyModelValue(model.DefaultReasoningEffort), Hidden: model.Hidden}
			if model.SupportedReasoningEfforts != nil {
				info.Efforts = []string{}
				for _, effort := range model.SupportedReasoningEfforts {
					if nonemptyModelValue(effort.ReasoningEffort) == nil {
						info.Efforts = nil
						break
					}
					info.Efforts = append(info.Efforts, *effort.ReasoningEffort)
				}
			}
			models = append(models, info)
		}
		cursor = nonemptyModelValue(page.NextCursor)
		if cursor == nil {
			return models, nil
		}
		if seen[*cursor] {
			return nil, errors.New("model/list repeated a pagination cursor")
		}
		seen[*cursor] = true
	}
}

func nonemptyModelValue(value *string) *string {
	if value != nil && *value != "" {
		return value
	}
	return nil
}

func opencodeModels(ctx context.Context, c config) (models []modelInfo, err error) {
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	control, err := opencodeConfigEnv(c.Dir, c.Dir, c.Sandbox)
	if err != nil {
		return nil, err
	}
	// Jobs replace inline config with their own controls too. Queries need no
	// permissions or provider policy, but must use the same account/config mode.
	control = append(control, "OPENCODE_CONFIG_CONTENT", "OPENCODE_PASSWORD", "OPENCODE_SERVER_PASSWORD="+rand.Text())
	c.secret, err = modelQuerySecrets(c, control[len(control)-1])
	if err != nil {
		return nil, err
	}
	cmd := engineCommand("opencode", "serve", "--stdio", "--port", "0")
	cmd.Dir = c.Dir
	cmd.Env = overrideEnv(overrideEnv(cmd.Environ(), c.localEnv), control)
	s, finish, err := startModelServer(c, cmd)
	if err != nil {
		return nil, err
	}
	defer func() { err = finish(err) }()
	url, err := firstFrameURL(ctx, s.frames)
	if err != nil {
		return nil, err
	}
	r := runner{ctx: ctx, dir: c.Dir, c: c}
	target := []string{"--server", url}
	// OpenCode's models CLI owns its plugin/provider readiness rule. Reuse it
	// against this very server, then read IDs and variants in one API snapshot.
	out, err := r.opencodeCommandContext(ctx, control, target, "models")
	if err != nil {
		return nil, err
	}
	models = make([]modelInfo, 0)
	ids := map[string]bool{}
	for line := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
		id := strings.TrimSpace(line)
		if id == "" {
			continue
		}
		if _, err = opencodeProvider(id); err != nil || len(strings.Fields(id)) != 1 {
			return nil, errors.New("opencode models returned an invalid model ID")
		}
		if ids[id] {
			continue
		}
		ids[id] = true
		models = append(models, modelInfo{ID: id})
	}
	out, err = r.opencodeCommandContext(ctx, control, target, "api", "get", "/api/model")
	if err != nil {
		return models, err
	}
	details, err := decodeOpencodeModels(out)
	if err != nil {
		return models, err
	}
	byID := make(map[string]modelInfo, len(details))
	for _, model := range details {
		if _, exists := byID[model.ID]; exists {
			return models, errors.New("OpenCode model API returned duplicate IDs; variants unknown")
		}
		byID[model.ID] = model
	}
	matches := details != nil && len(models) == len(byID)
	for _, model := range models {
		if _, ok := byID[model.ID]; !ok {
			matches = false
		}
	}
	if !matches {
		return models, errors.New("OpenCode CLI/API model sets differ; CLI IDs retained, variants unknown")
	}
	return details, nil
}

func firstFrameURL(ctx context.Context, frames <-chan frame) (string, error) {
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case f, ok := <-frames:
		if !ok || f.err != nil {
			return "", fmt.Errorf("%w: %v", errServerClosed, f.err)
		}
		var ready struct{ URL string }
		if err := json.Unmarshal(f.raw, &ready); err != nil {
			return "", fmt.Errorf("OpenCode serve readiness: %w", err)
		}
		if ready.URL == "" {
			return "", errors.New("OpenCode serve returned no URL")
		}
		return ready.URL, nil
	}
}

// V2 GET /api/model returns {data: Model.Info[]}; variants is an array of
// {id: string}. /api/model/default names the default model, not a default
// variant, so it cannot supply default_effort.
func decodeOpencodeModels(data []byte) ([]modelInfo, error) {
	var response struct {
		Data []struct {
			ID, ProviderID string
			Variants       []struct{ ID *string }
		}
	}
	if err := json.Unmarshal(data, &response); err != nil {
		return nil, fmt.Errorf("OpenCode models: %w", err)
	}
	if response.Data == nil {
		return nil, nil
	}
	models := make([]modelInfo, 0, len(response.Data))
	for _, model := range response.Data {
		if model.ID == "" || model.ProviderID == "" {
			return nil, errors.New("OpenCode model needs id and providerID")
		}
		info := modelInfo{ID: model.ProviderID + "/" + model.ID}
		if model.Variants != nil {
			info.Efforts = []string{}
			for _, variant := range model.Variants {
				if nonemptyModelValue(variant.ID) == nil {
					info.Efforts = nil
					break
				}
				info.Efforts = append(info.Efforts, *variant.ID)
			}
		}
		models = append(models, info)
	}
	return models, nil
}
