package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/cespare/xxhash/v2"
)

// clotTarget speaks clot's own HTTP API, like the clients in sdk/ do: it asks for a workflow's result in the request that starts
// it, and goes to the leader of the engine that has the workflow. bench/cluster/setup.sh adds this file to Restate's load generator.
type clotTarget struct {
	http    *http.Client
	urls    []string
	token   string
	engines atomic.Uint64
	at      [4096]atomic.Uint32 // for each engine, which of urls was its leader last
}

func newClotTarget(c *Config) *clotTarget {
	t := &clotTarget{http: newHTTPClient(), token: c.ClotToken}
	t.http.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	for _, u := range strings.Split(c.ClotURLs, ",") {
		t.urls = append(t.urls, strings.TrimRight(u, "/"))
	}
	t.engines.Store(1)
	return t
}

func (t *clotTarget) engineOf(owner string) uint64 {
	n := t.engines.Load()
	if n == 1 {
		return 0
	}
	h := xxhash.NewWithSeed(1)
	_, _ = h.WriteString(owner)
	return h.Sum64() % n
}

// call gives the answer of whoever leads the engine that has `owner`, which is a workflow's id or "@KEY".
func (t *clotTarget) call(ctx context.Context, method, path, owner, body string) (int, []byte, error) {
	for range 10 {
		e := t.engineOf(owner)
		was := t.at[e].Load()
		req, err := http.NewRequestWithContext(ctx, method, t.urls[was]+path, strings.NewReader(body))
		if err != nil {
			return 0, nil, permanent("request", err)
		}
		req.Header.Set("Authorization", "Bearer "+t.token)
		resp, err := t.http.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return 0, nil, retryable("timeout", err)
			}
			if errors.Is(err, syscall.EADDRNOTAVAIL) {
				return 0, nil, retryable("client_ports", err)
			}
			t.at[e].CompareAndSwap(was, (was+1)%uint32(len(t.urls)))
			return 0, nil, retryable("conn", err)
		}
		b, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return 0, nil, retryable("conn", err)
		}
		switch {
		case resp.StatusCode == http.StatusTemporaryRedirect:
			if me, of, ok := strings.Cut(resp.Header.Get("Clot-Engine"), "/"); ok {
				n, err1 := strconv.ParseUint(of, 10, 32)
				m, err2 := strconv.ParseUint(me, 10, 32)
				if err1 != nil || err2 != nil || n == 0 || m >= n || n > uint64(len(t.at)) {
					return 0, nil, permanent("bad_engine", fmt.Errorf("%s/%s", me, of))
				}
				t.engines.Store(n)
				e = m
			}
			to := resp.Header.Get("Location")
			for i, u := range t.urls {
				if strings.HasPrefix(to, u+"/") {
					t.at[e].Store(uint32(i))
				}
			}
		case resp.StatusCode == http.StatusServiceUnavailable && strings.Contains(string(b), `"busy":true`):
			return 0, nil, retryable("busy", errors.New("too much to do already"))
		case resp.StatusCode == http.StatusServiceUnavailable:
			// It has no leader right now, or this machine doesn't know it yet.
			t.at[e].CompareAndSwap(was, (was+1)%uint32(len(t.urls)))
			return 0, nil, retryable("http_503", fmt.Errorf("%s", truncate(b)))
		case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
			return 0, nil, retryable(fmt.Sprintf("http_%d", resp.StatusCode), fmt.Errorf("%s", truncate(b)))
		default:
			return resp.StatusCode, b, nil
		}
	}
	return 0, nil, retryable("redirects", errors.New("sent from one to the next"))
}

// run starts a workflow, or finds the one an earlier attempt started, and gives its result.
func (t *clotTarget) run(ctx context.Context, id, key, kind, input string) ([]byte, error) {
	path, owner := "/workflows/"+url.PathEscape(id)+"?kind="+kind+"&wait=30", id
	if key != "" { // entities have no character that would have to be escaped
		path, owner = path+"&key="+key, "@"+key
	}
	began := time.Now()
	for {
		code, b, err := t.call(ctx, http.MethodPut, path, owner, input)
		if err != nil {
			return nil, err
		}
		if code != http.StatusOK && code != http.StatusCreated {
			return nil, permanent(fmt.Sprintf("http_%d", code), fmt.Errorf("%s", truncate(b)))
		}
		var s struct {
			Status, Result, Reason string
			LaterMs                float64 `json:"later_ms"`
		}
		if err := json.Unmarshal(b, &s); err != nil {
			return nil, permanent("bad_result", err)
		}
		switch s.Status {
		case "done":
			return []byte(s.Result), nil
		case "running":
			// Like Clot's own clients: too few connections are left to let everyone wait.
			if s.LaterMs > 0 {
				ms := max(s.LaterMs, float64(time.Since(began).Milliseconds())/4) * (0.75 + rand.Float64()/2)
				select {
				case <-ctx.Done():
					return nil, retryable("timeout", ctx.Err())
				case <-time.After(time.Duration(min(ms, 12000) * float64(time.Millisecond))):
				}
			}
		default:
			return nil, permanent("workflow_"+s.Status, errors.New(s.Reason))
		}
	}
}

func (t *clotTarget) Do(ctx context.Context, workload string, op *Op) error {
	if workload == A1 {
		b, err := t.run(ctx, op.ID, op.Entity, "add", fmt.Sprintf("%d %d", op.Idx, op.Delta))
		if err != nil {
			return err
		}
		return expectNumber(b)
	}
	kind := map[string]string{W1a: "seq", W1b: "seq", W2a: "seqRemote", W2b: "seqRemote", W3a: "fanout", W3b: "fanoutLocal", W4: "fanoutRemote"}[workload]
	if kind == "" {
		return permanent("workload", fmt.Errorf("unsupported workload %s", workload))
	}
	b, err := t.run(ctx, op.ID, "", kind, strconv.Itoa(op.N))
	if err != nil {
		return err
	}
	return checkResult(workload, b)
}

// counters gives the ten counters of an entity. One that nobody ever changed is 0.
func (t *clotTarget) counters(ctx context.Context, entity string) ([]int64, error) {
	code, b, err := t.call(ctx, http.MethodGet, "/keys/"+entity, "@"+entity, "")
	if err != nil {
		return nil, err
	}
	var s struct{ Values map[string]string }
	if code != http.StatusOK || json.Unmarshal(b, &s) != nil {
		return nil, permanent("bad_result", fmt.Errorf("%d %s", code, truncate(b)))
	}
	out := make([]int64, 10)
	for i := range out {
		if v, ok := s.Values["c"+strconv.Itoa(i)]; ok {
			if out[i], err = strconv.ParseInt(v, 10, 64); err != nil {
				return nil, permanent("bad_result", err)
			}
		}
	}
	return out, nil
}

func (t *clotTarget) Close() { t.http.CloseIdleConnections() }
