package web

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/nosoop-onlyslop/rtl2hass/internal/app"
	"github.com/nosoop-onlyslop/rtl2hass/internal/config"
	"github.com/nosoop-onlyslop/rtl2hass/internal/mappings"
	"github.com/nosoop-onlyslop/rtl2hass/internal/store"
)

type nopPublisher struct {
	mu   sync.Mutex
	msgs int
}

func (p *nopPublisher) Publish(string, []byte, bool) error {
	p.mu.Lock()
	p.msgs++
	p.mu.Unlock()
	return nil
}

func testServer(t *testing.T) (*Server, *app.App) {
	t.Helper()
	cfg := config.Default()
	cfg.Bridge.ID = "test"
	cfg.Storage.Path = t.TempDir() + "/web.db"
	st, err := store.Open(cfg.Storage.Path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	m, err := mappings.Load()
	if err != nil {
		t.Fatal(err)
	}
	a := app.New(cfg, st, m, nil)
	a.SetPublisher(&nopPublisher{})
	srv, err := New(a, nil)
	if err != nil {
		t.Fatal(err)
	}
	return srv, a
}

func doReq(t *testing.T, h http.Handler, method, target string, form url.Values) (*http.Response, string) {
	t.Helper()
	var body io.Reader
	if form != nil {
		body = strings.NewReader(form.Encode())
	}
	req := httptest.NewRequest(method, target, body)
	if form != nil {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	resp := rec.Result()
	b, _ := io.ReadAll(resp.Body)
	return resp, string(b)
}

func TestDashboardExposeAndDevicePages(t *testing.T) {
	srv, a := testServer(t)
	h := srv.Handler()
	payload := `{"time":"2025-01-02 03:04:05","model":"Acurite-986","id":12345,"channel":"1R","battery_ok":1,"temperature_F":34.0,"status":0,"mic":"CRC"}`
	a.HandleEvent("rtl_433/host/events", []byte(payload))

	resp, body := doReq(t, h, http.MethodGet, "/", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET / status = %d", resp.StatusCode)
	}
	if !strings.Contains(body, "Acurite-986") || !strings.Contains(body, "Discovered sources") {
		t.Fatalf("dashboard missing discovered source: %s", body)
	}
	if !strings.Contains(body, "Expose") {
		t.Fatal("dashboard missing expose button")
	}
	if strings.Contains(body, "/toggle") || strings.Contains(body, "/assign") || strings.Contains(body, ">Adopt<") || strings.Contains(body, ">Disable<") {
		t.Fatal("dashboard should not contain disable or adopt operations")
	}
	if strings.Contains(body, ">Fields<") {
		t.Fatal("dashboard should not contain Fields columns")
	}

	discovered, _ := a.ListDiscoveredSources()
	key := discovered[0].Source.SourceKey
	resp, body = doReq(t, h, http.MethodPost, "/sources/"+key+"/expose", url.Values{})
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("expose status = %d body=%s", resp.StatusCode, body)
	}
	loc := resp.Header.Get("Location")
	if !strings.HasPrefix(loc, "/devices/") {
		t.Fatalf("unexpected redirect %q", loc)
	}

	resp, body = doReq(t, h, http.MethodGet, loc, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("device page status = %d", resp.StatusCode)
	}
	if !strings.Contains(body, "Acurite-986-1R-12345") || !strings.Contains(body, "Home Assistant entities") {
		t.Fatalf("device page missing expected content")
	}

	// Toggle off through form.
	resp, _ = doReq(t, h, http.MethodPost, loc+"/toggle", url.Values{"enabled": {"0"}, "next": {"/"}})
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("toggle status = %d", resp.StatusCode)
	}
	devices, _ := a.ListDevices()
	if len(devices) != 1 || devices[0].Device.Enabled {
		t.Fatalf("device should be disabled: %+v", devices)
	}
}

