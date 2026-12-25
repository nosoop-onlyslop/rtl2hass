package web

import (
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io/fs"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/nosoop-onlyslop/rtl2hass/internal/app"
)

//go:embed templates/*.html
var templateFS embed.FS

//go:embed static/*
var staticFS embed.FS

type Server struct {
	app  *app.App
	log  *slog.Logger
	tmpl *template.Template
}

type baseData struct {
	Title         string
	BridgeID      string
	MQTTConnected bool
	Now           time.Time
}

type indexData struct {
	baseData
	Dashboard  *app.Dashboard
	Devices    []app.DeviceSummary
	Discovered []app.SourceSummary
}

type deviceData struct {
	baseData
	Detail *app.DeviceDetail
}

type errorData struct {
	baseData
	Message string
}

func New(a *app.App, log *slog.Logger) (*Server, error) {
	if log == nil {
		log = slog.Default()
	}
	funcs := template.FuncMap{
		"fmtTime": func(t time.Time) string {
			if t.IsZero() {
				return "never"
			}
			return t.Local().Format("2006-01-02 15:04:05")
		},
		"ago": func(t time.Time, now time.Time) string {
			if t.IsZero() {
				return "never"
			}
			d := now.Sub(t)
			if d < 0 {
				d = 0
			}
			switch {
			case d < time.Minute:
				return "just now"
			case d < time.Hour:
				return fmt.Sprintf("%dm ago", int(d.Minutes()))
			case d < 24*time.Hour:
				return fmt.Sprintf("%dh%dm ago", int(d.Hours()), int(d.Minutes())%60)
			default:
				return fmt.Sprintf("%dd ago", int(d.Hours()/24))
			}
		},
		"join": strings.Join,
		"add":  func(a, b int) int { return a + b },
	}
	tmpl, err := template.New("").Funcs(funcs).ParseFS(templateFS, "templates/*.html")
	if err != nil {
		return nil, fmt.Errorf("parse web templates: %w", err)
	}
	return &Server{app: a, log: log, tmpl: tmpl}, nil
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", s.handleIndex)
	mux.HandleFunc("GET /devices/{id}", s.handleDevice)
	mux.HandleFunc("POST /devices/{id}/toggle", s.handleToggleDevice)
	mux.HandleFunc("POST /devices/{id}/update", s.handleUpdateDevice)
	mux.HandleFunc("POST /devices/{id}/migrate", s.handleMigrate)
	mux.HandleFunc("POST /devices/{id}/sources/{key}/activate", s.handleActivateSource)
	mux.HandleFunc("POST /sources/{key}/expose", s.handleExposeSource)
	mux.HandleFunc("POST /sources/{key}/assign", s.handleAssignSource)
	mux.HandleFunc("GET /api/status", s.handleAPIStatus)
	mux.HandleFunc("GET /api/devices", s.handleAPIDevices)
	mux.HandleFunc("GET /api/sources", s.handleAPISources)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte("ok\n"))
	})
	sub, err := fs.Sub(staticFS, "static")
	if err == nil {
		mux.Handle("GET /static/", http.StripPrefix("/static/", http.FileServer(http.FS(sub))))
	}
	return mux
}

func (s *Server) base(title string) baseData {
	return baseData{
		Title:         title,
		BridgeID:      s.app.Config().Bridge.ID,
		MQTTConnected: s.app.MQTTConnected(),
		Now:           time.Now(),
	}
}

func (s *Server) render(w http.ResponseWriter, name string, data any) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := s.tmpl.ExecuteTemplate(w, name, data); err != nil {
		s.log.Error("template render failed", "template", name, "err", err)
		http.Error(w, "internal server error", http.StatusInternalServerError)
	}
}

func (s *Server) renderError(w http.ResponseWriter, r *http.Request, status int, err error) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	data := errorData{baseData: s.base("Error"), Message: err.Error()}
	if execErr := s.tmpl.ExecuteTemplate(w, "error.html", data); execErr != nil {
		http.Error(w, err.Error(), status)
	}
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	dash, err := s.app.DashboardData()
	if err != nil {
		s.renderError(w, r, http.StatusInternalServerError, err)
		return
	}
	data := indexData{
		baseData:   s.base("rtl2hass"),
		Dashboard:  dash,
		Devices:    dash.Devices,
		Discovered: dash.Discovered,
	}
	s.render(w, "index.html", data)
}

func parseID(r *http.Request, name string) (int64, error) {
	v := r.PathValue(name)
	id, err := strconv.ParseInt(v, 10, 64)
	if err != nil || id <= 0 {
		return 0, fmt.Errorf("invalid id %q", v)
	}
	return id, nil
}

func (s *Server) handleDevice(w http.ResponseWriter, r *http.Request) {
	id, err := parseID(r, "id")
	if err != nil {
		s.renderError(w, r, http.StatusBadRequest, err)
		return
	}
	detail, err := s.app.GetDeviceDetail(id)
	if errors.Is(err, app.ErrNotFound) {
		s.renderError(w, r, http.StatusNotFound, errors.New("device not found"))
		return
	}
	if err != nil {
		s.renderError(w, r, http.StatusInternalServerError, err)
		return
	}
	s.render(w, "device.html", deviceData{baseData: s.base(detail.Device.Name), Detail: detail})
}

func redirectNext(w http.ResponseWriter, r *http.Request, fallback string) {
	next := r.FormValue("next")
	if next == "" || !strings.HasPrefix(next, "/") || strings.HasPrefix(next, "//") {
		next = fallback
	}
	http.Redirect(w, r, next, http.StatusSeeOther)
}

func (s *Server) handleToggleDevice(w http.ResponseWriter, r *http.Request) {
	id, err := parseID(r, "id")
	if err != nil {
		s.renderError(w, r, http.StatusBadRequest, err)
		return
	}
	enabled := r.FormValue("enabled")
	want := enabled == "1" || enabled == "true"
	if err := s.app.SetDeviceEnabled(id, want); err != nil {
		s.renderError(w, r, http.StatusBadRequest, err)
		return
	}
	redirectNext(w, r, fmt.Sprintf("/devices/%d", id))
}

func (s *Server) handleUpdateDevice(w http.ResponseWriter, r *http.Request) {
	id, err := parseID(r, "id")
	if err != nil {
		s.renderError(w, r, http.StatusBadRequest, err)
		return
	}
	if err := r.ParseForm(); err != nil {
		s.renderError(w, r, http.StatusBadRequest, err)
		return
	}
	err = s.app.UpdateDevice(id, r.FormValue("name"), r.FormValue("manufacturer"), r.FormValue("model"), r.FormValue("area"))
	if err != nil {
		s.renderError(w, r, http.StatusBadRequest, err)
		return
	}
	http.Redirect(w, r, fmt.Sprintf("/devices/%d", id), http.StatusSeeOther)
}

func (s *Server) handleExposeSource(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if err := r.ParseForm(); err != nil {
		s.renderError(w, r, http.StatusBadRequest, err)
		return
	}
	dev, err := s.app.ExposeSource(key, r.FormValue("name"))
	if err != nil {
		s.renderError(w, r, http.StatusBadRequest, err)
		return
	}
	http.Redirect(w, r, fmt.Sprintf("/devices/%d", dev.ID), http.StatusSeeOther)
}

func (s *Server) handleAssignSource(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if err := r.ParseForm(); err != nil {
		s.renderError(w, r, http.StatusBadRequest, err)
		return
	}
	id, err := strconv.ParseInt(r.FormValue("device_id"), 10, 64)
	if err != nil || id <= 0 {
		s.renderError(w, r, http.StatusBadRequest, errors.New("select a device to adopt this source"))
		return
	}
	retire := r.FormValue("retire") != ""
	if err := s.app.AssignSource(key, id, retire); err != nil {
		s.renderError(w, r, http.StatusBadRequest, err)
		return
	}
	http.Redirect(w, r, fmt.Sprintf("/devices/%d", id), http.StatusSeeOther)
}

func (s *Server) handleMigrate(w http.ResponseWriter, r *http.Request) {
	id, err := parseID(r, "id")
	if err != nil {
		s.renderError(w, r, http.StatusBadRequest, err)
		return
	}
	if err := r.ParseForm(); err != nil {
		s.renderError(w, r, http.StatusBadRequest, err)
		return
	}
	key := r.FormValue("source_key")
	if key == "" {
		s.renderError(w, r, http.StatusBadRequest, errors.New("select a discovered source"))
		return
	}
	retire := r.FormValue("retire") != ""
	if err := s.app.AssignSource(key, id, retire); err != nil {
		s.renderError(w, r, http.StatusBadRequest, err)
		return
	}
	http.Redirect(w, r, fmt.Sprintf("/devices/%d", id), http.StatusSeeOther)
}

func (s *Server) handleActivateSource(w http.ResponseWriter, r *http.Request) {
	id, err := parseID(r, "id")
	if err != nil {
		s.renderError(w, r, http.StatusBadRequest, err)
		return
	}
	key := r.PathValue("key")
	if err := s.app.SetActiveSource(id, key); err != nil {
		s.renderError(w, r, http.StatusBadRequest, err)
		return
	}
	http.Redirect(w, r, fmt.Sprintf("/devices/%d", id), http.StatusSeeOther)
}

func (s *Server) writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func (s *Server) handleAPIStatus(w http.ResponseWriter, r *http.Request) {
	devices, err := s.app.ListDevices()
	if err != nil {
		s.writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	sources, err := s.app.ListDiscoveredSources()
	if err != nil {
		s.writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]any{
		"bridge_id":      s.app.Config().Bridge.ID,
		"mqtt_connected": s.app.MQTTConnected(),
		"devices":        len(devices),
		"discovered":     len(sources),
	})
}

func (s *Server) handleAPIDevices(w http.ResponseWriter, r *http.Request) {
	devices, err := s.app.ListDevices()
	if err != nil {
		s.writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	s.writeJSON(w, http.StatusOK, devices)
}

func (s *Server) handleAPISources(w http.ResponseWriter, r *http.Request) {
	sources, err := s.app.ListDiscoveredSources()
	if err != nil {
		s.writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	s.writeJSON(w, http.StatusOK, sources)
}
