// Command lux-web is a multi-user control panel for the lux downloader.
package main

import (
	"bufio"
	"context"
	"crypto/subtle"
	_ "embed"
	"encoding/json"
	"flag"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

//go:embed index.html
var page []byte

type Job struct {
	ID       int       `json:"id"`
	Owner    string    `json:"owner"`
	URL      string    `json:"url"`
	Format   string    `json:"format"`
	Playlist bool      `json:"playlist"`
	StartAt  time.Time `json:"startAt"`
	Status   string    `json:"status"` // queued, running, paused, done, failed, canceled
	Progress float64   `json:"progress"`
	Size     int64     `json:"size"`
	Speed    int64     `json:"speed"`
	Tries    int       `json:"tries"`
	Files    []string  `json:"files"`
	Log      []string  `json:"log"`
	busy     bool
	cancel   context.CancelFunc
}

type Rule struct {
	From string `json:"from"` // HH:MM, server time
	To   string `json:"to"`
	Max  int    `json:"max"` // 0 holds the queue
}

type Settings struct {
	Max          int    `json:"max"`
	Retries      int    `json:"retries"`
	AllowPrivate bool   `json:"allowPrivate"`
	Rules        []Rule `json:"rules"`
}

var (
	mu    sync.Mutex
	store = struct {
		Next     int      `json:"next"`
		Settings Settings `json:"settings"`
		Jobs     []*Job   `json:"jobs"`
	}{Next: 1, Settings: Settings{Max: 2, Retries: 1}}
	users = map[string]string{} // token -> user name
	start = time.Now()

	lux, dir, state, cookie, name, version string
	threads                                int

	percent = regexp.MustCompile(`(\d+(?:\.\d+)?)%`)
	format  = regexp.MustCompile(`^[\w.+-]{0,40}$`)
)

// save must be called with mu held.
func save() {
	b, err := json.Marshal(store)
	if err == nil {
		err = os.WriteFile(state+".tmp", b, 0o600)
	}
	if err == nil {
		err = os.Rename(state+".tmp", state)
	}
	if err != nil {
		log.Printf("save state: %v", err)
	}
}

func limit(now time.Time) int {
	t := now.Format("15:04")
	for _, r := range store.Settings.Rules {
		in := t >= r.From && t < r.To
		if r.From > r.To { // crosses midnight
			in = t >= r.From || t < r.To
		}
		if in {
			return r.Max
		}
	}
	return store.Settings.Max
}

func folder(id int) string { return filepath.Join(dir, strconv.Itoa(id)) }

// sample measures the files on disk; must be called with mu held.
func sample(j *Job) {
	var size int64
	j.Files = nil
	entries, _ := os.ReadDir(folder(j.ID))
	for _, e := range entries {
		if i, err := e.Info(); err == nil && !e.IsDir() {
			size += i.Size()
			j.Files = append(j.Files, e.Name())
		}
	}
	j.Speed, j.Size = max(0, size-j.Size), size
}

func schedule() {
	for range time.Tick(time.Second) {
		mu.Lock()
		running := 0
		for _, j := range store.Jobs {
			if j.Status == "running" {
				running++
				sample(j)
			}
		}
		for _, j := range store.Jobs {
			if running < limit(time.Now()) && j.Status == "queued" && !j.busy && time.Now().After(j.StartAt) {
				ctx, cancel := context.WithCancel(context.Background())
				j.Status, j.busy, j.cancel = "running", true, cancel
				running++
				save()
				go run(ctx, j)
			}
		}
		mu.Unlock()
	}
}

// splitLines splits on \r too, because progress bars redraw with it.
func splitLines(b []byte, eof bool) (int, []byte, error) {
	if i := strings.IndexAny(string(b), "\r\n"); i >= 0 {
		return i + 1, b[:i], nil
	}
	if eof && len(b) > 0 {
		return len(b), b, nil
	}
	return 0, nil, nil
}

func args(extra ...string) []string {
	if cookie != "" {
		extra = append([]string{"-c", cookie}, extra...)
	}
	return extra
}

func run(ctx context.Context, j *Job) {
	a := args("-o", folder(j.ID), "-n", strconv.Itoa(threads))
	if j.Format != "" {
		a = append(a, "-f", j.Format)
	}
	if j.Playlist {
		a = append(a, "-p")
	}
	cmd := exec.CommandContext(ctx, lux, append(a, j.URL)...)
	cmd.WaitDelay = 5 * time.Second
	err := os.MkdirAll(folder(j.ID), 0o750)
	out, perr := cmd.StdoutPipe()
	if err == nil {
		err = perr
	}
	if err == nil {
		cmd.Stderr = cmd.Stdout
		err = cmd.Start()
	}
	if err == nil {
		s := bufio.NewScanner(out)
		s.Split(splitLines)
		for s.Scan() {
			line := strings.TrimSpace(s.Text())
			mu.Lock()
			if m := percent.FindStringSubmatch(line); m != nil {
				j.Progress, _ = strconv.ParseFloat(m[1], 64)
			} else if line != "" {
				j.Log = append(j.Log, line)
				j.Log = j.Log[max(0, len(j.Log)-50):]
			}
			mu.Unlock()
		}
		err = cmd.Wait()
	}

	mu.Lock()
	defer mu.Unlock()
	j.cancel()
	j.busy = false
	sample(j)
	j.Speed = 0
	if j.Status == "running" { // otherwise paused or canceled by a user
		switch {
		case err == nil:
			j.Status, j.Progress = "done", 100
		case j.Tries < store.Settings.Retries:
			j.Tries++
			j.Status, j.StartAt = "queued", time.Now().Add(30*time.Second)
			j.Log = append(j.Log, err.Error()+", retrying in 30s")
		default:
			j.Status = "failed"
			j.Log = append(j.Log, err.Error())
		}
	}
	save()
}

func send(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, code int, msg string) {
	send(w, code, map[string]string{"error": msg})
}

// public rejects URLs that resolve to internal addresses (SSRF guard).
func public(host string) bool {
	ips, err := net.LookupIP(host)
	return err == nil && !slices.ContainsFunc(ips, func(ip net.IP) bool {
		return ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsUnspecified()
	})
}

func read(w http.ResponseWriter, r *http.Request) (j Job, ok bool) {
	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<10)).Decode(&j)
	u, uerr := url.Parse(j.URL)
	if err != nil || uerr != nil || (u.Scheme != "http" && u.Scheme != "https") || !format.MatchString(j.Format) {
		fail(w, 400, "send an http(s) URL and a valid stream ID")
		return j, false
	}
	mu.Lock()
	allow := store.Settings.AllowPrivate
	mu.Unlock()
	if !allow && !public(u.Hostname()) {
		fail(w, 400, "host is unknown or internal")
		return j, false
	}
	return j, true
}

type handler func(w http.ResponseWriter, r *http.Request, user string)

func auth(h handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" && r.Header.Get("X-Lux") == "" {
			fail(w, 403, "missing X-Lux header")
			return
		}
		if len(users) == 0 { // local mode; the Host check stops DNS rebinding
			host, _, _ := net.SplitHostPort(r.Host)
			if host == "localhost" || host == "127.0.0.1" || host == "::1" {
				h(w, r, "admin")
				return
			}
		}
		got := ""
		if c, err := r.Cookie("token"); err == nil {
			got, _ = url.QueryUnescape(c.Value)
		}
		if b := r.Header.Get("Authorization"); b != "" {
			got = strings.TrimPrefix(b, "Bearer ")
		}
		for token, user := range users {
			if subtle.ConstantTimeCompare([]byte(got), []byte(token)) == 1 {
				h(w, r, user)
				return
			}
		}
		fail(w, 401, "set a valid access token")
	}
}

func snapshot(w http.ResponseWriter, _ *http.Request, user string) {
	mu.Lock()
	jobs := []*Job{}
	for _, j := range store.Jobs {
		if user == "admin" || j.Owner == user {
			jobs = append(jobs, j)
		}
	}
	b, err := json.Marshal(map[string]any{"name": name, "version": version, "user": user,
		"uptime": int(time.Since(start).Seconds()), "limit": limit(time.Now()),
		"settings": store.Settings, "jobs": jobs})
	mu.Unlock() // never write to the network while locked
	if err != nil {
		fail(w, 500, err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(b)
}

func add(w http.ResponseWriter, r *http.Request, user string) {
	in, ok := read(w, r)
	if !ok {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	store.Jobs = append(store.Jobs, &Job{ID: store.Next, Owner: user, URL: in.URL, Format: in.Format,
		Playlist: in.Playlist, StartAt: in.StartAt, Status: "queued"})
	store.Next++
	save()
	send(w, 201, map[string]bool{"ok": true})
}

func info(w http.ResponseWriter, r *http.Request, _ string) {
	in, ok := read(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, lux, args("-i", in.URL)...).CombinedOutput()
	if err != nil {
		fail(w, 502, string(out)+err.Error())
		return
	}
	send(w, 200, map[string]string{"text": string(out)})
}

// find must be called with mu held.
func find(r *http.Request, user string) int {
	id, _ := strconv.Atoi(r.PathValue("id"))
	return slices.IndexFunc(store.Jobs, func(j *Job) bool {
		return j.ID == id && (user == "admin" || j.Owner == user)
	})
}

func action(w http.ResponseWriter, r *http.Request, user string) {
	mu.Lock()
	defer mu.Unlock()
	i := find(r, user)
	if i < 0 {
		fail(w, 404, "job not found")
		return
	}
	j := store.Jobs[i]
	live := j.Status == "queued" || j.Status == "running"
	switch a := r.PathValue("action"); {
	case (a == "pause" && live) || (a == "cancel" && (live || j.Status == "paused")):
		j.Status = map[string]string{"pause": "paused", "cancel": "canceled"}[a]
		if j.cancel != nil {
			j.cancel()
		}
	case a == "resume" && !live && j.Status != "done":
		j.Status, j.Tries, j.StartAt = "queued", 0, time.Time{}
	case a == "top" && j.Status == "queued":
		store.Jobs = slices.Insert(slices.Delete(store.Jobs, i, i+1), 0, j)
	case a == "remove" && !live && !j.busy:
		store.Jobs = slices.Delete(store.Jobs, i, i+1) // files stay on disk
	default:
		fail(w, 409, "not allowed in this state")
		return
	}
	save()
	send(w, 200, map[string]bool{"ok": true})
}

func settings(w http.ResponseWriter, r *http.Request, user string) {
	if user != "admin" {
		fail(w, 403, "admin only")
		return
	}
	var s Settings
	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<10)).Decode(&s)
	valid := func(t string) bool { _, e := time.Parse("15:04", t); return e == nil && len(t) == 5 }
	if err != nil || s.Max < 0 || s.Max > 64 || s.Retries < 0 || s.Retries > 10 ||
		slices.ContainsFunc(s.Rules, func(x Rule) bool { return !valid(x.From) || !valid(x.To) || x.Max < 0 || x.Max > 64 }) {
		fail(w, 400, "max 0-64, retries 0-10, times as HH:MM")
		return
	}
	mu.Lock()
	defer mu.Unlock()
	store.Settings = s
	save()
	send(w, 200, map[string]bool{"ok": true})
}

func file(w http.ResponseWriter, r *http.Request, user string) {
	mu.Lock()
	i := find(r, user)
	path := ""
	if i >= 0 && slices.Contains(store.Jobs[i].Files, r.PathValue("name")) {
		path = filepath.Join(folder(store.Jobs[i].ID), r.PathValue("name"))
	}
	mu.Unlock()
	if path == "" {
		fail(w, 404, "file not found")
		return
	}
	w.Header().Set("Content-Disposition", "attachment")
	http.ServeFile(w, r, path)
}

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "listen address")
	flag.StringVar(&lux, "lux", "lux", "path to the lux binary")
	flag.StringVar(&dir, "dir", "downloads", "download directory")
	flag.StringVar(&state, "state", "lux-panel.json", "queue and settings file (keep outside -dir)")
	flag.StringVar(&cookie, "cookie", "", "cookie file passed to lux")
	host, _ := os.Hostname()
	flag.StringVar(&name, "name", host, "instance name shown in the UI")
	flag.IntVar(&threads, "threads", 10, "threads per download")
	usersFile := flag.String("users", "", `JSON file of extra users: {"token":"name"}`)
	flag.Parse()

	if *usersFile != "" {
		b, err := os.ReadFile(*usersFile)
		if err == nil {
			err = json.Unmarshal(b, &users)
		}
		if err != nil {
			log.Fatalf("users file: %v", err)
		}
		delete(users, "")
	}
	if t := os.Getenv("LUX_WEB_TOKEN"); t != "" {
		users[t] = "admin"
	}
	h, _, err := net.SplitHostPort(*addr)
	if err != nil {
		log.Fatal(err)
	}
	if len(users) == 0 && h != "127.0.0.1" && h != "localhost" && h != "::1" {
		log.Fatal("set LUX_WEB_TOKEN to listen beyond localhost")
	}
	v, err := exec.Command(lux, "-v").CombinedOutput()
	if err != nil {
		log.Fatalf("cannot run lux: %v", err)
	}
	version = strings.TrimSpace(string(v))
	if b, err := os.ReadFile(state); err == nil {
		if err := json.Unmarshal(b, &store); err != nil {
			log.Fatalf("corrupt state file: %v", err)
		}
	}
	for _, j := range store.Jobs {
		if j.Status == "running" {
			j.Status = "queued" // resume after a restart
		}
	}
	go schedule()

	m := http.NewServeMux()
	m.HandleFunc("GET /api/state", auth(snapshot))
	m.HandleFunc("POST /api/jobs", auth(add))
	m.HandleFunc("POST /api/info", auth(info))
	m.HandleFunc("POST /api/settings", auth(settings))
	m.HandleFunc("POST /api/jobs/{id}/{action}", auth(action))
	m.HandleFunc("GET /files/{id}/{name}", auth(file))
	m.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	m.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(page)
	})
	log.Printf("lux-web %q on http://%s", name, *addr)
	log.Fatal((&http.Server{Addr: *addr, Handler: m, ReadHeaderTimeout: 10 * time.Second}).ListenAndServe())
}
