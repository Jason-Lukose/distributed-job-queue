// Package web serves the status page: a list of jobs, one job with its attempt
// history, and a button that replays a dead job.
//
// The pages are a gRPC client of the API and hold no state. The user's API key
// lives in a session cookie and is forwarded with every call, so the API alone
// decides what a key may see.
package web

import (
	"bytes"
	"context"
	"embed"
	"encoding/base64"
	"html/template"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/Jason-Lukose/distributed-job-queue/gen/jobqueue/v1"
)

const (
	cookieName   = "jobqueue_key"
	callTimeout  = 5 * time.Second
	maxFormBytes = 4 << 10
	maxKeyBytes  = 256
	pageSize     = 50
	errorPreview = 80

	rejected = "That key was not accepted. It may be mistyped, expired, or revoked."
)

//go:embed templates static/style.css
var files embed.FS

var pages = parsePages("signin", "list", "job", "error")

func parsePages(names ...string) map[string]*template.Template {
	funcs := template.FuncMap{
		"status": statusName, "priority": priorityName,
		"when": when, "took": took, "short": short,
	}
	parsed := make(map[string]*template.Template, len(names))
	for _, name := range names {
		parsed[name] = template.Must(template.New("layout.html").Funcs(funcs).
			ParseFS(files, "templates/layout.html", "templates/"+name+".html"))
	}
	return parsed
}

// view is what every template receives; each page uses the fields it needs.
type view struct {
	Title    string
	SignedIn bool
	// Message reports what went wrong, Notice what went right.
	Message string
	Notice  string

	// The list page.
	Filters []filter
	Jobs    []*pb.Job
	First   string // link back to the first page, set on later pages
	Next    string // link to the next page, if there is one

	// The job page and the error page.
	Job      *pb.Job
	Attempts []*pb.JobAttempt
	Back     string // where an error page can send the user besides the list
}

type filter struct {
	Name, URL string
	Current   bool
}

type server struct {
	client pb.JobQueueServiceClient
	log    *slog.Logger
}

// New returns the status page, which reads and replays jobs through client.
func New(client pb.JobQueueServiceClient, log *slog.Logger) http.Handler {
	s := &server{client: client, log: log}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", s.signedIn(s.list))
	mux.HandleFunc("GET /jobs/{id}", s.signedIn(s.job))
	mux.HandleFunc("POST /jobs/{id}/replay", s.signedIn(s.replay))
	mux.HandleFunc("GET /login", s.signInForm)
	mux.HandleFunc("POST /login", s.signIn)
	mux.HandleFunc("POST /logout", s.signOut)
	mux.HandleFunc("GET /style.css", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFileFS(w, r, files, "static/style.css")
	})
	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		s.fail(w, r, http.StatusNotFound, "There is no page at this address.", "")
	})

	// Refuses state-changing requests that another site made the browser send.
	protect := http.NewCrossOriginProtection()
	protect.SetDenyHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.fail(w, r, http.StatusForbidden, "The request came from another site, so it was refused.", "")
	}))
	return secure(protect.Handler(mux))
}

// secure sets the headers every response needs. The policy allows our own
// stylesheet and forms and nothing else, so no script can run.
func secure(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy",
			"default-src 'none'; style-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		if r.URL.Path != "/style.css" {
			h.Set("Cache-Control", "no-store")
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxFormBytes)
		next.ServeHTTP(w, r)
	})
}

// signedIn sends visitors without a key to the sign-in form.
func (s *server) signedIn(next func(http.ResponseWriter, *http.Request, string)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		key, ok := keyFrom(r)
		if !ok {
			http.Redirect(w, r, "/login", http.StatusSeeOther)
			return
		}
		// gRPC cannot carry anything else.
		if !utf8.ValidString(r.URL.Path) || !utf8.ValidString(r.URL.Query().Get("page_token")) {
			s.fail(w, r, http.StatusBadRequest, "The address is not valid.", "")
			return
		}
		next(w, r, key)
	}
}

// call returns a context that carries the key and limits the call's time.
func call(r *http.Request, key string) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(r.Context(), callTimeout)
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+key), cancel
}

func (s *server) signInForm(w http.ResponseWriter, r *http.Request) {
	v := view{Title: "Sign in"}
	if r.URL.Query().Has("signedout") {
		v.Notice = "You have signed out."
	}
	s.render(w, http.StatusOK, "signin", v)
}

func (s *server) signIn(w http.ResponseWriter, r *http.Request) {
	refuse := func(code int, message string) {
		s.render(w, code, "signin", view{Title: "Sign in", Message: message})
	}
	if err := r.ParseForm(); err != nil {
		refuse(http.StatusBadRequest, "The form could not be read. Paste only the API key.")
		return
	}
	key := strings.TrimSpace(r.PostForm.Get("key"))
	if !validKey(key) {
		refuse(http.StatusUnauthorized, rejected)
		return
	}
	ctx, cancel := call(r, key)
	defer cancel()
	// The cheapest call that needs a valid key.
	if _, err := s.client.ListJobs(ctx, &pb.ListJobsRequest{PageSize: 1}); err != nil {
		code, message := s.explain(r, err)
		if code == http.StatusUnauthorized {
			message = rejected
		}
		refuse(code, message)
		return
	}
	http.SetCookie(w, sessionCookie(r, base64.RawURLEncoding.EncodeToString([]byte(key)), 0))
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func (s *server) signOut(w http.ResponseWriter, r *http.Request) {
	clearCookie(w, r)
	http.Redirect(w, r, "/login?signedout=1", http.StatusSeeOther)
}

// sessionCookie has no expiry, so the browser drops it when it closes. It is
// marked Secure only over TLS: the page is otherwise served on 127.0.0.1.
func sessionCookie(r *http.Request, value string, maxAge int) *http.Cookie {
	return &http.Cookie{ //nolint:gosec // Secure depends on how the page is served.
		Name: cookieName, Value: value, Path: "/", MaxAge: maxAge,
		HttpOnly: true, SameSite: http.SameSiteStrictMode, Secure: r.TLS != nil,
	}
}

func clearCookie(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, sessionCookie(r, "", -1))
}

func keyFrom(r *http.Request) (string, bool) {
	c, err := r.Cookie(cookieName)
	if err != nil {
		return "", false
	}
	key, err := base64.RawURLEncoding.DecodeString(c.Value)
	if err != nil || !validKey(string(key)) {
		return "", false
	}
	return string(key), true
}

// validKey reports whether key can travel in a gRPC header: printable ASCII
// without spaces.
func validKey(key string) bool {
	return key != "" && len(key) <= maxKeyBytes &&
		strings.IndexFunc(key, func(c rune) bool { return c <= ' ' || c > '~' }) < 0
}

func (s *server) list(w http.ResponseWriter, r *http.Request, key string) {
	want, token := r.URL.Query().Get("status"), r.URL.Query().Get("page_token")
	v := view{Title: "Jobs", SignedIn: true, Filters: filters(want)}

	code := pb.JobStatus_JOB_STATUS_UNSPECIFIED
	if want != "" {
		code = pb.JobStatus(pb.JobStatus_value["JOB_STATUS_"+strings.ToUpper(want)])
		if code == pb.JobStatus_JOB_STATUS_UNSPECIFIED {
			s.fail(w, r, http.StatusBadRequest, "There is no such status.", "")
			return
		}
	}
	ctx, cancel := call(r, key)
	defer cancel()
	resp, err := s.client.ListJobs(ctx, &pb.ListJobsRequest{Status: code, PageSize: pageSize, PageToken: token})
	if err != nil {
		s.rpcError(w, r, err, "")
		return
	}
	v.Jobs = resp.GetJobs()
	if token != "" {
		v.First = listURL(want, "")
	}
	if next := resp.GetNextPageToken(); next != "" {
		v.Next = listURL(want, next)
	}
	s.render(w, http.StatusOK, "list", v)
}

func filters(current string) []filter {
	names := []string{"", "queued", "running", "succeeded", "dead", "cancelled"}
	out := make([]filter, len(names))
	for i, name := range names {
		label := name
		if name == "" {
			label = "all"
		}
		out[i] = filter{Name: label, URL: listURL(name, ""), Current: name == current}
	}
	return out
}

func listURL(statusFilter, token string) string {
	q := url.Values{}
	if statusFilter != "" {
		q.Set("status", statusFilter)
	}
	if token != "" {
		q.Set("page_token", token)
	}
	if len(q) == 0 {
		return "/"
	}
	return "/?" + q.Encode()
}

func (s *server) job(w http.ResponseWriter, r *http.Request, key string) {
	ctx, cancel := call(r, key)
	defer cancel()
	resp, err := s.client.GetJob(ctx, &pb.GetJobRequest{JobId: r.PathValue("id")})
	if err != nil {
		s.rpcError(w, r, err, "")
		return
	}
	v := view{Title: "Job " + resp.GetJob().GetId(), SignedIn: true, Job: resp.GetJob(), Attempts: resp.GetAttempts()}
	if r.URL.Query().Has("replayed") {
		v.Notice = "Replay accepted: the job was queued again with a fresh attempt budget."
	}
	s.render(w, http.StatusOK, "job", v)
}

// replay queues a dead job again, then redirects so that reloading the page
// cannot send the request a second time.
func (s *server) replay(w http.ResponseWriter, r *http.Request, key string) {
	id := r.PathValue("id")
	back := "/jobs/" + url.PathEscape(id)
	ctx, cancel := call(r, key)
	defer cancel()
	if _, err := s.client.RetryJob(ctx, &pb.RetryJobRequest{JobId: id}); err != nil {
		s.rpcError(w, r, err, back)
		return
	}
	http.Redirect(w, r, back+"?replayed=1", http.StatusSeeOther)
}

// rpcError shows a failed call as a page, or as the sign-in form if the key is
// no longer accepted.
func (s *server) rpcError(w http.ResponseWriter, r *http.Request, err error, back string) {
	code, message := s.explain(r, err)
	if code == http.StatusUnauthorized {
		clearCookie(w, r)
		s.render(w, code, "signin", view{
			Title:   "Sign in",
			Message: "Your key is no longer accepted: it may have expired or been revoked. Sign in again.",
		})
		return
	}
	s.fail(w, r, code, message, back)
}

// explain turns a gRPC error into an HTTP status and a message for the user.
func (s *server) explain(r *http.Request, err error) (int, string) {
	st := status.Convert(err)
	switch st.Code() {
	case codes.Unauthenticated:
		return http.StatusUnauthorized, rejected
	case codes.PermissionDenied:
		return http.StatusForbidden, "This key is not allowed to do that."
	case codes.NotFound:
		return http.StatusNotFound, "No such job. It may belong to another tenant."
	case codes.InvalidArgument:
		return http.StatusBadRequest, "The request was not valid: " + st.Message()
	case codes.FailedPrecondition:
		return http.StatusConflict, "The job has changed, so this is no longer possible: " + st.Message()
	case codes.ResourceExhausted:
		return http.StatusTooManyRequests, "The queue is busy. Try again in a moment."
	}
	s.log.Error("api call failed", "method", r.Method, "path", r.URL.Path, "code", st.Code(), "error", st.Message())
	if st.Code() == codes.Unavailable || st.Code() == codes.DeadlineExceeded {
		return http.StatusServiceUnavailable, "The queue's API did not answer. Try again in a moment."
	}
	return http.StatusInternalServerError, "Something went wrong. The server log has the details."
}

func (s *server) fail(w http.ResponseWriter, r *http.Request, code int, message, back string) {
	_, signedIn := keyFrom(r)
	s.render(w, code, "error", view{Title: http.StatusText(code), SignedIn: signedIn, Message: message, Back: back})
}

// render builds the whole page before sending it, so that a template error
// cannot leave half a page behind a success status.
func (s *server) render(w http.ResponseWriter, code int, page string, v view) {
	var buf bytes.Buffer
	if err := pages[page].Execute(&buf, v); err != nil {
		s.log.Error("render page", "page", page, "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(code)
	_, _ = w.Write(buf.Bytes()) // Fails only if the browser has gone away.
}

func statusName(s pb.JobStatus) string {
	return strings.ToLower(strings.TrimPrefix(s.String(), "JOB_STATUS_"))
}

func priorityName(p pb.JobPriority) string {
	if p == pb.JobPriority_JOB_PRIORITY_UNSPECIFIED {
		p = pb.JobPriority_JOB_PRIORITY_NORMAL
	}
	return strings.ToLower(strings.TrimPrefix(p.String(), "JOB_PRIORITY_"))
}

func when(t *timestamppb.Timestamp) string {
	if t == nil {
		return "-"
	}
	return t.AsTime().UTC().Format("2006-01-02 15:04:05 UTC")
}

func took(a *pb.JobAttempt) string {
	if a.GetStartedAt() == nil || a.GetFinishedAt() == nil {
		return "-"
	}
	return a.GetFinishedAt().AsTime().Sub(a.GetStartedAt().AsTime()).Round(time.Millisecond).String()
}

// short returns the start of an error on one line, for the list.
func short(text string) string {
	r := []rune(strings.Join(strings.Fields(text), " "))
	if len(r) <= errorPreview {
		return string(r)
	}
	return string(slices.Concat(r[:errorPreview], []rune("...")))
}
