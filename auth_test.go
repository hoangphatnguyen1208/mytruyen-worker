package main

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	resty "github.com/go-resty/resty/v2"
)

// api accepts only the newest token, the way MyTruyen does once the previous one expires.
type api struct {
	*httptest.Server
	logins, calls atomic.Int32
	valid         atomic.Value
	rejectWith    int
	loginDown     atomic.Bool
}

func newAPI(t *testing.T, rejectWith int) *api {
	a := &api{rejectWith: rejectWith}
	a.valid.Store("")
	a.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/v1/auth/login" {
			if a.loginDown.Load() {
				w.WriteHeader(502)
				return
			}
			token := fmt.Sprintf("token-%d", a.logins.Add(1))
			a.valid.Store("Bearer " + token)
			fmt.Fprintf(w, `{"data":{"access_token":%q}}`, token)
			return
		}
		a.calls.Add(1)
		if r.Header.Get("Authorization") != a.valid.Load() {
			w.WriteHeader(a.rejectWith)
			return
		}
		body, _ := io.ReadAll(r.Body)
		fmt.Fprintf(w, `{"echo":%q}`, body)
	}))
	t.Cleanup(a.Close)
	return a
}

func (a *api) client(t *testing.T, loginAge time.Duration) *resty.Client {
	minLoginAge = loginAge
	t.Cleanup(func() { minLoginAge = time.Minute })
	client := resty.New().SetBaseURL(a.URL + "/api/v1/")
	if err := keepLoggedIn(client, getMyTruyenAuthToken); err != nil {
		t.Fatal(err)
	}
	return client
}

func (a *api) expire() { a.valid.Store("expired") }

func TestExpiredTokenIsRenewedAndRequestRepeated(t *testing.T) {
	for _, status := range []int{401, 403} {
		a := newAPI(t, status)
		client := a.client(t, 0)
		a.expire()
		var result struct{ Echo string }
		r, err := client.R().SetBody(map[string]int{"id": 7}).SetResult(&result).Post("rabbitmq/book")
		if err != nil || r.StatusCode() != 200 || result.Echo != `{"id":7}` {
			t.Fatalf("status %d: got %v %v %q", status, r.StatusCode(), err, result.Echo)
		}
		if a.logins.Load() != 2 || a.calls.Load() != 2 {
			t.Fatalf("logins=%d calls=%d", a.logins.Load(), a.calls.Load())
		}
	}
}

func TestWorkersShareOneRenewal(t *testing.T) {
	a := newAPI(t, 403)
	client := a.client(t, 0)
	a.expire()
	var wg sync.WaitGroup
	var failed atomic.Int32
	for range 20 {
		wg.Go(func() {
			if r, err := client.R().Get("books"); err != nil || r.StatusCode() != 200 {
				failed.Add(1)
			}
		})
	}
	wg.Wait()
	if failed.Load() != 0 || a.logins.Load() != 2 {
		t.Fatalf("failed=%d logins=%d", failed.Load(), a.logins.Load())
	}
}

func TestMissingPermissionDoesNotLoginAgainEveryTime(t *testing.T) {
	a := newAPI(t, 403)
	client := a.client(t, time.Minute)
	a.expire()
	for range 5 {
		if r, _ := client.R().Get("books"); r.StatusCode() != 403 {
			t.Fatalf("status %d", r.StatusCode())
		}
	}
	if a.logins.Load() != 1 || a.calls.Load() != 5 {
		t.Fatalf("logins=%d calls=%d", a.logins.Load(), a.calls.Load())
	}
}

func TestFailedRenewalRecoversLater(t *testing.T) {
	a := newAPI(t, 403)
	client := a.client(t, 0)
	a.expire()
	a.loginDown.Store(true)
	if r, _ := client.R().Get("books"); r.StatusCode() != 403 {
		t.Fatalf("status %d", r.StatusCode())
	}
	a.loginDown.Store(false)
	if r, _ := client.R().Get("books"); r.StatusCode() != 200 {
		t.Fatalf("status %d", r.StatusCode())
	}
}

func TestOtherFailuresAreNotRepeated(t *testing.T) {
	for _, status := range []int{400, 404, 409, 422, 500, 503} {
		a := newAPI(t, status)
		client := a.client(t, 0)
		a.expire()
		if r, _ := client.R().SetBody("x").Post("chapters"); r.StatusCode() != status || a.calls.Load() != 1 {
			t.Fatalf("status %d: got %d after %d calls", status, r.StatusCode(), a.calls.Load())
		}
	}
	a := newAPI(t, 403)
	client := a.client(t, 0)
	a.Close()
	if _, err := client.R().Post("chapters"); err == nil {
		t.Fatal("expected a network error")
	}
}
