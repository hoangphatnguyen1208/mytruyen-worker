package main

import (
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	resty "github.com/go-resty/resty/v2"
)

const loginPath = "/auth/login"

// A rejection right after a login means the account lacks the permission, not that the token expired.
var minLoginAge = time.Minute

// keepLoggedIn signs in and sends the token with every request. When the API rejects an expired
// token, it signs in again and repeats that request once. MyTruyen answers 403 for expired tokens.
func keepLoggedIn(client *resty.Client, login func(*resty.Client) (string, error)) error {
	token, err := login(client)
	if err != nil {
		return err
	}
	loggedInAt := time.Now()
	var mu sync.Mutex

	client.OnBeforeRequest(func(_ *resty.Client, r *resty.Request) error {
		if !isLogin(r) {
			mu.Lock()
			defer mu.Unlock()
			r.SetAuthToken(token)
		}
		return nil
	})
	client.SetRetryCount(1).SetRetryWaitTime(time.Millisecond).SetRetryMaxWaitTime(time.Millisecond)
	// With a condition set, resty repeats nothing else: not timeouts, network errors or 5xx.
	client.AddRetryCondition(func(r *resty.Response, err error) bool {
		if err != nil || r == nil || isLogin(r.Request) || r.Request.Attempt > 1 {
			return false
		}
		if r.StatusCode() != http.StatusUnauthorized && r.StatusCode() != http.StatusForbidden {
			return false
		}
		mu.Lock()
		defer mu.Unlock()
		if r.Request.Token != token {
			return true // another worker has already signed in again
		}
		if time.Since(loggedInAt) < minLoginAge {
			return false
		}
		renewed, err := login(client)
		if err != nil {
			log.Printf("Failed to renew the token for %s: %v", client.BaseURL, err)
			return false
		}
		token, loggedInAt = renewed, time.Now()
		log.Printf("Renewed the token for %s", client.BaseURL)
		return true
	})
	return nil
}

func isLogin(r *resty.Request) bool {
	return strings.HasSuffix(r.URL, loginPath)
}
