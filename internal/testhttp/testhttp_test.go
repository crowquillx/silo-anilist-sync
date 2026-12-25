package testhttp

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestServerAnswersOnSimulatedTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(10 * time.Second)
			body, _ := io.ReadAll(r.Body)
			w.Header().Set("X-Path", r.RequestURI)
			w.WriteHeader(http.StatusTeapot)
			_, _ = w.Write(append(body, r.Host...))
		}))
		start := time.Now()
		response, err := http.Post(server.URL+"/a?b=c", "text/plain", strings.NewReader("hello "))
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(response.Body)
		if response.StatusCode != http.StatusTeapot || response.Header.Get("X-Path") != "/a?b=c" || "http://"+string(body) != strings.Replace(server.URL, "//", "//hello ", 1) || time.Since(start) != 10*time.Second {
			t.Fatalf("response = %v %q after %v", response, body, time.Since(start))
		}
		if _, err := (&http.Client{Timeout: time.Second}).Get(server.URL); err == nil || time.Since(start) != 11*time.Second {
			t.Fatalf("err = %v after %v, want the client's timeout", err, time.Since(start))
		}
		server.Close()
		if _, err := server.Client().Get(server.URL); err == nil {
			t.Fatal("a closed server answered")
		}
	})
}
