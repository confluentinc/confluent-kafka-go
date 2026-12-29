/**
 * Copyright 2026 Confluent Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package internal

import (
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/rest"
)

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, time.October, 21, 7, 28, 0, 0, time.UTC)
	for _, tt := range []struct {
		name  string
		value string
		want  time.Duration
	}{
		{"seconds", "5", 5 * time.Second},
		{"zero seconds", "0", 0},
		{"leading zeros", "007", 7 * time.Second},
		{"more leading zeros than an int64 has digits", "0000000000000000000000005", 5 * time.Second},
		{"surrounding whitespace", " 5 ", 5 * time.Second},
		{"surrounding tabs", "\t5\t", 5 * time.Second},
		{"largest whole seconds", "9223372036", 9223372036 * time.Second},
		{"too many seconds for a Duration", "9223372037", maxDuration},
		{"too many seconds for an int64", "99999999999999999999999", maxDuration},
		{"IMF-fixdate", "Wed, 21 Oct 2026 07:28:10 GMT", 10 * time.Second},
		{"obsolete RFC 850 date", "Wednesday, 21-Oct-26 07:28:10 GMT", 10 * time.Second},
		{"obsolete asctime date", "Wed Oct 21 07:28:10 2026", 10 * time.Second},
		{"date now", "Wed, 21 Oct 2026 07:28:00 GMT", 0},
		{"date in the past", "Wed, 21 Oct 2026 07:27:00 GMT", 0},
		{"date beyond a Duration", "Fri, 31 Dec 9999 23:59:59 GMT", maxDuration},
		// Unlike the Java client, the weekday is not checked against the date
		{"weekday contradicting the date", "Mon, 21 Oct 2026 07:28:10 GMT", 10 * time.Second},
		{"missing", "", 0},
		{"blank", "   ", 0},
		{"negative", "-5", 0},
		{"signed", "+5", 0},
		{"fraction", "1.5", 0},
		{"unit", "5s", 0},
		{"two values", "5, 10", 0},
		{"non-ASCII digits", "٥", 0},
		{"garbage", "soon", 0},
		{"invalid date", "Wed, 32 Oct 2026 07:28:10 GMT", 0},
		{"invalid time", "Wed, 21 Oct 2026 25:28:10 GMT", 0},
		{"ISO 8601", "2026-10-21T07:28:10Z", 0},
		{"offset instead of GMT", "Wed, 21 Oct 2026 07:28:10 +0000", 0},
		// HTTP-date is case-sensitive (RFC 9110 section 5.6.7); the Java client
		// is more lenient here
		{"lowercase date", "wed, 21 oct 2026 07:28:10 gmt", 0},
		// IMF-fixdate has a two-digit day
		{"one-digit day", "Thu, 1 Oct 2026 07:28:10 GMT", 0},
		// Malformed seconds
		{"inner space", "5 0", 0},
		{"quoted", `"5"`, 0},
		{"exponent", "1e3", 0},
		{"hexadecimal", "0x5", 0},
		{"negative zero", "-0", 0},
		{"trailing semicolon", "5;", 0},
		{"comment", "120 (two minutes)", 0},
		{"NUL byte", "5\x00", 0},
		{"lone sign", "  -  ", 0},
		{"10,000 nines", strings.Repeat("9", 10000), maxDuration},
		{"10,000 leading zeros", strings.Repeat("0", 10000) + "5", 5 * time.Second},
		// Only spaces and tabs surround a header value
		{"non-breaking spaces", "\u00a05\u00a0", 0},
		{"line breaks", "\r\n5\r\n", 0},
		// Malformed dates
		{"trailing text", "Wed, 21 Oct 2026 07:28:10 GMT junk", 0},
		{"no seconds", "Wed, 21 Oct 2026 07:28 GMT", 0},
		{"two-digit year in IMF-fixdate", "Wed, 21 Oct 26 07:28:10 GMT", 0},
		{"asctime with a zone", "Wed Oct 21 07:28:10 2026 GMT", 0},
		{"two dates", "Wed, 21 Oct 2026 07:28:10 GMT, Wed, 21 Oct 2026 07:28:20 GMT", 0},
		{"before 1970", "Wed, 21 Oct 1969 07:28:10 GMT", 0},
		{"RFC 850 year 70 is 1970", "Wednesday, 21-Oct-70 07:28:10 GMT", 0},
		// HTTP dates are GMT; RFC 850 would otherwise read a zone by local rules
		{"RFC 850 with a local zone", "Wednesday, 21-Oct-26 07:28:10 PST", 0},
		{"RFC 850 with an unknown zone", "Wednesday, 21-Oct-26 07:28:10 XYZ", 0},
		{"RFC 850 with a GMT offset", "Wednesday, 21-Oct-26 07:28:10 GMT+3", 0},
		{"RFC 850 with a GMT offset, as local time", "Wednesday, 21-Oct-26 10:28:10 GMT+3", 0},
		{"asctime with an offset", "Wed Oct 21 07:28:10 2026 +0300", 0},
		// time.Parse accepts fractional seconds; the meaning is clear, so kept
		{"fractional seconds", "Wed, 21 Oct 2026 07:28:10.5 GMT", 10500 * time.Millisecond},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := parseRetryAfter(tt.value, now); got != tt.want {
				t.Errorf("parseRetryAfter(%q) = %v, want %v", tt.value, got, tt.want)
			}
		})
	}
}

// Sets the global time.Local, so it must not run in parallel.
func TestParseRetryAfterIgnoresLocalTimeZone(t *testing.T) {
	saved := time.Local
	defer func() { time.Local = saved }()
	// July and late October: GMT is not London's current zone
	for _, now := range []time.Time{
		time.Date(2026, time.July, 21, 7, 28, 0, 0, time.UTC),
		time.Date(2026, time.October, 21, 7, 28, 0, 0, time.UTC),
	} {
		for _, zone := range []string{"Europe/London", "America/Los_Angeles", "Asia/Kolkata", "UTC"} {
			loc, err := time.LoadLocation(zone)
			if err != nil {
				t.Logf("skipping %s: %v", zone, err)
				continue
			}
			time.Local = loc
			in10s := now.Add(10 * time.Second)
			for _, value := range []string{
				in10s.Format(http.TimeFormat),
				in10s.Format("Monday, 02-Jan-06 15:04:05 GMT"),
				in10s.Format(time.ANSIC),
			} {
				if got := parseRetryAfter(value, now); got != 10*time.Second {
					t.Errorf("%s, %q: got %v, want 10s", zone, value, got)
				}
			}
			if got := parseRetryAfter(in10s.Format("Monday, 02-Jan-06 15:04:05")+" PST", now); got != 0 {
				t.Errorf("%s, PST date: got %v, want 0", zone, got)
			}
		}
	}
}

func TestRetryAfterFrom(t *testing.T) {
	if got := retryAfterFrom(nil); got != 0 {
		t.Errorf("nil header: got %v, want 0", got)
	}
	if got := retryAfterFrom(http.Header{}); got != 0 {
		t.Errorf("no Retry-After: got %v, want 0", got)
	}
	header := http.Header{}
	header.Set("retry-after", "3") // canonicalized, as for an HTTP/2 response
	header.Add(retryAfterHeader, "9")
	if got := retryAfterFrom(header); got != 3*time.Second {
		t.Errorf("first of two values: got %v, want 3s", got)
	}
	header = http.Header{}
	header.Set(retryAfterHeader, time.Now().Add(time.Hour).UTC().Format(http.TimeFormat))
	if got := retryAfterFrom(header); got < 59*time.Minute || got > time.Hour {
		t.Errorf("HTTP date an hour ahead: got %v", got)
	}
}

// delays samples retryDelay often enough to see the whole jitter range.
func delays(retriesAttempted, ceilingRetries, retriesMaxWaitMs, retriesWaitMs int, retryAfter time.Duration) (lo, hi time.Duration) {
	lo, hi = maxDuration, -1
	for n := 0; n < 2000; n++ {
		d := retryDelay(retriesAttempted, ceilingRetries, retriesMaxWaitMs, retriesWaitMs, retryAfter)
		lo, hi = min(lo, d), max(hi, d)
	}
	return lo, hi
}

func TestRetryDelay(t *testing.T) {
	const waitMs, maxWaitMs, ceiling = 1000, 20000, 4 // the defaults
	for _, tt := range []struct {
		name       string
		attempt    int
		maxWaitMs  int
		retryAfter time.Duration
		lo, hi     time.Duration
	}{
		// No usable Retry-After: the usual backoff, unchanged
		{"no hint, first retry", 0, maxWaitMs, 0, 0, time.Second},
		{"no hint, third retry", 2, maxWaitMs, 0, 0, 4 * time.Second},
		{"no hint, past the ceiling", 5, maxWaitMs, 0, 20 * time.Second, 20 * time.Second},
		{"under a millisecond is no hint", 5, maxWaitMs, 999 * time.Microsecond, 20 * time.Second, 20 * time.Second},
		// Retry-After below the maximum: at least the hint, plus up to 10%
		{"hint", 0, maxWaitMs, 5 * time.Second, 5 * time.Second, 5500 * time.Millisecond},
		{"hint ignores the attempt", 5, maxWaitMs, 5 * time.Second, 5 * time.Second, 5500 * time.Millisecond},
		{"one millisecond", 0, maxWaitMs, time.Millisecond, time.Millisecond, time.Millisecond},
		{"sub-millisecond part dropped", 0, maxWaitMs, 1500 * time.Microsecond, time.Millisecond, time.Millisecond},
		{"jitter bounded by headroom", 0, maxWaitMs, 19500 * time.Millisecond, 19500 * time.Millisecond, 20 * time.Second},
		// Retry-After at or beyond the maximum: within 10% below it
		{"hint at the maximum", 0, maxWaitMs, 20 * time.Second, 18 * time.Second, 20 * time.Second},
		{"hint beyond the maximum", 0, maxWaitMs, time.Hour, 18 * time.Second, 20 * time.Second},
		{"longest hint", 0, maxWaitMs, maxDuration, 18 * time.Second, 20 * time.Second},
		{"maximum too small to jitter", 0, 5, time.Second, 5 * time.Millisecond, 5 * time.Millisecond},
		{"zero maximum", 0, 0, time.Second, 0, 0},
		{"negative maximum", 0, -20000, time.Second, 0, 0},
		// retriesMaxWaitMs is an int, so it can exceed the longest Duration
		{"maximum just beyond a Duration", 0, 1 << 44, 5 * time.Second, 5 * time.Second, 5500 * time.Millisecond},
		{"largest maximum", 0, math.MaxInt64, 5 * time.Second, 5 * time.Second, 5500 * time.Millisecond},
		{"longest hint, largest maximum", 0, math.MaxInt64, maxDuration, maxDuration / time.Millisecond * time.Millisecond, maxDuration},
	} {
		t.Run(tt.name, func(t *testing.T) {
			lo, hi := delays(tt.attempt, ceiling, tt.maxWaitMs, waitMs, tt.retryAfter)
			if lo < tt.lo || hi > tt.hi {
				t.Errorf("delays ranged over [%v, %v], want within [%v, %v]", lo, hi, tt.lo, tt.hi)
			}
		})
	}

	// The jitter is spread out, not a single value
	if lo, hi := delays(0, ceiling, maxWaitMs, waitMs, 5*time.Second); hi-lo < 250*time.Millisecond {
		t.Errorf("hint jitter ranged over only [%v, %v]", lo, hi)
	}
	for _, retryAfter := range []time.Duration{20 * time.Second, time.Hour} {
		if lo, hi := delays(0, ceiling, maxWaitMs, waitMs, retryAfter); hi-lo < time.Second {
			t.Errorf("capped jitter for %v ranged over only [%v, %v]", retryAfter, lo, hi)
		}
	}
}

func TestRetryDelayJustBelowTheMaximumStaysSpreadOut(t *testing.T) {
	// The jitter is bounded by the 500 ms left below the maximum before
	// sampling. Sampling up to 10% and then clamping would put about 74% of
	// these retries at exactly the maximum.
	atMaximum := 0
	for n := 0; n < 10000; n++ {
		d := retryDelay(0, 4, 20000, 1000, 19500*time.Millisecond)
		if d < 19500*time.Millisecond || d > 20*time.Second {
			t.Fatalf("delay %v outside [19.5s, 20s]", d)
		}
		if d == 20*time.Second {
			atMaximum++
		}
	}
	if atMaximum >= 100 {
		t.Errorf("%d of 10000 delays were exactly the maximum", atMaximum)
	}
}

// scriptedResponse is one response of a scriptedServer.
type scriptedResponse struct {
	status     int
	retryAfter string // the Retry-After header, or none if empty
	body       string
}

// scriptedServer answers with its responses in order, repeating the last, and
// records when each request arrived.
type scriptedServer struct {
	*httptest.Server
	mu        sync.Mutex
	responses []scriptedResponse
	arrivals  []time.Time
}

func newScriptedServer(t *testing.T, responses ...scriptedResponse) *scriptedServer {
	s := &scriptedServer{responses: responses}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.arrivals = append(s.arrivals, time.Now())
		response := s.responses[min(len(s.arrivals), len(s.responses))-1]
		s.mu.Unlock()
		if response.retryAfter != "" {
			w.Header().Set(retryAfterHeader, response.retryAfter)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(response.status)
		w.Write([]byte(response.body))
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *scriptedServer) requests() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]time.Time(nil), s.arrivals...)
}

func errorBody(status int) string {
	return fmt.Sprintf(`{"error_code": %d, "message": "error %d"}`, status*100+1, status)
}

func ok() scriptedResponse {
	return scriptedResponse{status: http.StatusOK, body: `{"id":1}`}
}

// newTestRestService returns a RestService for urls whose own backoff is a few
// milliseconds at most, so that any longer wait comes from Retry-After.
func newTestRestService(t *testing.T, maxRetries, retriesMaxWaitMs int, urls string) *RestService {
	rs, err := NewRestService(&ClientConfig{
		SchemaRegistryURL: urls,
		MaxRetries:        maxRetries,
		RetriesWaitMs:     1,
		RetriesMaxWaitMs:  retriesMaxWaitMs,
	})
	if err != nil {
		t.Fatalf("Failed to create RestService: %v", err)
	}
	return rs
}

func getSubjects(rs *RestService) error {
	var response interface{}
	return rs.HandleRequest(NewRequest("GET", "/subjects", nil), &response)
}

// assertGap checks the time between two consecutive requests.
func assertGap(t *testing.T, requests []time.Time, i int, lo, hi time.Duration) {
	t.Helper()
	if len(requests) <= i+1 {
		t.Fatalf("Expected more than %d requests, got %d", i+1, len(requests))
	}
	if gap := requests[i+1].Sub(requests[i]); gap < lo || gap > hi {
		t.Errorf("Gap before request %d was %v, want within [%v, %v]", i+2, gap, lo, hi)
	}
}

// Leeway for scheduling and HTTP round trips on a slow machine
const slack = time.Second

func TestHandleRequest_RetryAfterEveryRetriableStatus(t *testing.T) {
	for _, status := range []int{408, 429, 500, 502, 503, 504} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			t.Parallel()
			server := newScriptedServer(t,
				scriptedResponse{status: status, retryAfter: "1", body: errorBody(status)}, ok())
			rs := newTestRestService(t, 3, 20000, server.URL)
			if err := getSubjects(rs); err != nil {
				t.Fatalf("Expected success after retrying, got %v", err)
			}
			requests := server.requests()
			if len(requests) != 2 {
				t.Fatalf("Expected 2 requests, got %d", len(requests))
			}
			assertGap(t, requests, 0, time.Second, 1100*time.Millisecond+slack)
		})
	}
}

func TestHandleRequest_RetryAfterHTTPDate(t *testing.T) {
	t.Parallel()
	// HTTP dates have whole seconds, so this asks for between 1 and 2 seconds
	date := time.Now().Add(2 * time.Second).UTC().Format(http.TimeFormat)
	server := newScriptedServer(t,
		scriptedResponse{status: 503, retryAfter: date, body: errorBody(503)}, ok())
	rs := newTestRestService(t, 3, 20000, server.URL)
	if err := getSubjects(rs); err != nil {
		t.Fatalf("Expected success after retrying, got %v", err)
	}
	assertGap(t, server.requests(), 0, time.Second, 2200*time.Millisecond+slack)
}

func TestHandleRequest_RetryAfterCappedByRetriesMaxWaitMs(t *testing.T) {
	t.Parallel()
	server := newScriptedServer(t,
		scriptedResponse{status: 429, retryAfter: "10", body: errorBody(429)}, ok())
	rs := newTestRestService(t, 3, 200, server.URL)
	if err := getSubjects(rs); err != nil {
		t.Fatalf("Expected success after retrying, got %v", err)
	}
	assertGap(t, server.requests(), 0, 180*time.Millisecond, 200*time.Millisecond+slack)
}

func TestHandleRequest_WithoutUsableRetryAfterTheUsualBackoffApplies(t *testing.T) {
	for _, retryAfter := range []string{"", "0", "-5", "soon", "Wed, 21 Oct 2015 07:28:00 GMT"} {
		t.Run(fmt.Sprintf("%q", retryAfter), func(t *testing.T) {
			t.Parallel()
			server := newScriptedServer(t,
				scriptedResponse{status: 503, retryAfter: retryAfter, body: errorBody(503)}, ok())
			// A backoff of at most 1 ms, far below any Retry-After wait
			rs := newTestRestService(t, 3, 2, server.URL)
			if err := getSubjects(rs); err != nil {
				t.Fatalf("Expected success after retrying, got %v", err)
			}
			assertGap(t, server.requests(), 0, 0, slack)
		})
	}
}

func TestHandleRequest_RetryAfterDoesNotChangeTheNumberOfAttempts(t *testing.T) {
	t.Parallel()
	server := newScriptedServer(t,
		scriptedResponse{status: 503, retryAfter: "1", body: errorBody(503)},
		scriptedResponse{status: 503, retryAfter: "1", body: errorBody(503)},
		scriptedResponse{status: 429, retryAfter: "7", body: errorBody(429)})
	rs := newTestRestService(t, 2, 20000, server.URL)
	start := time.Now()
	err := getSubjects(rs)
	elapsed := time.Since(start)

	var restErr *rest.Error
	if !errors.As(err, &restErr) {
		t.Fatalf("Expected a *rest.Error, got %v", err)
	}
	// The error is from the last response, carrying its Retry-After
	if restErr.Status != 429 || restErr.Code != 42901 || restErr.RetryAfter != 7*time.Second {
		t.Errorf("Expected the last response's status, code and Retry-After, got %+v", restErr)
	}
	requests := server.requests()
	if len(requests) != 3 {
		t.Fatalf("Expected 3 attempts (maxRetries+1), got %d", len(requests))
	}
	assertGap(t, requests, 0, time.Second, 1100*time.Millisecond+slack)
	assertGap(t, requests, 1, time.Second, 1100*time.Millisecond+slack)
	// No wait follows the last attempt, whatever it asks for
	if elapsed > 2200*time.Millisecond+slack {
		t.Errorf("Expected no wait after the last attempt, took %v", elapsed)
	}
}

func TestHandleRequest_ErrorCarriesRetryAfter(t *testing.T) {
	for _, tt := range []struct {
		name     string
		response scriptedResponse
		want     time.Duration
	}{
		{"retriable status, out of retries", scriptedResponse{status: 429, retryAfter: "5", body: errorBody(429)}, 5 * time.Second},
		{"non-retriable status", scriptedResponse{status: 404, retryAfter: "5", body: errorBody(404)}, 5 * time.Second},
		{"body not from Schema Registry", scriptedResponse{status: 503, retryAfter: "5", body: "<html>Unavailable</html>"}, 5 * time.Second},
		{"no header", scriptedResponse{status: 503, body: errorBody(503)}, 0},
		{"invalid header", scriptedResponse{status: 503, retryAfter: "soon", body: errorBody(503)}, 0},
		{"body field is not the header", scriptedResponse{status: 503, body: `{"error_code": 50301, "message": "x", "RetryAfter": 9}`}, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			server := newScriptedServer(t, tt.response)
			rs := newTestRestService(t, 0, 20000, server.URL)
			err := getSubjects(rs)
			var restErr *rest.Error
			if !errors.As(err, &restErr) {
				t.Fatalf("Expected a *rest.Error, got %v", err)
			}
			if restErr.Status != tt.response.status || restErr.RetryAfter != tt.want {
				t.Errorf("Expected status %d and Retry-After %v, got %+v", tt.response.status, tt.want, restErr)
			}
			if got := len(server.requests()); got != 1 {
				t.Errorf("Expected 1 request, got %d", got)
			}
		})
	}
}

func TestHandleRequest_RetryAfterOnNonRetriableStatusIsNotRetried(t *testing.T) {
	server := newScriptedServer(t,
		scriptedResponse{status: 404, retryAfter: "1", body: errorBody(404)}, ok())
	rs := newTestRestService(t, 3, 20000, server.URL)
	start := time.Now()
	if err := getSubjects(rs); err == nil {
		t.Fatal("Expected the 404 to be returned, got success")
	}
	if got := len(server.requests()); got != 1 {
		t.Errorf("Expected 1 request, got %d", got)
	}
	if elapsed := time.Since(start); elapsed > slack {
		t.Errorf("Expected no wait, took %v", elapsed)
	}
}

func TestHandleRequest_RetryAfterOnSuccessIsIgnored(t *testing.T) {
	server := newScriptedServer(t,
		scriptedResponse{status: http.StatusOK, retryAfter: "5", body: `{"id":1}`})
	rs := newTestRestService(t, 3, 20000, server.URL)
	if err := getSubjects(rs); err != nil {
		t.Fatalf("Expected success, got %v", err)
	}
	if got := len(server.requests()); got != 1 {
		t.Errorf("Expected 1 request, got %d", got)
	}
}

func TestHandleRequest_RetryAfterDoesNotDelayFailover(t *testing.T) {
	t.Parallel()
	first := newScriptedServer(t,
		scriptedResponse{status: 503, retryAfter: "10", body: errorBody(503)})
	second := newScriptedServer(t, ok())
	// The 10 s wait is cut to 90-100 ms between the attempts on the first URL
	rs := newTestRestService(t, 1, 100, first.URL+","+second.URL)
	start := time.Now()
	if err := getSubjects(rs); err != nil {
		t.Fatalf("Expected success after failover, got %v", err)
	}
	firstRequests, secondRequests := first.requests(), second.requests()
	if len(firstRequests) != 2 || len(secondRequests) != 1 {
		t.Fatalf("Expected 2 requests to the first URL and 1 to the second, got %d and %d",
			len(firstRequests), len(secondRequests))
	}
	assertGap(t, firstRequests, 0, 90*time.Millisecond, 100*time.Millisecond+slack)
	// The second URL is tried straight away, as before
	if gap := secondRequests[0].Sub(firstRequests[1]); gap > slack {
		t.Errorf("Expected failover without waiting, waited %v", gap)
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond+2*slack {
		t.Errorf("Expected about 100 ms in all, took %v", elapsed)
	}
}

func TestHandleRequest_RetryAfterPreservesBodyOnRetry(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var bodies []string
	attempt := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		buf := make([]byte, 1024)
		n, _ := r.Body.Read(buf)
		mu.Lock()
		bodies = append(bodies, string(buf[:n]))
		attempt++
		current := attempt
		mu.Unlock()
		if current == 1 {
			w.Header().Set(retryAfterHeader, "1")
			w.WriteHeader(http.StatusTooManyRequests)
			w.Write([]byte(errorBody(429)))
			return
		}
		w.Write([]byte(`{"id":1}`))
	}))
	t.Cleanup(server.Close)
	rs := newTestRestService(t, 3, 20000, server.URL)
	var response map[string]interface{}
	err := rs.HandleRequest(NewRequest("POST", "/subjects/test/versions", map[string]string{"schema": "string"}), &response)
	if err != nil {
		t.Fatalf("Expected success after retry, got %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 2 || bodies[0] == "" || bodies[1] != bodies[0] {
		t.Errorf("Expected the same non-empty body twice, got %q", bodies)
	}
}

// noHeaderTransport answers 503 then 200, both with a nil Header, as a custom
// http.RoundTripper may.
type noHeaderTransport struct{ calls int }

func (t *noHeaderTransport) RoundTrip(*http.Request) (*http.Response, error) {
	t.calls++
	status := http.StatusServiceUnavailable
	if t.calls > 1 {
		status = http.StatusOK
	}
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(`{"id":1}`))}, nil
}

func TestHandleRequest_NilResponseHeader(t *testing.T) {
	transport := &noHeaderTransport{}
	rs, err := NewRestService(&ClientConfig{
		SchemaRegistryURL: "http://localhost:65000",
		MaxRetries:        1,
		RetriesWaitMs:     1,
		RetriesMaxWaitMs:  2,
		HTTPClient:        &http.Client{Transport: transport},
	})
	if err != nil {
		t.Fatalf("Failed to create RestService: %v", err)
	}
	if err := getSubjects(rs); err != nil {
		t.Fatalf("Expected success after retrying, got %v", err)
	}
	if transport.calls != 2 {
		t.Errorf("Expected 2 requests, got %d", transport.calls)
	}

	transport = &noHeaderTransport{calls: -100} // always 503
	rs.Client = &http.Client{Transport: transport}
	var restErr *rest.Error
	if err := getSubjects(rs); !errors.As(err, &restErr) || restErr.RetryAfter != 0 {
		t.Errorf("Expected a *rest.Error without Retry-After, got %v", err)
	}
}
