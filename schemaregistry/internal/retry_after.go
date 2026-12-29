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
	"math"
	"math/rand"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// retryAfterHeader is the header (RFC 9110 section 10.2.3) in which the server
// says how long to wait before retrying.
const retryAfterHeader = "Retry-After"

// maxDuration is the longest time.Duration.
const maxDuration = time.Duration(math.MaxInt64)

// retryAfterFrom returns the wait a response's Retry-After header requests, or
// zero if it has none usable.
func retryAfterFrom(header http.Header) time.Duration {
	return parseRetryAfter(header.Get(retryAfterHeader), time.Now())
}

// parseRetryAfter returns the wait a Retry-After value requests: a number of
// seconds or an HTTP date. A past date, and any value that is missing or
// invalid, is zero, which callers treat as no hint.
func parseRetryAfter(value string, now time.Time) time.Duration {
	value = strings.Trim(value, " \t") // the whitespace HTTP allows
	if value == "" {
		return 0
	}
	if isASCIIDigits(value) {
		seconds, err := strconv.ParseInt(value, 10, 64)
		if err != nil || seconds > int64(maxDuration/time.Second) {
			return maxDuration // too long, not invalid
		}
		return time.Duration(seconds) * time.Second
	}
	date, err := http.ParseTime(value)
	if err != nil || !isGMT(value) {
		return 0
	}
	if until := date.Sub(now); until > 0 { // Sub saturates, so no overflow
		return until
	}
	return 0
}

// isASCIIDigits reports whether s is only the digits 0-9, unlike
// strconv.ParseInt, which also accepts a sign.
func isASCIIDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// isGMT reports whether an HTTP date is in GMT, as RFC 9110 requires. The
// obsolete RFC 850 form would accept any zone, read by local time zone rules.
// The text is checked, not the parsed zone, which can report a local name.
func isGMT(date string) bool {
	if strings.HasSuffix(date, " GMT") {
		return true
	}
	_, err := time.Parse(time.ANSIC, date) // asctime has no zone
	return err == nil
}

// retryDelay returns how long to wait before the next attempt. A Retry-After
// wait replaces the usual backoff, plus up to 10% jitter so throttled clients
// don't retry together, and never exceeds retriesMaxWaitMs. Without one, the
// usual backoff, fullJitter, applies.
func retryDelay(retriesAttempted, ceilingRetries, retriesMaxWaitMs, retriesWaitMs int, retryAfter time.Duration) time.Duration {
	// Under 1 ms would retry at once with no jitter
	if retryAfter < time.Millisecond {
		return fullJitter(retriesAttempted, ceilingRetries, retriesMaxWaitMs, retriesWaitMs)
	}
	// In milliseconds: retriesMaxWaitMs may not fit in a time.Duration
	retryAfterMs := retryAfter.Milliseconds()
	maxWaitMs := int64(retriesMaxWaitMs)
	if retryAfterMs >= maxWaitMs {
		// Jittered below the maximum, so clients cut to it don't retry together
		return milliseconds(maxWaitMs - jitterUpTo(maxWaitMs/10))
	}
	// Jitter bounded by the room below the maximum: clamping after sampling
	// would pile retries up at the maximum
	return milliseconds(retryAfterMs + jitterUpTo(min(retryAfterMs/10, maxWaitMs-retryAfterMs)))
}

// milliseconds converts ms to a time.Duration, saturating instead of
// overflowing. A negative ms, from a negative retriesMaxWaitMs, is zero.
func milliseconds(ms int64) time.Duration {
	if ms <= 0 {
		return 0
	}
	if ms > int64(maxDuration/time.Millisecond) {
		return maxDuration
	}
	return time.Duration(ms) * time.Millisecond
}

// jitterUpTo returns a random number of milliseconds from 0 to maxJitterMs, or
// 0 if maxJitterMs is not positive.
func jitterUpTo(maxJitterMs int64) int64 {
	if maxJitterMs <= 0 {
		return 0
	}
	return rand.Int63n(maxJitterMs + 1)
}
