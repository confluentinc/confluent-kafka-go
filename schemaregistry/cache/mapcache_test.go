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

package cache

import (
	"sync"
	"testing"
)

// The Schema Registry client clears its caches from a background goroutine
// while lookups are running, so concurrent access must not corrupt the map.
func TestMapCacheConcurrentAccess(t *testing.T) {
	c := NewMapCache()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 5000; i++ {
				c.Put(i%100, i)
				c.Get(i % 100)
				c.Delete(i % 100)
				if i%100 == 0 {
					c.ToMap()
					c.Clear()
				}
			}
		}()
	}
	wg.Wait()
}
