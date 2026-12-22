/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package consumer

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/iotdb-client-go/v2/client"
)

func TestPullConsumerCloseIgnoresProviderCloseFailures(t *testing.T) {
	behaviors := []*fakeSubscriptionBehavior{
		{dataNodeID: 1},
		{
			dataNodeID:        2,
			closeStatusCode:   client.SubscriptionCloseError,
			closeErrorMessage: "Subscription: close failed",
		},
		{
			dataNodeID:               3,
			sessionCloseStatusCode:   client.InternalServerError,
			sessionCloseErrorMessage: "session close failed",
		},
	}
	providers := make([]*subscriptionProvider, 0, len(behaviors))
	for _, behavior := range behaviors {
		endpoint := startSubscriptionTestServer(t, behavior)
		providers = append(providers, openTestProvider(t, endpoint))
	}
	consumer := testPullConsumer(context.Background(), providers...)

	if err := consumer.Close(); err != nil {
		t.Fatalf("Close() = %v; want nil when provider close warnings are ignored", err)
	}
	for index, behavior := range behaviors {
		if calls := behavior.closeCalls.Load(); calls != 1 {
			t.Fatalf("provider %d sent %d close requests, want 1", index+1, calls)
		}
		if !providers[index].connection.Closed() {
			t.Fatalf("provider %d connection remained open after Close", index+1)
		}
	}
	if err := consumer.Close(); err != nil {
		t.Fatalf("second Close() = %v; want nil", err)
	}
	for index, behavior := range behaviors {
		if calls := behavior.closeCalls.Load(); calls != 1 {
			t.Fatalf("second Close made provider %d send %d close requests, want 1", index+1, calls)
		}
	}
}

func TestPullConsumerCloseClosesProvidersSequentially(t *testing.T) {
	const providerCount = 3
	entered := make(chan struct{}, providerCount)
	release := make(chan struct{})
	var active atomic.Int32
	var maxActive atomic.Int32
	closeHook := func() {
		current := active.Add(1)
		defer active.Add(-1)
		for {
			maximum := maxActive.Load()
			if current <= maximum || maxActive.CompareAndSwap(maximum, current) {
				break
			}
		}
		entered <- struct{}{}
		<-release
	}

	providers := make([]*subscriptionProvider, 0, providerCount)
	behaviors := make([]*fakeSubscriptionBehavior, 0, providerCount)
	for index := 0; index < providerCount; index++ {
		behavior := &fakeSubscriptionBehavior{
			dataNodeID: int32(index + 1),
			closeHook:  closeHook,
		}
		endpoint := startSubscriptionTestServer(t, behavior)
		behaviors = append(behaviors, behavior)
		providers = append(providers, openTestProvider(t, endpoint))
	}
	consumer := testPullConsumer(context.Background(), providers...)

	done := make(chan error, 1)
	go func() { done <- consumer.Close() }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("Close did not send a provider close request")
	}
	select {
	case <-entered:
		close(release)
		t.Fatal("Close started closing multiple providers concurrently")
	case <-time.After(250 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Close() = %v; want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not finish after provider close requests were released")
	}
	if maximum := maxActive.Load(); maximum != 1 {
		t.Fatalf("maximum concurrent provider closes = %d, want 1", maximum)
	}
	for index, behavior := range behaviors {
		if calls := behavior.closeCalls.Load(); calls != 1 {
			t.Fatalf("provider %d sent %d close requests, want 1", index+1, calls)
		}
		if !providers[index].connection.Closed() {
			t.Fatalf("provider %d connection remained open after Close", index+1)
		}
	}
}
