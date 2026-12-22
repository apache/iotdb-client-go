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
	type closeEvent struct {
		kind       string
		dataNodeID int32
	}
	allowRequest := make([]chan struct{}, providerCount+1)
	events := make(chan closeEvent, providerCount*2)
	var active atomic.Int32
	var maxActive atomic.Int32
	for id := 1; id <= providerCount; id++ {
		allowRequest[id] = make(chan struct{})
	}
	defer func() {
		for id := 1; id <= providerCount; id++ {
			select {
			case <-allowRequest[id]:
			default:
				close(allowRequest[id])
			}
		}
	}()

	providers := make([]*subscriptionProvider, 0, providerCount)
	behaviors := make([]*fakeSubscriptionBehavior, 0, providerCount)
	for index := 0; index < providerCount; index++ {
		id := int32(index + 1)
		behavior := &fakeSubscriptionBehavior{
			dataNodeID: id,
			closeHook: func() {
				current := active.Add(1)
				for {
					maximum := maxActive.Load()
					if current <= maximum || maxActive.CompareAndSwap(maximum, current) {
						break
					}
				}
				events <- closeEvent{kind: "request-close", dataNodeID: id}
				<-allowRequest[id]
			},
			sessionCloseHook: func() {
				active.Add(-1)
				events <- closeEvent{kind: "session-close", dataNodeID: id}
			},
		}
		endpoint := startSubscriptionTestServer(t, behavior)
		behaviors = append(behaviors, behavior)
		providers = append(providers, openTestProvider(t, endpoint))
	}
	consumer := testPullConsumer(context.Background(), providers...)

	done := make(chan error, 1)
	go func() { done <- consumer.Close() }()
	expectEvent := func(kind string, dataNodeID int32) {
		t.Helper()
		select {
		case event := <-events:
			if event.kind != kind || event.dataNodeID != dataNodeID {
				t.Fatalf("provider close event = %s for DataNode %d, want %s for DataNode %d", event.kind, event.dataNodeID, kind, dataNodeID)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for %s for DataNode %d", kind, dataNodeID)
		}
	}
	for id := int32(1); id <= providerCount; id++ {
		expectEvent("request-close", id)
		close(allowRequest[id])
		expectEvent("session-close", id)
	}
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

func TestPullConsumerCloseGivesEachProviderItsOwnTimeout(t *testing.T) {
	hang := make(chan struct{})
	defer close(hang)
	hangingBehavior := &fakeSubscriptionBehavior{
		dataNodeID: 1,
		closeHook: func() {
			<-hang
		},
	}
	healthyBehavior := &fakeSubscriptionBehavior{dataNodeID: 2}
	hangingProvider := openTestProvider(t, startSubscriptionTestServer(t, hangingBehavior))
	healthyProvider := openTestProvider(t, startSubscriptionTestServer(t, healthyBehavior))
	consumer := testPullConsumer(context.Background(), healthyProvider, hangingProvider)
	consumer.config.Consumer.Connection.ConnectTimeout = 200 * time.Millisecond

	done := make(chan error, 1)
	go func() { done <- consumer.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Close() = %v; want nil when provider close failures are logged", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not finish after the first provider close timed out")
	}
	if calls := hangingBehavior.closeCalls.Load(); calls != 1 {
		t.Fatalf("hanging provider sent %d close requests, want 1", calls)
	}
	if calls := healthyBehavior.closeCalls.Load(); calls != 1 {
		t.Fatalf("healthy provider sent %d close requests, want 1 after the previous provider timed out", calls)
	}
	if !hangingProvider.connection.Closed() {
		t.Fatal("hanging provider connection remained open after its close timed out")
	}
	if !healthyProvider.connection.Closed() {
		t.Fatal("healthy provider connection remained open after Close")
	}
}
