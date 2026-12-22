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
	"errors"
	"testing"

	"github.com/apache/iotdb-client-go/v2/client"
	"github.com/apache/iotdb-client-go/v2/subscription"
)

const consumerRemovedOnUnsubscribeMessage = "Subscription: something unexpected happened when closing with request TPipeSubscribeReq(version:1, type:4): org.apache.iotdb.rpc.subscription.exception.SubscriptionException: Subscription: Failed to unsubscribe topics [topic] for consumer {consumer-id=fake-consumer, group-id=fake-group} in config node, status is TSStatus(code:1908, message:ProcedureId 25: Fail to DROP_SUBSCRIPTION because Failed to unsubscribe because the consumer fake-consumer in consumer group fake-group does not exist)."

const consumerRemovedOnDropMessage = "Subscription: something unexpected happened when closing with request TPipeSubscribeReq(version:1, type:4): org.apache.iotdb.rpc.subscription.exception.SubscriptionException: Subscription: Failed to close consumer {consumer-id=fake-consumer, group-id=fake-group} in config node, status is TSStatus(code:2101, message:ProcedureId 27: Fail to DROP_CONSUMER because Failed to drop pipe consumer fake-consumer in consumer group fake-group, the consumer does not exist)."

const consumerRemovedOnUnsubscribeMessageLocalized = "Subscription：处理 close 请求 TPipeSubscribeReq(version:1, type:4) 时发生意外错误：org.apache.iotdb.rpc.subscription.exception.SubscriptionException: Subscription：在 ConfigNode 中取消订阅主题 [topic] 失败，consumer 为 {consumer-id=fake-consumer, group-id=fake-group}，状态为 TSStatus(code:1908, message:ProcedureId 25：DROP_SUBSCRIPTION 失败，原因：取消订阅失败，消费者 fake-consumer 在消费者组 fake-group 中不存在)。"

const consumerRemovedOnDropMessageLocalized = "Subscription：处理 close 请求 TPipeSubscribeReq(version:1, type:4) 时发生意外错误：org.apache.iotdb.rpc.subscription.exception.SubscriptionException: Subscription：在 ConfigNode 中关闭 consumer {consumer-id=fake-consumer, group-id=fake-group} 失败，状态为 TSStatus(code:2101, message:ProcedureId 27：DROP_CONSUMER 失败，原因：删除 pipe 消费者 fake-consumer 失败，消费者组为 fake-group，该消费者不存在)。"

const expectedConsumerRemovedOnUnsubscribeEnglish = "Failed to unsubscribe because the consumer fake-consumer in consumer group fake-group does not exist"

const expectedConsumerRemovedOnUnsubscribeChinese = "取消订阅失败，消费者 fake-consumer 在消费者组 fake-group 中不存在"

const expectedConsumerRemovedOnDropEnglish = "Failed to drop pipe consumer fake-consumer in consumer group fake-group, the consumer does not exist"

const expectedConsumerRemovedOnDropChinese = "删除 pipe 消费者 fake-consumer 失败，消费者组为 fake-group，该消费者不存在"

func TestPullConsumerCloseSucceedsWhenAnotherProviderAlreadyRemovedConsumer(t *testing.T) {
	behaviors := []*fakeSubscriptionBehavior{
		{dataNodeID: 1},
		{
			dataNodeID:        2,
			closeStatusCode:   client.SubscriptionCloseError,
			closeErrorMessage: consumerRemovedOnUnsubscribeMessage,
		},
		{
			dataNodeID:        3,
			closeStatusCode:   client.SubscriptionCloseError,
			closeErrorMessage: consumerRemovedOnDropMessage,
		},
	}
	providers := make([]*subscriptionProvider, 0, len(behaviors))
	for _, behavior := range behaviors {
		endpoint := startSubscriptionTestServer(t, behavior)
		providers = append(providers, openTestProvider(t, endpoint))
	}
	consumer := testPullConsumer(context.Background(), providers...)

	if err := consumer.Close(); err != nil {
		t.Fatalf("Close() = %v; want nil after concurrent consumer removal", err)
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

func TestPullConsumerCloseSucceedsForLocalizedConsumerRemoval(t *testing.T) {
	tests := []struct {
		name    string
		message string
	}{
		{name: "unsubscribe", message: consumerRemovedOnUnsubscribeMessageLocalized},
		{name: "drop consumer", message: consumerRemovedOnDropMessageLocalized},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			behavior := &fakeSubscriptionBehavior{
				closeStatusCode:   client.SubscriptionCloseError,
				closeErrorMessage: test.message,
			}
			endpoint := startSubscriptionTestServer(t, behavior)
			provider := openTestProvider(t, endpoint)
			consumer := testPullConsumer(context.Background(), provider)

			if err := consumer.Close(); err != nil {
				t.Fatalf("Close() = %v; want nil after localized consumer removal response", err)
			}
			if calls := behavior.closeCalls.Load(); calls != 1 {
				t.Fatalf("provider sent %d close requests, want 1", calls)
			}
			if !provider.connection.Closed() {
				t.Fatal("connection remained open after Close")
			}
		})
	}
}

func TestPullConsumerCloseSucceedsForDirectConsumerRemovalErrors(t *testing.T) {
	tests := []struct {
		name    string
		code    int32
		message string
	}{
		{
			name:    "direct unsubscribe English",
			code:    client.SubscriptionUnsubscribeError,
			message: expectedConsumerRemovedOnUnsubscribeEnglish,
		},
		{
			name:    "direct unsubscribe Chinese",
			code:    client.SubscriptionUnsubscribeError,
			message: expectedConsumerRemovedOnUnsubscribeChinese,
		},
		{
			name:    "direct drop consumer English",
			code:    client.DropConsumerError,
			message: expectedConsumerRemovedOnDropEnglish,
		},
		{
			name:    "direct drop consumer Chinese",
			code:    client.DropConsumerError,
			message: expectedConsumerRemovedOnDropChinese,
		},
		{
			name:    "procedure prefix English",
			code:    client.SubscriptionCloseError,
			message: "Fail to DROP_SUBSCRIPTION because " + expectedConsumerRemovedOnUnsubscribeEnglish,
		},
		{
			name:    "procedure prefix with ID Chinese",
			code:    client.SubscriptionCloseError,
			message: "ProcedureId 25：DROP_SUBSCRIPTION 失败，原因：" + expectedConsumerRemovedOnUnsubscribeChinese,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			behavior := &fakeSubscriptionBehavior{
				closeStatusCode:   test.code,
				closeErrorMessage: test.message,
			}
			endpoint := startSubscriptionTestServer(t, behavior)
			provider := openTestProvider(t, endpoint)
			consumer := testPullConsumer(context.Background(), provider)

			if err := consumer.Close(); err != nil {
				t.Fatalf("Close() = %v; want nil after direct consumer removal error", err)
			}
			if !provider.connection.Closed() {
				t.Fatal("connection remained open after Close")
			}
		})
	}
}

func TestPullConsumerCloseStillReturnsRealFailures(t *testing.T) {
	tests := []struct {
		name        string
		behavior    *fakeSubscriptionBehavior
		expectedErr int32
	}{
		{
			name: "other close error",
			behavior: &fakeSubscriptionBehavior{
				closeStatusCode:   client.SubscriptionCloseError,
				closeErrorMessage: "Subscription: something unexpected happened when closing with request TPipeSubscribeReq(version:1, type:4): org.apache.iotdb.rpc.subscription.exception.SubscriptionException: Subscription: Failed to unsubscribe topics [topic] for consumer {consumer-id=fake-consumer, group-id=fake-group} in config node, status is TSStatus(code:1908, message:ProcedureId 26: Fail to DROP_SUBSCRIPTION because Failed to unsubscribe because the topic topic does not exist).",
			},
			expectedErr: client.SubscriptionCloseError,
		},
		{
			name: "consumer removal for a different consumer",
			behavior: &fakeSubscriptionBehavior{
				closeStatusCode:   client.SubscriptionCloseError,
				closeErrorMessage: "Subscription: something unexpected happened when closing with request TPipeSubscribeReq(version:1, type:4): org.apache.iotdb.rpc.subscription.exception.SubscriptionException: Subscription: Failed to unsubscribe topics [topic] for consumer {consumer-id=fake-consumer, group-id=fake-group} in config node, status is TSStatus(code:1908, message:ProcedureId 25: Fail to DROP_SUBSCRIPTION because Failed to unsubscribe because the consumer other-consumer in consumer group fake-group does not exist).",
			},
			expectedErr: client.SubscriptionCloseError,
		},
		{
			name: "topic name completing consumer removal sentence",
			behavior: &fakeSubscriptionBehavior{
				closeStatusCode:   client.SubscriptionCloseError,
				closeErrorMessage: "Subscription: something unexpected happened when closing with request TPipeSubscribeReq(version:1, type:4): org.apache.iotdb.rpc.subscription.exception.SubscriptionException: Subscription: Failed to unsubscribe topics [topic] for consumer {consumer-id=fake-consumer, group-id=fake-group} in config node, status is TSStatus(code:1908, message:ProcedureId 26: Fail to DROP_SUBSCRIPTION because Failed to unsubscribe because the topic Failed to unsubscribe because the consumer fake-consumer in consumer group fake-group does not exist).",
			},
			expectedErr: client.SubscriptionCloseError,
		},
		{
			name: "topic named like removed consumer",
			behavior: &fakeSubscriptionBehavior{
				closeStatusCode:   client.SubscriptionCloseError,
				closeErrorMessage: "Subscription: something unexpected happened when closing with request TPipeSubscribeReq(version:1, type:4): org.apache.iotdb.rpc.subscription.exception.SubscriptionException: Subscription: Failed to unsubscribe topics [topic] for consumer {consumer-id=fake-consumer, group-id=fake-group} in config node, status is TSStatus(code:1908, message:ProcedureId 26: Fail to DROP_SUBSCRIPTION because Failed to unsubscribe because the topic x Failed to unsubscribe because the consumer fake-consumer in consumer group fake-group does not exist does not exist).",
			},
			expectedErr: client.SubscriptionCloseError,
		},
		{
			name: "localized topic named like removed consumer",
			behavior: &fakeSubscriptionBehavior{
				closeStatusCode:   client.SubscriptionCloseError,
				closeErrorMessage: "Subscription: something unexpected happened when closing with request TPipeSubscribeReq(version:1, type:4): org.apache.iotdb.rpc.subscription.exception.SubscriptionException: Subscription: Failed to unsubscribe topics [topic] for consumer {consumer-id=fake-consumer, group-id=fake-group} in config node, status is TSStatus(code:1908, message:ProcedureId 26: Fail to DROP_SUBSCRIPTION because 取消订阅失败，主题 x 不存在 取消订阅失败，消费者 fake-consumer 在消费者组 fake-group 中不存在 不存在).",
			},
			expectedErr: client.SubscriptionCloseError,
		},
		{
			name: "session close error after concurrent removal",
			behavior: &fakeSubscriptionBehavior{
				closeStatusCode:          client.SubscriptionCloseError,
				closeErrorMessage:        consumerRemovedOnDropMessage,
				sessionCloseStatusCode:   client.InternalServerError,
				sessionCloseErrorMessage: "session close failed",
			},
			expectedErr: client.InternalServerError,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			endpoint := startSubscriptionTestServer(t, test.behavior)
			provider := openTestProvider(t, endpoint)
			consumer := testPullConsumer(context.Background(), provider)

			err := consumer.Close()
			if err == nil {
				t.Fatal("Close() = nil; want a real failure")
			}
			var code int32
			var statusErr *subscription.SubscriptionError
			var executionErr *client.ExecutionError
			switch {
			case errors.As(err, &statusErr):
				code = statusErr.Code
			case errors.As(err, &executionErr):
				code = executionErr.Code
			default:
				t.Fatalf("Close() error = %v; want a server status error", err)
			}
			if code != test.expectedErr {
				t.Fatalf("Close() error code = %d, want %d", code, test.expectedErr)
			}
			if !provider.connection.Closed() {
				t.Fatal("connection remained open after a failed Close")
			}
		})
	}
}
