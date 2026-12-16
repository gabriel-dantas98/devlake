/*
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements.  See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package api

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/devlake/impls/logruslog"
	"github.com/merico-ai/graphql"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
)

func TestQueryReturnsUnderlyingErrorAfterRetries(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Error(w, "secondary rate limit", http.StatusForbidden)
	}))
	t.Cleanup(srv.Close)

	client := newTestGraphqlAsyncClient(t, srv.URL, 3)
	var query struct {
		Viewer struct {
			Login string
		}
	}
	dataErrors, err := client.Query(&query, nil)
	require.Error(t, err)
	require.ErrorContains(t, err, "secondary rate limit")
	require.Empty(t, dataErrors)
	require.Equal(t, int32(3), calls.Load())
}

func TestQuerySucceedsWithoutRetry(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":{"viewer":{"login":"octocat"}}}`))
	}))
	t.Cleanup(srv.Close)

	client := newTestGraphqlAsyncClient(t, srv.URL, 3)
	var query struct {
		Viewer struct {
			Login string
		}
	}
	dataErrors, err := client.Query(&query, nil)
	require.NoError(t, err)
	require.Empty(t, dataErrors)
	require.Equal(t, "octocat", query.Viewer.Login)
	require.Equal(t, int32(1), calls.Load())
}

func newTestGraphqlAsyncClient(t *testing.T, url string, maxRetry int) *GraphqlAsyncClient {
	t.Helper()
	logrusLogger := logrus.New()
	logrusLogger.SetOutput(io.Discard)
	logger, err := logruslog.NewDefaultLogger(logrusLogger)
	require.NoError(t, err)
	return &GraphqlAsyncClient{
		ctx:             context.Background(),
		client:          graphql.NewClient(url, http.DefaultClient),
		logger:          logger,
		rateExhaustCond: sync.NewCond(&sync.Mutex{}),
		rateRemaining:   100,
		maxRetry:        maxRetry,
		waitBeforeRetry: time.Millisecond,
	}
}
