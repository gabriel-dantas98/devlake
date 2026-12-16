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
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/devlake/core/errors"
	"github.com/apache/devlake/core/plugin"
	"github.com/apache/devlake/impls/logruslog"
	mockdal "github.com/apache/devlake/mocks/core/dal"
	mockplugin "github.com/apache/devlake/mocks/core/plugin"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestGraphqlCollectorReturnsInputCursorError(t *testing.T) {
	_, ctx := newCollectorFixtures(t)
	client := newTestGraphqlAsyncClient(t, "http://127.0.0.1:1", 1)
	collector, err := NewGraphqlCollector(GraphqlCollectorArgs{
		RawDataSubTaskArgs: RawDataSubTaskArgs{Ctx: ctx, Table: "cursor_only", Options: &TestOpts{}},
		GraphqlClient:      client,
		Incremental:        true,
		Input:              &cursorFailIter{err: errors.Default.New("cursor lost")},
		BuildQuery: func(reqData *GraphqlRequestData) (interface{}, map[string]interface{}, error) {
			t.Fatal("query must not run when the cursor fails before the first row")
			return nil, nil, nil
		},
		ResponseParser: func(queryWrapper interface{}) ([]json.RawMessage, errors.Error) {
			return nil, nil
		},
	})
	require.NoError(t, err)
	require.Contains(t, errorChain(collector.Execute()), "input cursor failed")
}

func TestGraphqlCollectorCursorErrorWaitsForAsyncPage(t *testing.T) {
	var calls atomic.Int32
	release := make(chan struct{})
	started := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"data":{"viewer":{"login":"octocat"}}}`)
			return
		}
		close(started)
		<-release
		http.Error(w, "page failed", http.StatusBadGateway)
	}))
	t.Cleanup(srv.Close)
	go func() {
		<-started
		// The input loop has already scheduled this page. Give Execute time to
		// block in Wait before the worker appends its own error.
		time.Sleep(20 * time.Millisecond)
		close(release)
	}()

	_, ctx := newCollectorFixtures(t)
	client := newTestGraphqlAsyncClient(t, srv.URL, 1)
	collector, err := NewGraphqlCollector(GraphqlCollectorArgs{
		RawDataSubTaskArgs: RawDataSubTaskArgs{Ctx: ctx, Table: "cursor_async", Options: &TestOpts{}},
		GraphqlClient:      client,
		Incremental:        true,
		Input: &cursorFailIter{
			items: []interface{}{"row"},
			err:   errors.Default.New("cursor lost"),
		},
		BuildQuery: func(reqData *GraphqlRequestData) (interface{}, map[string]interface{}, error) {
			var query struct {
				Viewer struct {
					Login string
				}
			}
			return &query, map[string]interface{}{}, nil
		},
		GetPageInfo: func(query interface{}, args *GraphqlCollectorArgs) (*GraphqlQueryPageInfo, error) {
			return &GraphqlQueryPageInfo{HasNextPage: true, EndCursor: "next"}, nil
		},
		ResponseParser: func(queryWrapper interface{}) ([]json.RawMessage, errors.Error) {
			return nil, nil
		},
	})
	require.NoError(t, err)
	require.Contains(t, errorChain(collector.Execute()), "input cursor failed")
	require.Equal(t, int32(2), calls.Load())
}

func TestApiCollectorReturnsInputCursorError(t *testing.T) {
	_, ctx := newCollectorFixtures(t)
	apiClient := new(mockAsyncClient)
	apiClient.On("SetAfterFunction", mock.Anything).Return()
	apiClient.On("HasError").Return(false)
	apiClient.On("WaitAsync").Return(nil)

	collector, err := NewApiCollector(ApiCollectorArgs{
		RawDataSubTaskArgs: RawDataSubTaskArgs{Ctx: ctx, Table: "rest_cursor", Options: &TestOpts{}},
		ApiClient:          apiClient,
		Incremental:        true,
		UrlTemplate:        "items",
		PageSize:           0,
		Input:              &cursorFailIter{err: errors.Default.New("cursor lost")},
		ResponseParser: func(res *http.Response) ([]json.RawMessage, errors.Error) {
			return nil, nil
		},
	})
	require.NoError(t, err)
	require.Contains(t, errorChain(collector.Execute()), "cursor lost")
	apiClient.AssertCalled(t, "WaitAsync")
}

func TestApiCollectorBatchedCursorErrorDrainsBeforeClose(t *testing.T) {
	_, ctx := newCollectorFixtures(t)
	var inflight atomic.Int32
	var closedWhileInflight atomic.Bool
	rows := &stubRows{
		next: []bool{true, true, true, false},
		err:  &plainError{msg: "cursor lost"},
	}
	it, err := NewBatchedDalCursorIterator(nil, rows, reflect.TypeOf(struct{ ID int }{}), 2)
	require.NoError(t, err)
	probe := &closeProbe{DalCursorIterator: it, onClose: func() {
		if inflight.Load() != 0 {
			closedWhileInflight.Store(true)
		}
	}}

	apiClient := new(mockAsyncClient)
	apiClient.On("SetAfterFunction", mock.Anything).Return()
	apiClient.On("HasError").Return(false)
	apiClient.On("DoGetAsync", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			inflight.Add(1)
			handler := args.Get(3).(plugin.ApiAsyncCallback)
			go func() {
				time.Sleep(40 * time.Millisecond)
				res := &http.Response{
					StatusCode: http.StatusOK,
					Request:    &http.Request{URL: &url.URL{Path: "/items"}},
					Body:       io.NopCloser(&stringReader{s: "[]"}),
				}
				_ = handler(res)
				inflight.Add(-1)
			}()
		}).Once()
	apiClient.On("WaitAsync").Run(func(args mock.Arguments) {
		deadline := time.Now().Add(time.Second)
		for inflight.Load() > 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
	}).Return(nil)

	collector, err := NewApiCollector(ApiCollectorArgs{
		RawDataSubTaskArgs: RawDataSubTaskArgs{Ctx: ctx, Table: "rest_batch", Options: &TestOpts{}},
		ApiClient:          apiClient,
		Incremental:        true,
		UrlTemplate:        "items",
		PageSize:           0,
		Input:              probe,
		ResponseParser: func(res *http.Response) ([]json.RawMessage, errors.Error) {
			return nil, nil
		},
	})
	require.NoError(t, err)
	require.Contains(t, errorChain(collector.Execute()), "cursor lost")
	require.False(t, closedWhileInflight.Load(), "iterator closed while a request was still running")
	apiClient.AssertCalled(t, "WaitAsync")
}

type cursorFailIter struct {
	items []interface{}
	n     int
	err   errors.Error
}

func (it *cursorFailIter) HasNext() bool { return it.n < len(it.items) }

func (it *cursorFailIter) Fetch() (interface{}, errors.Error) {
	item := it.items[it.n]
	it.n++
	return item, nil
}

func (it *cursorFailIter) Close() errors.Error { return nil }

func (it *cursorFailIter) Err() errors.Error {
	if it.n >= len(it.items) {
		return it.err
	}
	return nil
}

type closeProbe struct {
	*DalCursorIterator
	onClose func()
}

func (c *closeProbe) Close() errors.Error {
	if c.onClose != nil {
		c.onClose()
	}
	return c.DalCursorIterator.Close()
}

type mockAsyncClient struct {
	mock.Mock
}

func (m *mockAsyncClient) DoGetAsync(path string, query url.Values, header http.Header, handler plugin.ApiAsyncCallback) {
	m.Called(path, query, header, handler)
}

func (m *mockAsyncClient) DoPostAsync(path string, query url.Values, body interface{}, header http.Header, handler plugin.ApiAsyncCallback) {
	m.Called(path, query, body, header, handler)
}

func (m *mockAsyncClient) WaitAsync() errors.Error {
	args := m.Called()
	err, _ := args.Get(0).(errors.Error)
	return err
}

func (m *mockAsyncClient) HasError() bool { return m.Called().Bool(0) }

func (m *mockAsyncClient) NextTick(task func() errors.Error) { m.Called(task) }

func (m *mockAsyncClient) GetNumOfWorkers() int { return m.Called().Int(0) }

func (m *mockAsyncClient) GetAfterFunction() plugin.ApiClientAfterResponse {
	fn, _ := m.Called().Get(0).(plugin.ApiClientAfterResponse)
	return fn
}

func (m *mockAsyncClient) SetAfterFunction(callback plugin.ApiClientAfterResponse) {
	m.Called(callback)
}

func (m *mockAsyncClient) Reset(d time.Duration) { m.Called(d) }

func (m *mockAsyncClient) GetTickInterval() time.Duration {
	return m.Called().Get(0).(time.Duration)
}

func (m *mockAsyncClient) Release() { m.Called() }

// errorChain includes Error() and the wrapped causes. Lake errors print only
// the outer message from Error(), so the cursor text lives on the cause.
func errorChain(err error) string {
	var b strings.Builder
	seen := map[error]struct{}{}
	var walk func(error)
	walk = func(err error) {
		if err == nil {
			return
		}
		if _, ok := seen[err]; ok {
			return
		}
		seen[err] = struct{}{}
		fmt.Fprintf(&b, "%s\n%+v\n", err.Error(), err)
		switch u := err.(type) {
		case interface{ Unwrap() error }:
			walk(u.Unwrap())
		case interface{ Unwrap() []error }:
			for _, next := range u.Unwrap() {
				walk(next)
			}
		}
	}
	walk(err)
	return b.String()
}

func newCollectorFixtures(t *testing.T) (*mockdal.Dal, *mockplugin.SubTaskContext) {
	t.Helper()
	db := new(mockdal.Dal)
	db.On("AutoMigrate", mock.Anything, mock.Anything).Return(nil).Maybe()
	pk, ok := reflect.TypeOf(RawData{}).FieldByName("ID")
	require.True(t, ok)
	db.On("GetPrimaryKeyFields", mock.Anything).Return([]reflect.StructField{pk}).Maybe()

	logrusLogger := logrus.New()
	logrusLogger.SetOutput(io.Discard)
	logger, err := logruslog.NewDefaultLogger(logrusLogger)
	require.NoError(t, err)

	taskCtx := new(mockplugin.TaskContext)
	taskCtx.On("SyncPolicy").Return(nil).Maybe()
	ctx := new(mockplugin.SubTaskContext)
	ctx.On("GetDal").Return(db)
	ctx.On("GetLogger").Return(logger)
	ctx.On("SetProgress", mock.Anything, mock.Anything).Maybe()
	ctx.On("IncProgress", mock.Anything).Maybe()
	ctx.On("GetName").Return("test").Maybe()
	ctx.On("TaskContext").Return(taskCtx)
	return db, ctx
}

type plainError struct{ msg string }

func (e *plainError) Error() string { return e.msg }

type stringReader struct {
	s string
	i int
}

func (r *stringReader) Read(p []byte) (int, error) {
	if r.i >= len(r.s) {
		return 0, io.EOF
	}
	n := copy(p, r.s[r.i:])
	r.i += n
	return n, nil
}
