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

package tasks

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/devlake/core/errors"
	"github.com/apache/devlake/helpers/pluginhelper/api"
	"github.com/apache/devlake/impls/logruslog"
	mockdal "github.com/apache/devlake/mocks/core/dal"
	mockplugin "github.com/apache/devlake/mocks/core/plugin"
	"github.com/apache/devlake/plugins/github/models"
	"github.com/merico-ai/graphql"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestParseOpenPrDetailResponseKeepsOnlyNewerPullRequests(t *testing.T) {
	updated := map[int]time.Time{
		1: time.Unix(10, 0).UTC(),
		2: time.Unix(50, 0).UTC(),
	}
	query := &GraphqlQueryPrDetailWrapper{}
	query.Repository.PullRequests = []GraphqlQueryPr{
		{Number: 1, UpdatedAt: time.Unix(20, 0).UTC()},
		{Number: 2, UpdatedAt: time.Unix(40, 0).UTC()},
	}
	messages, err := parseOpenPrDetailResponse(updated, query)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	var kept GraphqlQueryPr
	require.NoError(t, json.Unmarshal(messages[0], &kept))
	require.Equal(t, 1, kept.Number)
}

func TestOpenPrRefreshCollectorBatchesLoadedPullRequests(t *testing.T) {
	var calls atomic.Int32
	var mu sync.Mutex
	var bodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		raw, readErr := io.ReadAll(r.Body)
		if readErr != nil {
			http.Error(w, readErr.Error(), http.StatusInternalServerError)
			return
		}
		mu.Lock()
		bodies = append(bodies, string(raw))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		// graphql-extend decodes pullRequest__0, not a pullRequest array.
		// An empty repository object is enough: this test checks the request.
		_, _ = io.WriteString(w, `{"data":{"repository":{}}}`)
	}))
	t.Cleanup(srv.Close)

	const count = 11
	prs := make([]models.GithubPullRequest, count)
	for i := range prs {
		prs[i].Number = i + 1
		prs[i].GithubUpdatedAt = time.Unix(10, 0).UTC()
	}
	prUpdatedAt := map[int]time.Time{}
	db := new(mockdal.Dal)
	db.On("AutoMigrate", mock.Anything, mock.Anything).Return(nil)
	pk, ok := reflect.TypeOf(api.RawData{}).FieldByName("ID")
	require.True(t, ok)
	db.On("GetPrimaryKeyFields", mock.Anything).Return([]reflect.StructField{pk})

	logrusLogger := logrus.New()
	logrusLogger.SetOutput(io.Discard)
	logger, err := logruslog.NewDefaultLogger(logrusLogger)
	require.NoError(t, err)
	taskCtx := new(mockplugin.TaskContext)
	taskCtx.On("SyncPolicy").Return(nil)
	ctx := new(mockplugin.SubTaskContext)
	ctx.On("GetDal").Return(db)
	ctx.On("GetLogger").Return(logger)
	ctx.On("SetProgress", mock.Anything, mock.Anything).Maybe()
	ctx.On("IncProgress", mock.Anything).Maybe()
	ctx.On("GetName").Return("test").Maybe()
	ctx.On("TaskContext").Return(taskCtx)

	gql := graphql.NewClient(srv.URL, srv.Client())
	async, err := newRefreshGraphqlClient(t, gql)
	require.NoError(t, err)

	collector, err := api.NewGraphqlCollector(api.GraphqlCollectorArgs{
		RawDataSubTaskArgs: api.RawDataSubTaskArgs{
			Ctx:     ctx,
			Table:   "open_prs",
			Options: refreshTestOpts{},
		},
		GraphqlClient: async,
		Incremental:   true,
		Input:         newOpenPrIterator(prs),
		InputStep:     openPrRefreshInputStep,
		BuildQuery: func(reqData *api.GraphqlRequestData) (interface{}, map[string]interface{}, error) {
			return buildOpenPrDetailQuery("octocat/hello", prUpdatedAt, reqData)
		},
		ResponseParser: func(queryWrapper any) ([]json.RawMessage, errors.Error) {
			return parseOpenPrDetailResponse(prUpdatedAt, queryWrapper)
		},
	})
	require.NoError(t, err)
	require.NoError(t, collector.Execute())
	require.Equal(t, int32(2), calls.Load(), "11 pull requests at step %d", openPrRefreshInputStep)
	mu.Lock()
	defer mu.Unlock()
	require.Contains(t, bodies[0], `"pullRequest__0__number":1`)
	require.Contains(t, bodies[0], `"pullRequest__9__number":10`)
	require.NotContains(t, bodies[0], `pullRequest__10__number`)
	require.Contains(t, bodies[1], `"pullRequest__0__number":11`)
}

type refreshTestOpts struct{}

func (refreshTestOpts) GetParams() any {
	return struct{ Name string }{Name: "octocat/hello"}
}

func newRefreshGraphqlClient(t *testing.T, gql *graphql.Client) (*api.GraphqlAsyncClient, errors.Error) {
	t.Helper()
	logrusLogger := logrus.New()
	logrusLogger.SetOutput(io.Discard)
	logger, err := logruslog.NewDefaultLogger(logrusLogger)
	require.NoError(t, err)
	taskCtx := new(mockplugin.TaskContext)
	taskCtx.On("GetContext").Return(context.Background())
	taskCtx.On("GetConfig", mock.Anything).Return("")
	taskCtx.On("GetLogger").Return(logger)
	return api.CreateAsyncGraphqlClient(taskCtx, gql, logger, nil)
}

func TestOpenPrIteratorYieldsEveryLoadedPullRequest(t *testing.T) {
	prs := []models.GithubPullRequest{{Number: 7}, {Number: 8}, {Number: 9}}
	it := newOpenPrIterator(prs)

	var got []int
	for it.HasNext() {
		raw, err := it.Fetch()
		require.NoError(t, err)
		got = append(got, raw.(*models.GithubPullRequest).Number)
	}
	require.Equal(t, []int{7, 8, 9}, got)
	require.False(t, it.HasNext())
	require.NoError(t, it.Close())
}
