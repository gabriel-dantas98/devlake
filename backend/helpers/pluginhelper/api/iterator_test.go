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
	"database/sql"
	"errors"
	"reflect"
	"testing"

	"github.com/apache/devlake/core/dal"
	"github.com/stretchr/testify/require"
)

// stubRows is a dal.Rows whose Next sequence ends either cleanly or with Err.
type stubRows struct {
	next []bool
	i    int
	err  error
}

func (s *stubRows) Next() bool {
	if s.i >= len(s.next) {
		return false
	}
	ok := s.next[s.i]
	s.i++
	return ok
}

func (s *stubRows) Err() error {
	if s.i >= len(s.next) {
		return s.err
	}
	return nil
}

func (s *stubRows) Close() error                            { return nil }
func (s *stubRows) Scan(dest ...any) error                  { return nil }
func (s *stubRows) Columns() ([]string, error)              { return nil, nil }
func (s *stubRows) ColumnTypes() ([]*sql.ColumnType, error) { return nil, nil }

var _ dal.Rows = (*stubRows)(nil)

func TestDalCursorIteratorCursorErrorIsNotEndOfRows(t *testing.T) {
	rows := &stubRows{
		next: []bool{true, false},
		err:  errors.New("driver: bad connection"),
	}
	it, err := NewDalCursorIterator(nil, rows, reflect.TypeOf(struct{ ID int }{}))
	require.NoError(t, err)

	require.True(t, it.HasNext())
	require.False(t, it.HasNext())
	require.Error(t, it.Err())
	require.ErrorContains(t, it.Err(), "bad connection")
	require.ErrorContains(t, iteratorErr(it), "bad connection")
}

func TestDalCursorIteratorCleanEndHasNoError(t *testing.T) {
	rows := &stubRows{next: []bool{true, false}}
	it, err := NewDalCursorIterator(nil, rows, reflect.TypeOf(struct{ ID int }{}))
	require.NoError(t, err)

	require.True(t, it.HasNext())
	require.False(t, it.HasNext())
	require.NoError(t, it.Err())
	require.NoError(t, iteratorErr(it))
}

func TestBatchedDalCursorIteratorMidBatchCursorError(t *testing.T) {
	rows := &stubRows{
		next: []bool{true, true, true, false},
		err:  errors.New("cursor lost"),
	}
	it, err := NewBatchedDalCursorIterator(nil, rows, reflect.TypeOf(struct{ ID int }{}), 2)
	require.NoError(t, err)

	require.True(t, it.HasNext())
	first, err := it.Fetch()
	require.NoError(t, err)
	require.Len(t, first.([]interface{}), 2)

	require.True(t, it.HasNext())
	_, err = it.Fetch()
	require.ErrorContains(t, err, "cursor lost")
	require.ErrorContains(t, it.Err(), "cursor lost")
}
