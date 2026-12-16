/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package io.milvus.unit.v1.orm;

import io.milvus.grpc.IDs;
import io.milvus.grpc.LongArray;
import io.milvus.grpc.MilvusServiceGrpc;
import io.milvus.grpc.SearchRequest;
import io.milvus.grpc.SearchResultData;
import io.milvus.grpc.SearchResults;
import io.milvus.grpc.Status;
import io.milvus.orm.iterator.IteratorCache;
import io.milvus.orm.iterator.RpcStubWrapper;
import io.milvus.orm.iterator.SearchIterator;
import io.milvus.response.QueryResultsWrapper;
import io.milvus.v2.common.ConsistencyLevel;
import io.milvus.v2.common.IndexParam;
import io.milvus.v2.service.collection.request.CreateCollectionReq;
import io.milvus.v2.service.vector.request.SearchIteratorReq;
import io.milvus.v2.service.vector.request.data.FloatVec;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Tag("unit")
class SearchIteratorTest {

    @Test
    void searchIteratorDrainsCachedResultsAndReleasesCacheAtLimit() throws ReflectiveOperationException {
        MilvusServiceGrpc.MilvusServiceBlockingStub stub =
                mock(MilvusServiceGrpc.MilvusServiceBlockingStub.class);
        when(stub.search(any(SearchRequest.class))).thenReturn(searchResults(1L, 2L, 3L, 4L, 5L));

        SearchIterator iterator = new SearchIterator(
                SearchIteratorReq.builder()
                        .collectionName("test")
                        .vectorFieldName("vector")
                        .metricType(IndexParam.MetricType.L2)
                        .vectors(Collections.singletonList(new FloatVec(Arrays.asList(1.0f, 2.0f))))
                        .batchSize(2)
                        .limit(3)
                        .build(),
                testStubWrapper(stub),
                primaryField());

        assertEquals(Arrays.asList(1L, 2L), ids(iterator.next()));
        assertEquals(Collections.singletonList(3L), ids(iterator.next()));
        assertEquals(3L, longField(iterator, "returnedCount"));
        assertEquals(0, cacheSize(iterator, "cacheId"));

        assertTrue(iterator.next().isEmpty());
        verify(stub).search(any(SearchRequest.class));
    }

    @Test
    void searchIteratorEscapesSpecialCharsInVarcharDedupFilter() throws Exception {
        MilvusServiceGrpc.MilvusServiceBlockingStub stub =
                mock(MilvusServiceGrpc.MilvusServiceBlockingStub.class);
        when(stub.search(any(SearchRequest.class))).thenReturn(searchResults(1L));

        SearchIterator iterator = new SearchIterator(
                SearchIteratorReq.builder()
                        .collectionName("test")
                        .vectorFieldName("vector")
                        .metricType(IndexParam.MetricType.L2)
                        .vectors(Collections.singletonList(new FloatVec(Arrays.asList(1.0f, 2.0f))))
                        .batchSize(2)
                        .build(),
                testStubWrapper(stub),
                varcharPrimaryField());

        Field idsField = SearchIterator.class.getDeclaredField("filteredIds");
        idsField.setAccessible(true);
        idsField.set(iterator, Arrays.asList("a\"b", "a\\b", "line\nbreak"));

        Method exprMethod = SearchIterator.class.getDeclaredMethod(
                "filteredDuplicatedResultExpr", String.class);
        exprMethod.setAccessible(true);
        assertEquals("score > 0.5 and pk not in [\"a\\\"b\",\"a\\\\b\",\"line\\nbreak\"]",
                exprMethod.invoke(iterator, "score > 0.5"));
    }

    @Test
    void searchIteratorPreservesExplicitStrongConsistencyOnAllRequests() {
        MilvusServiceGrpc.MilvusServiceBlockingStub stub =
                mock(MilvusServiceGrpc.MilvusServiceBlockingStub.class);
        when(stub.search(any(SearchRequest.class))).thenReturn(searchResults(7L));

        SearchIterator iterator = new SearchIterator(
                SearchIteratorReq.builder()
                        .collectionName("test")
                        .vectorFieldName("vector")
                        .metricType(IndexParam.MetricType.L2)
                        .vectors(Collections.singletonList(new FloatVec(Arrays.asList(1.0f, 2.0f))))
                        .consistencyLevel(ConsistencyLevel.STRONG)
                        .batchSize(2)
                        .build(),
                testStubWrapper(stub),
                primaryField());
        // the init page holds one row while batchSize is two, forcing radius probes
        iterator.next();

        ArgumentCaptor<SearchRequest> captor = ArgumentCaptor.forClass(SearchRequest.class);
        verify(stub, times(3)).search(captor.capture());
        List<SearchRequest> requests = captor.getAllValues();
        // the initial search runs without a snapshot, subsequent probes carry the session ts
        assertEquals(0L, requests.get(0).getGuaranteeTimestamp());
        assertEquals(100L, requests.get(1).getGuaranteeTimestamp());
        assertEquals(100L, requests.get(2).getGuaranteeTimestamp());
        for (SearchRequest request : requests) {
            // an explicit consistency level must not be clobbered by the default flag
            assertFalse(request.getUseDefaultConsistency());
            assertEquals(ConsistencyLevel.STRONG.getCode(), request.getConsistencyLevelValue());
        }
    }

    @Test
    void searchIteratorOmittedConsistencyLevelFallsBackToCollectionDefault() {
        MilvusServiceGrpc.MilvusServiceBlockingStub stub =
                mock(MilvusServiceGrpc.MilvusServiceBlockingStub.class);
        when(stub.search(any(SearchRequest.class))).thenReturn(searchResults(7L));

        new SearchIterator(
                SearchIteratorReq.builder()
                        .collectionName("test")
                        .vectorFieldName("vector")
                        .metricType(IndexParam.MetricType.L2)
                        .vectors(Collections.singletonList(new FloatVec(Arrays.asList(1.0f, 2.0f))))
                        .batchSize(2)
                        .build(),
                testStubWrapper(stub),
                primaryField());

        ArgumentCaptor<SearchRequest> captor = ArgumentCaptor.forClass(SearchRequest.class);
        verify(stub).search(captor.capture());
        assertTrue(captor.getValue().getUseDefaultConsistency());
    }

    @Test
    void searchIteratorTransmitsNonZeroConsistencyLevelCode() {
        MilvusServiceGrpc.MilvusServiceBlockingStub stub =
                mock(MilvusServiceGrpc.MilvusServiceBlockingStub.class);
        when(stub.search(any(SearchRequest.class))).thenReturn(searchResults(7L));

        new SearchIterator(
                SearchIteratorReq.builder()
                        .collectionName("test")
                        .vectorFieldName("vector")
                        .metricType(IndexParam.MetricType.L2)
                        .vectors(Collections.singletonList(new FloatVec(Arrays.asList(1.0f, 2.0f))))
                        .consistencyLevel(ConsistencyLevel.EVENTUALLY)
                        .batchSize(2)
                        .build(),
                testStubWrapper(stub),
                primaryField());

        ArgumentCaptor<SearchRequest> captor = ArgumentCaptor.forClass(SearchRequest.class);
        verify(stub).search(captor.capture());
        SearchRequest request = captor.getValue();
        assertFalse(request.getUseDefaultConsistency());
        // a non-zero code proves the explicit level itself is transmitted, not just the
        // absence of the default flag (STRONG happens to be the proto default value 0)
        assertEquals(ConsistencyLevel.EVENTUALLY.getCode(), request.getConsistencyLevelValue());
    }

    private static RpcStubWrapper testStubWrapper(
            MilvusServiceGrpc.MilvusServiceBlockingStub stub) {
        return new RpcStubWrapper(stub, 0L, "host:19530", "default");
    }

    private static SearchResults searchResults(Long... ids) {
        SearchResultData.Builder data = SearchResultData.newBuilder()
                .setPrimaryFieldName("id")
                .setNumQueries(1)
                .setTopK(ids.length)
                .addTopks(ids.length)
                .setIds(IDs.newBuilder()
                        .setIntId(LongArray.newBuilder().addAllData(Arrays.asList(ids)).build())
                        .build());
        for (int i = 0; i < ids.length; i++) {
            data.addScores((float) i);
        }
        return SearchResults.newBuilder()
                .setStatus(successStatus())
                .setSessionTs(100L)
                .setResults(data.build())
                .build();
    }

    private static Status successStatus() {
        return Status.newBuilder().setCode(0).build();
    }

    private static CreateCollectionReq.FieldSchema primaryField() {
        return CreateCollectionReq.FieldSchema.builder()
                .name("id")
                .dataType(io.milvus.v2.common.DataType.Int64)
                .isPrimaryKey(true)
                .build();
    }

    private static CreateCollectionReq.FieldSchema varcharPrimaryField() {
        return CreateCollectionReq.FieldSchema.builder()
                .name("pk")
                .dataType(io.milvus.v2.common.DataType.VarChar)
                .isPrimaryKey(true)
                .build();
    }

    private static List<Long> ids(List<QueryResultsWrapper.RowRecord> records) {
        List<Long> ids = new ArrayList<>();
        for (QueryResultsWrapper.RowRecord record : records) {
            ids.add((Long) record.get("id"));
        }
        return ids;
    }

    private static int cacheSize(Object iterator, String cacheIdFieldName)
            throws ReflectiveOperationException {
        Field cacheField = iterator.getClass().getDeclaredField("iteratorCache");
        cacheField.setAccessible(true);
        IteratorCache cache = (IteratorCache) cacheField.get(iterator);

        Field cacheIdField = iterator.getClass().getDeclaredField(cacheIdFieldName);
        cacheIdField.setAccessible(true);
        return cache.size(cacheIdField.getInt(iterator));
    }

    private static long longField(Object object, String fieldName) throws ReflectiveOperationException {
        Field field = object.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        return field.getLong(object);
    }
}
