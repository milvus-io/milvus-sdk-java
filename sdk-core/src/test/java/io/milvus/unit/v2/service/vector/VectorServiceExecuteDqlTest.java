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

package io.milvus.unit.v2.service.vector;

import io.milvus.grpc.ExecuteDQLRequest;
import io.milvus.grpc.ExecuteDQLResponse;
import io.milvus.grpc.MilvusServiceGrpc;
import io.milvus.grpc.Status;
import io.milvus.v2.exception.ErrorCode;
import io.milvus.v2.exception.MilvusClientException;
import io.milvus.v2.service.vector.VectorService;
import io.milvus.v2.service.vector.request.ExecuteDqlReq;
import io.milvus.v2.service.vector.request.SearchReq;
import io.milvus.v2.service.vector.request.data.FloatVec;
import io.milvus.v2.service.vector.response.ExecuteDqlResp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Tag("unit")
class VectorServiceExecuteDqlTest {

    @Test
    void executeDqlResolvesEmptyDatabaseNameToConnectedDatabase() {
        MilvusServiceGrpc.MilvusServiceBlockingStub stub = mock(MilvusServiceGrpc.MilvusServiceBlockingStub.class);
        when(stub.executeDQL(any())).thenReturn(ExecuteDQLResponse.newBuilder()
                .setStatus(Status.newBuilder().setCode(0).build())
                .addResults(io.milvus.grpc.DQLResult.newBuilder()
                        .setStatus(Status.newBuilder().setCode(0).build())
                        .build())
                .addResults(io.milvus.grpc.DQLResult.newBuilder()
                        .setStatus(Status.newBuilder().setCode(0).build())
                        .build())
                .build());

        VectorService service = new VectorService();
        service.setCurrentDbName("connected");

        List<Float> vectorList = Arrays.asList(1.0f, 2.0f);
        service.executeDql(stub, ExecuteDqlReq.builder()
                .addSearchReq(SearchReq.builder()
                        .collectionName("test")
                        .data(Collections.singletonList(new FloatVec(vectorList)))
                        .limit(10)
                        .build())
                .addSearchReq(SearchReq.builder()
                        .collectionName("test")
                        .databaseName("other")
                        .data(Collections.singletonList(new FloatVec(vectorList)))
                        .limit(10)
                        .build())
                .build());

        ArgumentCaptor<ExecuteDQLRequest> captor = ArgumentCaptor.forClass(ExecuteDQLRequest.class);
        verify(stub).executeDQL(captor.capture());
        ExecuteDQLRequest rpcRequest = captor.getValue();
        Assertions.assertEquals(2, rpcRequest.getRequestsCount());
        // an item without an explicit databaseName resolves to the connected database
        Assertions.assertEquals("connected", rpcRequest.getRequests(0).getSearch().getDbName());
        // an item with an explicit databaseName keeps it
        Assertions.assertEquals("other", rpcRequest.getRequests(1).getSearch().getDbName());
    }

    @Test
    void executeDqlRejectsEmptyBatch() {
        VectorService service = new VectorService();
        MilvusServiceGrpc.MilvusServiceBlockingStub stub = mock(MilvusServiceGrpc.MilvusServiceBlockingStub.class);
        MilvusClientException ex = Assertions.assertThrows(MilvusClientException.class,
                () -> service.executeDql(stub, ExecuteDqlReq.builder().build()));
        Assertions.assertEquals(ErrorCode.INVALID_PARAMS, ex.getErrorCode());
    }

    @Test
    void executeDqlCapturesItemErrorWithNonSuccessErrorCode() {
        // modern path: code==0 but errorCode != Success
        ExecuteDQLResponse response = ExecuteDQLResponse.newBuilder()
                .setStatus(Status.newBuilder().setCode(0).build())
                .addResults(io.milvus.grpc.DQLResult.newBuilder()
                        .setStatus(Status.newBuilder()
                                .setCode(0)
                                .setErrorCode(io.milvus.grpc.ErrorCode.UnexpectedError)
                                .setReason("item failed")
                                .build())
                        .build())
                .build();
        MilvusServiceGrpc.MilvusServiceBlockingStub stub = mock(MilvusServiceGrpc.MilvusServiceBlockingStub.class);
        when(stub.executeDQL(any())).thenReturn(response);

        VectorService service = new VectorService();
        List<Float> vectorList = Arrays.asList(1.0f, 2.0f);
        ExecuteDqlResp resp = service.executeDql(stub, ExecuteDqlReq.builder()
                .addSearchReq(SearchReq.builder()
                        .collectionName("test")
                        .data(Collections.singletonList(new FloatVec(vectorList)))
                        .limit(10)
                        .build())
                .build());

        Assertions.assertFalse(resp.getResults().get(0).isOk());
        Assertions.assertNull(resp.getResults().get(0).getSearchResp());
        Assertions.assertTrue(resp.getResults().get(0).getError().getMessage().contains("item failed"));
    }

    @Test
    void executeDqlCapturesItemWithoutSearchResult() {
        ExecuteDQLResponse response = ExecuteDQLResponse.newBuilder()
                .setStatus(Status.newBuilder().setCode(0).build())
                .addResults(io.milvus.grpc.DQLResult.newBuilder()
                        .setStatus(Status.newBuilder().setCode(0).build())
                        .build())
                .build();
        MilvusServiceGrpc.MilvusServiceBlockingStub stub = mock(MilvusServiceGrpc.MilvusServiceBlockingStub.class);
        when(stub.executeDQL(any())).thenReturn(response);

        VectorService service = new VectorService();
        List<Float> vectorList = Arrays.asList(1.0f, 2.0f);
        ExecuteDqlResp resp = service.executeDql(stub, ExecuteDqlReq.builder()
                .addSearchReq(SearchReq.builder()
                        .collectionName("test")
                        .data(Collections.singletonList(new FloatVec(vectorList)))
                        .limit(10)
                        .build())
                .build());

        Assertions.assertFalse(resp.getResults().get(0).isOk());
        Assertions.assertTrue(resp.getResults().get(0).getError().getMessage().contains("no search result"));
    }

    @Test
    void executeDqlCapturesInnerSearchStatusInsteadOfThrowing() {
        ExecuteDQLResponse response = ExecuteDQLResponse.newBuilder()
                .setStatus(Status.newBuilder().setCode(0).build())
                .addResults(io.milvus.grpc.DQLResult.newBuilder()
                        .setStatus(Status.newBuilder().setCode(0).build())
                        .setSearch(io.milvus.grpc.SearchResults.newBuilder()
                                .setStatus(Status.newBuilder()
                                        .setCode(1)
                                        .setReason("inner search failed")
                                        .build())
                                .build())
                        .build())
                .build();
        MilvusServiceGrpc.MilvusServiceBlockingStub stub = mock(MilvusServiceGrpc.MilvusServiceBlockingStub.class);
        when(stub.executeDQL(any())).thenReturn(response);

        VectorService service = new VectorService();
        List<Float> vectorList = Arrays.asList(1.0f, 2.0f);
        ExecuteDqlResp resp = service.executeDql(stub, ExecuteDqlReq.builder()
                .addSearchReq(SearchReq.builder()
                        .collectionName("test")
                        .data(Collections.singletonList(new FloatVec(vectorList)))
                        .limit(10)
                        .build())
                .build());

        Assertions.assertFalse(resp.getResults().get(0).isOk());
        Assertions.assertNull(resp.getResults().get(0).getSearchResp());
        Assertions.assertTrue(resp.getResults().get(0).getError().getMessage().contains("inner search failed"));
    }

    @Test
    void executeDqlRejectsResultCountMismatch() {
        ExecuteDQLResponse response = ExecuteDQLResponse.newBuilder()
                .setStatus(Status.newBuilder().setCode(0).build())
                .build();
        MilvusServiceGrpc.MilvusServiceBlockingStub stub = mock(MilvusServiceGrpc.MilvusServiceBlockingStub.class);
        when(stub.executeDQL(any())).thenReturn(response);

        VectorService service = new VectorService();
        List<Float> vectorList = Arrays.asList(1.0f, 2.0f);
        MilvusClientException ex = Assertions.assertThrows(MilvusClientException.class,
                () -> service.executeDql(stub, ExecuteDqlReq.builder()
                        .addSearchReq(SearchReq.builder()
                                .collectionName("test")
                                .data(Collections.singletonList(new FloatVec(vectorList)))
                                .limit(10)
                                .build())
                        .build()));
        Assertions.assertEquals(ErrorCode.SERVER_ERROR, ex.getErrorCode());
        Assertions.assertTrue(ex.getMessage().contains("result count mismatch"));
    }

    @Test
    void executeDqlRejectsNegativeBatchParams() {
        Assertions.assertThrows(MilvusClientException.class,
                () -> ExecuteDqlReq.builder().maxConcurrency(-1).build());
        Assertions.assertThrows(MilvusClientException.class,
                () -> ExecuteDqlReq.builder().timeoutMs(-1L).build());
    }

    @Test
    void executeDqlRejectsNullSearchReq() {
        VectorService service = new VectorService();
        MilvusServiceGrpc.MilvusServiceBlockingStub stub = mock(MilvusServiceGrpc.MilvusServiceBlockingStub.class);
        MilvusClientException ex = Assertions.assertThrows(MilvusClientException.class,
                () -> service.executeDql(stub, ExecuteDqlReq.builder()
                        .addSearchReq(null)
                        .build()));
        Assertions.assertEquals(ErrorCode.INVALID_PARAMS, ex.getErrorCode());
        Assertions.assertTrue(ex.getMessage().contains("must not contain null"));
    }

    @Test
    void executeDqlInnerStatusZeroCodeFallsBackToErrorCodeNumber() {
        ExecuteDQLResponse response = ExecuteDQLResponse.newBuilder()
                .setStatus(Status.newBuilder().setCode(0).build())
                .addResults(io.milvus.grpc.DQLResult.newBuilder()
                        .setStatus(Status.newBuilder().setCode(0).build())
                        .setSearch(io.milvus.grpc.SearchResults.newBuilder()
                                .setStatus(Status.newBuilder()
                                        .setCode(0)
                                        .setErrorCode(io.milvus.grpc.ErrorCode.UnexpectedError)
                                        .setReason("inner search failed")
                                        .build())
                                .build())
                        .build())
                .build();
        MilvusServiceGrpc.MilvusServiceBlockingStub stub = mock(MilvusServiceGrpc.MilvusServiceBlockingStub.class);
        when(stub.executeDQL(any())).thenReturn(response);

        VectorService service = new VectorService();
        List<Float> vectorList = Arrays.asList(1.0f, 2.0f);
        ExecuteDqlResp resp = service.executeDql(stub, ExecuteDqlReq.builder()
                .addSearchReq(SearchReq.builder()
                        .collectionName("test")
                        .data(Collections.singletonList(new FloatVec(vectorList)))
                        .limit(10)
                        .build())
                .build());

        Assertions.assertFalse(resp.getResults().get(0).isOk());
        Assertions.assertNull(resp.getResults().get(0).getSearchResp());
        Assertions.assertTrue(resp.getResults().get(0).getError().getMessage().contains("inner search failed"));
        Assertions.assertEquals(io.milvus.grpc.ErrorCode.UnexpectedError.getNumber(),
                resp.getResults().get(0).getError().getServerErrCode());
    }

    @Test
    void executeDqlSettersRejectNegativeBatchParams() {
        ExecuteDqlReq req = ExecuteDqlReq.builder().build();
        Assertions.assertThrows(MilvusClientException.class,
                () -> req.setMaxConcurrency(-1));
        Assertions.assertThrows(MilvusClientException.class,
                () -> req.setTimeoutMs(-1L));
        req.setMaxConcurrency(4);
        req.setTimeoutMs(100L);
        Assertions.assertEquals(4, req.getMaxConcurrency());
        Assertions.assertEquals(100L, req.getTimeoutMs());
    }

    @Test
    void executeDqlRejectsOversizedTimeoutMs() {
        ExecuteDqlReq req = ExecuteDqlReq.builder().build();
        Assertions.assertThrows(MilvusClientException.class,
                () -> req.setTimeoutMs(9_223_372_036_855L));
        Assertions.assertThrows(MilvusClientException.class,
                () -> ExecuteDqlReq.builder().timeoutMs(9_223_372_036_855L).build());
        // the cap itself is accepted
        ExecuteDqlReq ok = ExecuteDqlReq.builder().timeoutMs(9_223_372_036_854L).build();
        Assertions.assertEquals(9_223_372_036_854L, ok.getTimeoutMs());
    }

    @Test
    void executeDqlRoutesClusterIdToEachInnerSearchRequest() {
        ExecuteDQLResponse response = ExecuteDQLResponse.newBuilder()
                .setStatus(Status.newBuilder().setCode(0).build())
                .addResults(io.milvus.grpc.DQLResult.newBuilder()
                        .setStatus(Status.newBuilder().setCode(0).build())
                        .build())
                .build();
        MilvusServiceGrpc.MilvusServiceBlockingStub stub = mock(MilvusServiceGrpc.MilvusServiceBlockingStub.class);
        when(stub.executeDQL(any())).thenReturn(response);

        VectorService service = new VectorService();
        List<Float> vectorList = Arrays.asList(1.0f, 2.0f);
        service.executeDql(stub, ExecuteDqlReq.builder()
                .addSearchReq(SearchReq.builder()
                        .collectionName("test")
                        .data(Collections.singletonList(new FloatVec(vectorList)))
                        .limit(10)
                        .build())
                .build(), "cluster-a");

        ArgumentCaptor<ExecuteDQLRequest> captor = ArgumentCaptor.forClass(ExecuteDQLRequest.class);
        verify(stub).executeDQL(captor.capture());
        Assertions.assertEquals(1, captor.getValue().getRequestsCount());
        io.milvus.grpc.SearchRequest inner = captor.getValue().getRequests(0).getSearch();
        boolean found = inner.getSearchParamsList().stream()
                .anyMatch(kv -> io.milvus.param.Constant.CLUSTER_ID.equals(kv.getKey())
                        && "cluster-a".equals(kv.getValue()));
        Assertions.assertTrue(found, "expected cluster-a on the inner search request");
    }

    @Test
    void executeDqlRespDqlResultRejectsNullSearchResp() {
        Assertions.assertThrows(NullPointerException.class,
                () -> io.milvus.v2.service.vector.response.ExecuteDqlResp.DqlResult.of(
                        (io.milvus.v2.service.vector.response.SearchResp) null));
    }

    @Test
    void executeDqlRespDqlResultRejectsNullError() {
        Assertions.assertThrows(NullPointerException.class,
                () -> io.milvus.v2.service.vector.response.ExecuteDqlResp.DqlResult.of(
                        (MilvusClientException) null));
    }
}
