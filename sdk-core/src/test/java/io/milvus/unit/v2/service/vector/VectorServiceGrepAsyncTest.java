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

import io.milvus.grpc.QueryResults;
import io.milvus.v2.service.vector.VectorService;
import io.milvus.v2.service.vector.request.GrepReq;
import io.milvus.v2.utils.RpcUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Tag("unit")
class VectorServiceGrepAsyncTest {

    @Test
    void grepAsyncReturnsFailedFutureOnInvalidRequestInsteadOfThrowing() throws Exception {
        VectorService service = new VectorService();
        GrepReq invalid = GrepReq.builder()
                .collectionName("book")
                .textField("")
                .args("-e 'timeout'")
                .build();

        CompletableFuture<?> future = service.grepAsync(() -> {
            throw new AssertionError("stub must not be invoked for invalid input");
        }, invalid, null, null);

        Assertions.assertNotNull(future);
        Assertions.assertTrue(future.isCompletedExceptionally());
        try {
            future.join();
            Assertions.fail("expected the future to complete exceptionally");
        } catch (CompletionException e) {
            Assertions.assertTrue(e.getCause() instanceof io.milvus.v2.exception.MilvusClientException);
        }
    }

    @Test
    void grepAsyncReturnsFailedFutureWhenMatchFieldEqualsTextField() throws Exception {
        VectorService service = new VectorService();
        GrepReq invalid = GrepReq.builder()
                .collectionName("book")
                .textField("content")
                .args("-e 'timeout'")
                .matchField("content")
                .build();

        CompletableFuture<?> future = service.grepAsync(() -> {
            throw new AssertionError("stub must not be invoked for invalid input");
        }, invalid, null, null);

        Assertions.assertNotNull(future);
        Assertions.assertTrue(future.isCompletedExceptionally());
        try {
            future.join();
            Assertions.fail("expected the future to complete exceptionally");
        } catch (CompletionException e) {
            Assertions.assertTrue(e.getCause() instanceof io.milvus.v2.exception.MilvusClientException);
            Assertions.assertTrue(e.getCause().getMessage().contains("must not be the same"));
        }
    }

    @Test
    void grepAsyncHappyPathResolvesThroughFutureStub() throws Exception {
        io.milvus.grpc.MilvusServiceGrpc.MilvusServiceFutureStub futureStub =
                mock(io.milvus.grpc.MilvusServiceGrpc.MilvusServiceFutureStub.class);
        when(futureStub.query(any())).thenReturn(com.google.common.util.concurrent.Futures.immediateFuture(
                QueryResults.newBuilder().setStatus(io.milvus.grpc.Status.newBuilder().setCode(0).build()).build()));
        when(futureStub.withDeadlineAfter(any(Long.class), any(java.util.concurrent.TimeUnit.class)))
                .thenReturn(futureStub);
        when(futureStub.withOption(any(io.grpc.CallOptions.Key.class), any())).thenReturn(futureStub);

        VectorService service = new VectorService();
        GrepReq valid = GrepReq.builder()
                .collectionName("book")
                .textField("content")
                .args("-e 'timeout'")
                .build();

        CompletableFuture<?> future = service.grepAsync(() -> futureStub, valid, null, new RpcUtils());

        Assertions.assertNotNull(future);
        io.milvus.v2.service.vector.response.QueryResp resp =
                (io.milvus.v2.service.vector.response.QueryResp) future.get();
        Assertions.assertNotNull(resp);
        verify(futureStub).query(any(io.milvus.grpc.QueryRequest.class));
    }
}
