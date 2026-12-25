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

package io.milvus.v2.utils;

import com.google.protobuf.ByteString;
import io.milvus.common.clientenum.FunctionType;
import io.milvus.common.utils.cache.CollectionTsCache;
import io.milvus.grpc.PlaceholderGroup;
import io.milvus.grpc.PlaceholderType;
import io.milvus.grpc.QueryRequest;
import io.milvus.grpc.SearchRequest;
import io.milvus.v2.common.ConsistencyLevel;
import io.milvus.v2.service.collection.request.CreateCollectionReq;
import io.milvus.v2.service.vector.request.AnnSearchReq;
import io.milvus.v2.service.vector.request.FunctionScore;
import io.milvus.v2.service.vector.request.QueryReq;
import io.milvus.v2.service.vector.request.SearchReq;
import io.milvus.v2.service.vector.request.data.EmbeddedText;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;

class VectorUtilsTest {
    private final CollectionTsCache timestampCache = CollectionTsCache.getInstance();

    @BeforeEach
    @AfterEach
    void clearTimestampCache() {
        timestampCache.clear();
    }

    @Test
    void conversionUsesOnlyItsConfiguredEndpoint() {
        timestampCache.set("host-a:19530", "db", "coll", 100L);
        timestampCache.set("host-b:19530", "db", "coll", 200L);
        timestampCache.set("host-c:19530", "other-db", "coll", 300L);

        VectorUtils endpointlessUtils = new VectorUtils();
        QueryRequest sessionRequest = endpointlessUtils.ConvertToGrpcQueryRequest(QueryReq.builder()
                .databaseName("db")
                .collectionName("coll")
                .consistencyLevel(ConsistencyLevel.SESSION)
                .build());
        QueryRequest defaultConsistencyRequest = endpointlessUtils.ConvertToGrpcQueryRequest(QueryReq.builder()
                .databaseName("db")
                .collectionName("coll")
                .build());

        VectorUtils endpointUtils = new VectorUtils();
        endpointUtils.setEndpoint("host-a:19530");
        endpointUtils.setCurrentDbName("db");
        QueryRequest endpointRequest = endpointUtils.ConvertToGrpcQueryRequest(QueryReq.builder()
                .collectionName("coll")
                .consistencyLevel(ConsistencyLevel.SESSION)
                .build());

        assertEquals(1L, sessionRequest.getGuaranteeTimestamp());
        assertEquals(1L, defaultConsistencyRequest.getGuaranteeTimestamp());
        assertEquals(100L, endpointRequest.getGuaranteeTimestamp());
    }

    @Test
    void convertsFunctionWithNullParamsAsEmptyMap() {
        CreateCollectionReq.Function function = CreateCollectionReq.Function.builder()
                .name("reranker")
                .functionType(FunctionType.RERANK)
                .params(null)
                .build();

        SearchRequest request = new VectorUtils().ConvertToGrpcSearchRequest(SearchReq.builder()
                .collectionName("coll")
                .ids(Collections.singletonList(1L))
                .functionScore(FunctionScore.builder().addFunction(function).build())
                .build());

        assertEquals(0, request.getFunctionScore().getFunctions(0).getParamsCount());
    }

    @Test
    void queryUsesDefaultConsistencyWhenConsistencyLevelNull() {
        QueryRequest request = new VectorUtils().ConvertToGrpcQueryRequest(QueryReq.builder()
                .collectionName("coll")
                .filter("id > 0")
                .build());
        assertEquals(true, request.getUseDefaultConsistency());
        assertEquals(1L, request.getGuaranteeTimestamp());
    }

    @Test
    void querySetsConsistencyLevelWhenProvided() {
        QueryRequest request = new VectorUtils().ConvertToGrpcQueryRequest(QueryReq.builder()
                .collectionName("coll")
                .filter("id > 0")
                .consistencyLevel(ConsistencyLevel.STRONG)
                .build());
        assertEquals(false, request.getUseDefaultConsistency());
        assertEquals(ConsistencyLevel.STRONG.getCode(), request.getConsistencyLevelValue());
        assertEquals(0L, request.getGuaranteeTimestamp());
    }

    @Test
    void querySessionConsistencyUsesCachedTimestamp() {
        CollectionTsCache.getInstance().set("host-a:19530", "db", "coll", 200L);
        VectorUtils utils = new VectorUtils();
        utils.setEndpoint("host-a:19530");
        utils.setCurrentDbName("db");
        QueryRequest request = utils.ConvertToGrpcQueryRequest(QueryReq.builder()
                .collectionName("coll")
                .consistencyLevel(ConsistencyLevel.SESSION)
                .build());
        assertEquals(200L, request.getGuaranteeTimestamp());
    }

    @Test
    void getExprByIdEscapesQuotesAndBackslashes() {
        assertEquals("id in [\"a\\\"b\",\"a\\\\b\"]",
                new VectorUtils().getExprById("id", Arrays.asList("a\"b", "a\\b")));
    }

    @Test
    void getExprByIdEscapesControlCharacters() {
        assertEquals("id in [\"line\\nbreak\",\"line\\rbreak\",\"\\t\\b\\f\"]",
                new VectorUtils().getExprById("id", Arrays.asList("line\nbreak", "line\rbreak", "\t\b\f")));
    }

    @Test
    void getExprByIdPreservesUnicodeAndNumericStrings() {
        assertEquals("id in [\"中文\",\"42\"]",
                new VectorUtils().getExprById("id", Arrays.asList("中文", "42")));
    }

    @Test
    void embeddedTextPlaceholderEncodedAsUtf8() {
        EmbeddedText text = new EmbeddedText("中文分词 café 🌍");
        SearchRequest request = VectorUtils.convertAnnSearchParam(AnnSearchReq.builder()
                .vectorFieldName("text_vec")
                .vectors(Collections.singletonList(text))
                .topK(10)
                .metricType(io.milvus.v2.common.IndexParam.MetricType.COSINE)
                .build(), ConsistencyLevel.STRONG);

        PlaceholderGroup group;
        try {
            group = PlaceholderGroup.parseFrom(request.getPlaceholderGroup());
        } catch (Exception e) {
            throw new AssertionError("Failed to parse placeholder group", e);
        }
        assertEquals(1, group.getPlaceholdersCount());
        assertEquals(PlaceholderType.VarChar, group.getPlaceholders(0).getType());
        assertEquals(1, group.getPlaceholders(0).getValuesCount());
        assertEquals(ByteString.copyFromUtf8("中文分词 café 🌍"),
                group.getPlaceholders(0).getValues(0));
    }
}
