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

package io.milvus.v2;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import io.milvus.v1.CommonUtils;
import io.milvus.v2.client.ConnectConfig;
import io.milvus.v2.client.MilvusClientV2;
import io.milvus.v2.common.ConsistencyLevel;
import io.milvus.v2.common.DataType;
import io.milvus.v2.common.IndexParam;
import io.milvus.v2.service.collection.request.AddFieldReq;
import io.milvus.v2.service.collection.request.CreateCollectionReq;
import io.milvus.v2.service.collection.request.DropCollectionReq;
import io.milvus.v2.service.collection.request.LoadCollectionReq;
import io.milvus.v2.service.utility.request.FlushReq;
import io.milvus.v2.service.vector.request.ExecuteDqlReq;
import io.milvus.v2.service.vector.request.InsertReq;
import io.milvus.v2.service.vector.request.SearchReq;
import io.milvus.v2.service.vector.request.data.FloatVec;
import io.milvus.v2.service.vector.response.ExecuteDqlResp;
import io.milvus.v2.service.vector.response.InsertResp;
import io.milvus.v2.service.vector.response.SearchResp;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class ExecuteDqlExample {
    private static final MilvusClientV2 client;

    static {
        client = new MilvusClientV2(ConnectConfig.builder()
                .uri("http://localhost:19530")
                .build());
    }

    private static final String COLLECTION_NAME = "java_sdk_example_execute_dql_v2";
    private static final String ID_FIELD = "id";
    private static final String VECTOR_FIELD = "vector";
    private static final Integer VECTOR_DIM = 128;

    private static void buildCollection() {
        // Drop collection if exists
        client.dropCollection(DropCollectionReq.builder()
                .collectionName(COLLECTION_NAME)
                .build());

        // Create a collection with an int64 primary key and a float vector field
        CreateCollectionReq.CollectionSchema collectionSchema = CreateCollectionReq.CollectionSchema.builder()
                .build();
        collectionSchema.addField(AddFieldReq.builder()
                .fieldName(ID_FIELD)
                .dataType(DataType.Int64)
                .isPrimaryKey(true)
                .autoID(false)
                .build());
        collectionSchema.addField(AddFieldReq.builder()
                .fieldName(VECTOR_FIELD)
                .dataType(DataType.FloatVector)
                .dimension(VECTOR_DIM)
                .build());

        List<IndexParam> indexes = Collections.singletonList(IndexParam.builder()
                .fieldName(VECTOR_FIELD)
                .indexType(IndexParam.IndexType.FLAT)
                .metricType(IndexParam.MetricType.COSINE)
                .build());

        client.createCollection(CreateCollectionReq.builder()
                .collectionName(COLLECTION_NAME)
                .collectionSchema(collectionSchema)
                .indexParams(indexes)
                .build());
        System.out.printf("Collection '%s' created%n", COLLECTION_NAME);

        // Load the collection before searching it
        client.loadCollection(LoadCollectionReq.builder()
                .collectionName(COLLECTION_NAME)
                .build());

        // Insert rows
        long rowCount = 10L;
        List<JsonObject> rows = new ArrayList<>();
        Gson gson = new Gson();
        for (long i = 0L; i < rowCount; i++) {
            JsonObject row = new JsonObject();
            row.addProperty(ID_FIELD, i);
            row.add(VECTOR_FIELD, gson.toJsonTree(CommonUtils.generateFloatVector(VECTOR_DIM)));
            rows.add(row);
        }
        InsertResp insertResp = client.insert(InsertReq.builder()
                .collectionName(COLLECTION_NAME)
                .data(rows)
                .build());
        System.out.printf("%d rows inserted%n", insertResp.getInsertCnt());

        // Flush so the freshly inserted data is searchable
        client.flush(FlushReq.builder()
                .collectionNames(Collections.singletonList(COLLECTION_NAME))
                .build());
    }

    private static void executeDqlBatch() {
        // Build two independent search requests executed in a single ExecuteDQL RPC
        SearchReq searchA = SearchReq.builder()
                .collectionName(COLLECTION_NAME)
                .annsField(VECTOR_FIELD)
                .data(Collections.singletonList(new FloatVec(CommonUtils.generateFloatVector(VECTOR_DIM))))
                .limit(2)
                .outputFields(Collections.singletonList(ID_FIELD))
                .consistencyLevel(ConsistencyLevel.STRONG)
                .build();

        SearchReq searchB = SearchReq.builder()
                .collectionName(COLLECTION_NAME)
                .annsField(VECTOR_FIELD)
                .data(Collections.singletonList(new FloatVec(CommonUtils.generateFloatVector(VECTOR_DIM))))
                .limit(2)
                .outputFields(Collections.singletonList(ID_FIELD))
                .consistencyLevel(ConsistencyLevel.STRONG)
                .build();

        ExecuteDqlResp resp = client.executeDql(ExecuteDqlReq.builder()
                .addSearchReq(searchA)
                .addSearchReq(searchB)
                .maxConcurrency(2)
                .timeoutMs(30000L)
                .build());

        System.out.println("\nExecuteDQL batch results:");
        List<ExecuteDqlResp.DqlResult> results = resp.getResults();
        for (int i = 0; i < results.size(); i++) {
            ExecuteDqlResp.DqlResult item = results.get(i);
            if (!item.isOk()) {
                System.out.printf("item %d failed: %s%n", i, item.getError().getMessage());
                continue;
            }
            List<SearchResp.SearchResult> hits = item.getSearchResp().getSearchResults().get(0);
            System.out.printf("item %d returned %d results%n", i, hits.size());
            for (SearchResp.SearchResult hit : hits) {
                System.out.printf("\t%s%n", hit.getEntity());
            }
        }
    }

    public static void main(String[] args) {
        buildCollection();
        executeDqlBatch();
        client.close();
    }
}
