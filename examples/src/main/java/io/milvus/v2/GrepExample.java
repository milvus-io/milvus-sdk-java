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
import io.milvus.v2.client.ConnectConfig;
import io.milvus.v2.client.MilvusClientV2;
import io.milvus.v2.common.DataType;
import io.milvus.v2.service.collection.request.AddFieldReq;
import io.milvus.v2.service.collection.request.CreateCollectionReq;
import io.milvus.v2.service.collection.request.DropCollectionReq;
import io.milvus.v2.service.collection.request.LoadCollectionReq;
import io.milvus.v2.service.utility.request.FlushReq;
import io.milvus.v2.service.vector.request.GrepReq;
import io.milvus.v2.service.vector.request.InsertReq;
import io.milvus.v2.service.vector.response.InsertResp;
import io.milvus.v2.service.vector.response.QueryResp;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * Matches a Text field with an rg-style grep query via a QueryScan function chain.
 *
 * <p>Requires a Milvus server supporting QueryScan; older servers may ignore the chain.</p>
 */
public class GrepExample {
    private static final MilvusClientV2 client;

    static {
        client = new MilvusClientV2(ConnectConfig.builder()
                .uri("http://localhost:19530")
                .build());
    }

    private static final String COLLECTION_NAME = "java_sdk_example_grep_v2";
    private static final String ID_FIELD = "id";
    private static final String TEXT_FIELD = "body";

    private static void buildCollection() {
        // Drop collection if exists
        client.dropCollection(DropCollectionReq.builder()
                .collectionName(COLLECTION_NAME)
                .build());

        // Create a collection with an int64 primary key and a Text field
        CreateCollectionReq.CollectionSchema collectionSchema = CreateCollectionReq.CollectionSchema.builder()
                .build();
        collectionSchema.addField(AddFieldReq.builder()
                .fieldName(ID_FIELD)
                .dataType(DataType.Int64)
                .isPrimaryKey(true)
                .autoID(false)
                .build());
        collectionSchema.addField(AddFieldReq.builder()
                .fieldName(TEXT_FIELD)
                .dataType(DataType.Text)
                .build());

        client.createCollection(CreateCollectionReq.builder()
                .collectionName(COLLECTION_NAME)
                .collectionSchema(collectionSchema)
                .build());
        System.out.printf("Collection '%s' created%n", COLLECTION_NAME);

        // Load the collection before querying it
        client.loadCollection(LoadCollectionReq.builder()
                .collectionName(COLLECTION_NAME)
                .build());

        // Insert document rows to grep
        List<JsonObject> rows = new ArrayList<>();
        Gson gson = new Gson();
        rows.add(doc(gson, 1L, "Milvus is a vector database built for similarity search."));
        rows.add(doc(gson, 2L, "Milvus stores, indexes and manages billions of vector embeddings."));
        rows.add(doc(gson, 3L, "The Milvus Rust SDK talks to the Milvus server over gRPC."));
        rows.add(doc(gson, 4L, "Scalar filtering narrows the candidate set before vector search."));

        InsertResp insertResp = client.insert(InsertReq.builder()
                .collectionName(COLLECTION_NAME)
                .data(rows)
                .build());
        System.out.printf("%d rows inserted%n", insertResp.getInsertCnt());

        // Flush so the freshly inserted data is queryable
        client.flush(FlushReq.builder()
                .collectionNames(Collections.singletonList(COLLECTION_NAME))
                .build());
    }

    private static JsonObject doc(Gson gson, long id, String text) {
        JsonObject row = new JsonObject();
        row.addProperty(ID_FIELD, id);
        row.addProperty(TEXT_FIELD, text);
        return row;
    }

    private static void printQueryResults(QueryResp queryResp) {
        for (QueryResp.QueryResult result : queryResp.getQueryResults()) {
            System.out.println(result.getEntity());
        }
    }

    private static void grepExamples() {
        // Case-insensitive match for the word "milvus", exported under the default "matches" column
        QueryResp resp = client.grep(GrepReq.builder()
                .collectionName(COLLECTION_NAME)
                .textField(TEXT_FIELD)
                .args("-i -e 'milvus'")
                .outputFields(Arrays.asList(ID_FIELD, TEXT_FIELD))
                .limit(10)
                .build());
        System.out.printf("grep matched %d rows%n", resp.getQueryResults().size());
        printQueryResults(resp);

        // A document-level filter restricts which candidates are scanned
        QueryResp filtered = client.grep(GrepReq.builder()
                .collectionName(COLLECTION_NAME)
                .textField(TEXT_FIELD)
                .args("-i -e 'sdk'")
                .filter(ID_FIELD + " >= 3")
                .limit(10)
                .build());
        System.out.printf("filtered grep matched %d rows%n", filtered.getQueryResults().size());
        printQueryResults(filtered);
    }

    public static void main(String[] args) {
        buildCollection();
        grepExamples();
        client.dropCollection(DropCollectionReq.builder()
                .collectionName(COLLECTION_NAME)
                .build());
        client.close();
    }
}
