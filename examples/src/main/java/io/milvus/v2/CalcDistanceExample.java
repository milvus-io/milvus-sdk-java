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

import io.milvus.common.utils.Float16Utils;
import io.milvus.common.utils.JsonUtils;
import io.milvus.orm.iterator.QueryIterator;
import io.milvus.response.QueryResultsWrapper;
import io.milvus.v2.client.ConnectConfig;
import io.milvus.v2.client.MilvusClientV2;
import io.milvus.v2.common.DataType;
import io.milvus.v2.common.IndexParam;
import io.milvus.v2.service.collection.request.AddFieldReq;
import io.milvus.v2.service.collection.request.CreateCollectionReq;
import io.milvus.v2.service.collection.request.DropCollectionReq;
import io.milvus.v2.service.collection.request.LoadCollectionReq;
import io.milvus.v2.service.vector.request.InsertReq;
import io.milvus.v2.service.vector.request.QueryIteratorReq;
import io.milvus.v2.service.vector.request.QueryReq;
import io.milvus.v2.service.vector.response.InsertResp;
import io.milvus.v2.service.vector.response.QueryResp;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * Demonstrates the {@code calc_distance} query param (Milvus server feature
 * replacing the deprecated CalcDistance RPC) on {@code query()} /
 * {@code queryIterator()}, mirroring the C++ SDK example
 * {@code examples/src/v2/calc_distance.cpp}.
 *
 * <p>A single collection carries six vector fields and the example runs
 * {@code calc_distance} on each:
 *
 * <table>
 * <tr><th>Field</th><th>Metric</th><th>Reference form</th></tr>
 * <tr><td>FloatVector</td><td>L2 / COSINE</td><td>float32 array</td></tr>
 * <tr><td>Int8Vector</td><td>L2</td><td>integer array</td></tr>
 * <tr><td>Float16Vector</td><td>L2</td><td>float32 array (rounded server-side)</td></tr>
 * <tr><td>BFloat16Vector</td><td>L2</td><td>float32 array (rounded server-side)</td></tr>
 * <tr><td>BinaryVector</td><td>HAMMING</td><td>byte array (dim/8, 0-255)</td></tr>
 * <tr><td>SparseFloatVector</td><td>IP</td><td>{@code {index: value}} object</td></tr>
 * </table>
 *
 * <p>Also demonstrates the expression-form reference ({@code "vector": "id == 2"},
 * resolved server-side) and a {@code QueryIteratorReq} carrying the same param.
 *
 * <p>Prerequisites:
 * <ul>
 *   <li>A Milvus cluster running the {@code calc_distance} feature. It is only
 *       safe after the <b>whole cluster</b> has been upgraded (milvus-io/milvus#54878).</li>
 *   <li>Local SDK changes must be installed first:
 *       {@code mvn install -Dmaven.test.skip=true} at the repo root (the
 *       example depends on the locally installed {@code milvus-sdk-java}).</li>
 * </ul>
 *
 * <p>The {@code calc_distance} value is always a <b>JSON string</b> (serialized
 * here with {@link JsonUtils#toJson}); the four required fields are
 * {@code metric_type}, {@code field}, {@code vector} and {@code output_name}.
 * The distance column is a synthetic float32 column named {@code output_name}
 * appended to each result row. Do not put NaN/Inf into the reference vector:
 * the server rejects it.
 */
public class CalcDistanceExample {
    private static final String COLLECTION_NAME = "java_sdk_example_calc_distance_v2";

    private static final String ID_FIELD = "id";
    private static final String FLOAT_FIELD = "vec_float";
    private static final String INT8_FIELD = "vec_int8";
    private static final String FP16_FIELD = "vec_fp16";
    private static final String BF16_FIELD = "vec_bf16";
    private static final String BINARY_FIELD = "vec_binary";
    private static final String SPARSE_FIELD = "vec_sparse";
    private static final String DISTANCE_FIELD = "distance";

    private static final int DENSE_DIM = 4;
    private static final int BINARY_DIM = 64; // 8 packed bytes
    private static final int ENTITY_COUNT = 50;

    // deterministic, per-pk vectors so the "reference is the vector of row 2" runs are
    // reproducible and hand-verifiable (identical values to the C++ SDK example)

    private static List<Float> floatVector(long pk) {
        List<Float> vector = new ArrayList<>();
        for (int j = 0; j < DENSE_DIM; ++j) {
            vector.add(0.1f * (pk + j + 1));
        }
        return vector;
    }

    private static byte[] int8Vector(long pk) {
        byte[] vector = new byte[DENSE_DIM];
        for (int j = 0; j < DENSE_DIM; ++j) {
            vector[j] = (byte) ((pk + j + 1) % 20);
        }
        return vector;
    }

    private static byte[] binaryVector(long pk) {
        int byteCount = BINARY_DIM / 8;
        byte[] vector = new byte[byteCount];
        for (int j = 0; j < byteCount; ++j) {
            vector[j] = (byte) ((pk * 13 + j * 7) % 256);
        }
        return vector;
    }

    private static SortedMap<Long, Float> sparseVector(long pk) {
        SortedMap<Long, Float> sparse = new TreeMap<>();
        sparse.put(pk % 8 + 1, 0.2f * (pk % 8 + 1));
        sparse.put(pk % 3 + 9, 0.3f * (pk % 3 + 1));
        return sparse;
    }

    // the Int8Vector reference is an integer array (values here are 0..19)
    private static List<Integer> int8Json(byte[] values) {
        List<Integer> array = new ArrayList<>();
        for (byte value : values) {
            array.add((int) value);
        }
        return array;
    }

    // the BinaryVector reference is an array of byte values 0-255 (length dim/8)
    private static List<Integer> byteJson(byte[] values) {
        List<Integer> array = new ArrayList<>();
        for (byte value : values) {
            array.add(value & 0xFF);
        }
        return array;
    }

    private static String calcDistanceParam(String metricType, String field, Object vector) {
        Map<String, Object> param = new HashMap<>();
        param.put("metric_type", metricType);
        param.put("field", field);
        param.put("vector", vector);
        param.put("output_name", DISTANCE_FIELD);
        return JsonUtils.toJson(param);
    }

    private static void printTitle(String title) {
        System.out.println("\n============================================================");
        System.out.println(title);
        System.out.println("============================================================");
    }

    private static void printCalcDistanceResults(QueryResp response, String title) {
        printTitle(title);
        for (QueryResp.QueryResult result : response.getQueryResults()) {
            Map<String, Object> entity = result.getEntity();
            Object distance = entity.get(DISTANCE_FIELD);
            if (distance == null) {
                System.out.println("  (the '" + DISTANCE_FIELD + "' column is missing: this server does not support calc_distance)");
                return;
            }
            System.out.printf("  {id: %s, distance: %.4f}%n",
                    entity.get(ID_FIELD), ((Number) distance).floatValue());
        }
    }

    private static void prepareCollection(MilvusClientV2 client) {
        client.dropCollection(DropCollectionReq.builder()
                .collectionName(COLLECTION_NAME)
                .build());

        CreateCollectionReq.CollectionSchema schema = CreateCollectionReq.CollectionSchema.builder()
                .build();
        schema.addField(AddFieldReq.builder()
                .fieldName(ID_FIELD)
                .dataType(DataType.Int64)
                .isPrimaryKey(true)
                .autoID(false)
                .build());
        schema.addField(AddFieldReq.builder()
                .fieldName(FLOAT_FIELD)
                .dataType(DataType.FloatVector)
                .dimension(DENSE_DIM)
                .build());
        schema.addField(AddFieldReq.builder()
                .fieldName(INT8_FIELD)
                .dataType(DataType.Int8Vector)
                .dimension(DENSE_DIM)
                .build());
        schema.addField(AddFieldReq.builder()
                .fieldName(FP16_FIELD)
                .dataType(DataType.Float16Vector)
                .dimension(DENSE_DIM)
                .build());
        schema.addField(AddFieldReq.builder()
                .fieldName(BF16_FIELD)
                .dataType(DataType.BFloat16Vector)
                .dimension(DENSE_DIM)
                .build());
        schema.addField(AddFieldReq.builder()
                .fieldName(BINARY_FIELD)
                .dataType(DataType.BinaryVector)
                .dimension(BINARY_DIM)
                .build());
        schema.addField(AddFieldReq.builder()
                .fieldName(SPARSE_FIELD)
                .dataType(DataType.SparseFloatVector)
                .build());

        List<IndexParam> indexParams = new ArrayList<>();
        indexParams.add(IndexParam.builder()
                .fieldName(FLOAT_FIELD)
                .indexType(IndexParam.IndexType.FLAT)
                .metricType(IndexParam.MetricType.L2)
                .build());
        indexParams.add(IndexParam.builder()
                .fieldName(INT8_FIELD)
                .indexType(IndexParam.IndexType.HNSW)
                .metricType(IndexParam.MetricType.L2)
                .build());
        indexParams.add(IndexParam.builder()
                .fieldName(FP16_FIELD)
                .indexType(IndexParam.IndexType.AUTOINDEX)
                .metricType(IndexParam.MetricType.L2)
                .build());
        indexParams.add(IndexParam.builder()
                .fieldName(BF16_FIELD)
                .indexType(IndexParam.IndexType.AUTOINDEX)
                .metricType(IndexParam.MetricType.L2)
                .build());
        indexParams.add(IndexParam.builder()
                .fieldName(BINARY_FIELD)
                .indexType(IndexParam.IndexType.BIN_IVF_FLAT)
                .metricType(IndexParam.MetricType.HAMMING)
                .build());
        indexParams.add(IndexParam.builder()
                .fieldName(SPARSE_FIELD)
                .indexType(IndexParam.IndexType.SPARSE_INVERTED_INDEX)
                .metricType(IndexParam.MetricType.IP)
                .build());

        client.createCollection(CreateCollectionReq.builder()
                .collectionName(COLLECTION_NAME)
                .collectionSchema(schema)
                .indexParams(indexParams)
                .build());
        client.loadCollection(LoadCollectionReq.builder()
                .collectionName(COLLECTION_NAME)
                .build());
        System.out.println("Collection created");
    }

    private static void insertRows(MilvusClientV2 client) {
        com.google.gson.Gson gson = new com.google.gson.Gson();
        List<com.google.gson.JsonObject> rows = new ArrayList<>();
        for (long pk = 0; pk < ENTITY_COUNT; ++pk) {
            com.google.gson.JsonObject row = new com.google.gson.JsonObject();
            row.addProperty(ID_FIELD, pk);
            row.add(FLOAT_FIELD, gson.toJsonTree(floatVector(pk)));
            // Int8Vector/Float16Vector/BFloat16Vector insert as gson.toJsonTree(byte[]) per the
            // InsertReq contract; the int8 values here are 0..19 so the signed bytes are unambiguous
            row.add(INT8_FIELD, gson.toJsonTree(int8Vector(pk)));
            // fp16/bf16 are inserted as dim*2 raw byte payloads; the reference vector in
            // calc_distance stays a float32 array and the rounding happens server-side
            row.add(FP16_FIELD, gson.toJsonTree(Float16Utils.f32VectorToFp16Buffer(floatVector(pk)).array()));
            row.add(BF16_FIELD, gson.toJsonTree(Float16Utils.f32VectorToBf16Buffer(floatVector(pk)).array()));
            // BinaryVector is inserted as a List<Integer> of masked 0-255 byte values (the design
            // doc's "binary as 0-255 ints" form); Gson parses them back into bytes on insert
            row.add(BINARY_FIELD, gson.toJsonTree(byteJson(binaryVector(pk))));
            row.add(SPARSE_FIELD, gson.toJsonTree(sparseVector(pk)));
            rows.add(row);
        }
        InsertResp insertResp = client.insert(InsertReq.builder()
                .collectionName(COLLECTION_NAME)
                .data(rows)
                .build());
        System.out.println(ENTITY_COUNT + " rows inserted");
    }

    private static void runCalcDistance(MilvusClientV2 client, String metricType, String field,
                                        Object vector, String title) {
        Map<String, Object> queryParams = new HashMap<>();
        queryParams.put("calc_distance", calcDistanceParam(metricType, field, vector));
        QueryResp response = client.query(QueryReq.builder()
                .collectionName(COLLECTION_NAME)
                .filter("id >= 0")
                .outputFields(java.util.Collections.singletonList(ID_FIELD))
                .limit(10)
                .queryParams(queryParams)
                .build());
        printCalcDistanceResults(response, title);
    }

    private static boolean calcDistanceExamples(MilvusClientV2 client) {
        // FloatVector with L2 and the vector field also requested, so it stays in the output
        List<Float> referenceFloat = floatVector(2);
        Map<String, Object> l2Params = new HashMap<>();
        l2Params.put("calc_distance", calcDistanceParam("L2", FLOAT_FIELD, referenceFloat));
        QueryResp l2Resp = client.query(QueryReq.builder()
                .collectionName(COLLECTION_NAME)
                .filter("id >= 0")
                .outputFields(java.util.Arrays.asList(ID_FIELD, FLOAT_FIELD))
                .limit(10)
                .queryParams(l2Params)
                .build());
        printCalcDistanceResults(l2Resp, "FloatVector calc_distance L2 (reference is the vector of row 2)");

        // On a server that does not ship the calc_distance feature the query param is silently
        // ignored, so the result carries no distance column; fail with a clear message instead of
        // an NPE when reading it below.
        if (l2Resp.getQueryResults().isEmpty()
                || !l2Resp.getQueryResults().get(0).getEntity().containsKey(DISTANCE_FIELD)) {
            printTitle("calc_distance not supported");
            System.out.println("  The '" + DISTANCE_FIELD + "' column is missing from the query result. This Milvus server does not support the "
                    + "calc_distance feature; make sure the whole cluster is upgraded to a build that ships it (milvus-io/milvus#54878).");
            return false;
        }

        // the COSINE metric reports cosine similarity in [-1, 1], 1 means identical
        runCalcDistance(client, "COSINE", FLOAT_FIELD, referenceFloat,
                "FloatVector calc_distance COSINE (reference is the vector of row 2)");

        // Int8Vector, the reference vector is an integer array
        runCalcDistance(client, "L2", INT8_FIELD, int8Json(int8Vector(2)),
                "Int8Vector calc_distance L2 (reference is the vector of row 2)");

        // Float16Vector/BFloat16Vector, the reference is always a float32 array, rounding happens server-side
        runCalcDistance(client, "L2", FP16_FIELD, referenceFloat,
                "Float16Vector calc_distance L2 (reference is the vector of row 2)");
        runCalcDistance(client, "L2", BF16_FIELD, referenceFloat,
                "BFloat16Vector calc_distance L2 (reference is the vector of row 2)");

        // BinaryVector, the reference is an array of byte values 0-255 (length dim/8)
        runCalcDistance(client, "HAMMING", BINARY_FIELD, byteJson(binaryVector(2)),
                "BinaryVector calc_distance HAMMING (reference is the vector of row 2)");

        // SparseFloatVector, the reference is a {index: value} object
        runCalcDistance(client, "IP", SPARSE_FIELD, sparseVector(2),
                "SparseFloatVector calc_distance IP (reference is the vector of row 2)");

        // expression form: vector is a string selecting exactly one row, resolved server-side
        Map<String, Object> expressionParams = new HashMap<>();
        expressionParams.put("calc_distance", calcDistanceParam("L2", FLOAT_FIELD, "id == 2"));
        QueryResp expressionResp = client.query(QueryReq.builder()
                .collectionName(COLLECTION_NAME)
                .filter("id >= 0")
                .outputFields(java.util.Collections.singletonList(ID_FIELD))
                .limit(10)
                .queryParams(expressionParams)
                .build());
        printCalcDistanceResults(expressionResp, "Expression form (vector: \"id == 2\") on FloatVector L2");
        return true;
    }

    private static boolean iterateCalcDistance(MilvusClientV2 client) {
        Map<String, Object> queryParams = new HashMap<>();
        queryParams.put("calc_distance", calcDistanceParam("L2", FLOAT_FIELD, floatVector(2)));
        QueryIterator queryIterator = client.queryIterator(QueryIteratorReq.builder()
                .collectionName(COLLECTION_NAME)
                .expr("id >= 0")
                .outputFields(java.util.Collections.singletonList(ID_FIELD))
                .batchSize(10)
                .queryParams(queryParams)
                .build());

        printTitle("QueryIterator with calc_distance L2 (reference is the vector of row 2)");
        int pages = 0;
        int totalCount = 0;
        boolean supported = false;
        while (true) {
            List<QueryResultsWrapper.RowRecord> records = queryIterator.next();
            if (records.isEmpty()) {
                System.out.println("query iteration finished");
                break;
            }
            if (!records.get(0).contains(DISTANCE_FIELD)) {
                System.out.println("  The '" + DISTANCE_FIELD + "' column is missing from the iterator page. This Milvus server does not support "
                        + "the calc_distance feature; make sure the whole cluster is upgraded to a build that ships it (milvus-io/milvus#54878).");
                break;
            }
            supported = true;
            pages++;
            totalCount += records.size();
            for (QueryResultsWrapper.RowRecord record : records) {
                System.out.printf("  {id: %s, distance: %.4f}%n",
                        record.get(ID_FIELD), ((Number) record.get(DISTANCE_FIELD)).floatValue());
            }
        }
        queryIterator.close();
        if (supported) {
            System.out.println("Total fetched rows: " + totalCount + " in " + pages + " pages");
            System.out.println("============================================================");
        }
        return supported;
    }

    public static void main(String[] args) throws InterruptedException {
        ConnectConfig config = ConnectConfig.builder()
                .uri("http://localhost:19530")
                .build();
        MilvusClientV2 client = new MilvusClientV2(config);
        boolean supported = false;
        try {
            prepareCollection(client);
            insertRows(client);
            supported = calcDistanceExamples(client);
            if (supported) {
                iterateCalcDistance(client);
            }
            client.dropCollection(DropCollectionReq.builder()
                    .collectionName(COLLECTION_NAME)
                    .build());
        } finally {
            client.close(5L);
        }
        System.out.println(supported ? "All calc_distance examples completed!"
                : "Calc_distance examples skipped: the connected Milvus server does not support the calc_distance feature.");
    }
}
