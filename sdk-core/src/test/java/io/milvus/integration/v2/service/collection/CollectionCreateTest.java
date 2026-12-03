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

package io.milvus.integration.v2.service.collection;

import io.milvus.grpc.CollectionSchema;
import io.milvus.grpc.CreateCollectionRequest;
import io.milvus.grpc.FieldSchema;
import io.milvus.grpc.KeyValuePair;
import io.milvus.grpc.TypeSchema;
import io.milvus.support.v2.BaseTest;
import io.milvus.v2.common.DataType;
import io.milvus.v2.common.IndexParam;
import io.milvus.v2.exception.MilvusClientException;
import io.milvus.v2.service.collection.request.*;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.verify;

@Tag("integration")
class CollectionCreateTest extends BaseTest {

    @Test
    void testCreateCollectionPreservesNestedArraySchema() throws Exception {
        TypeSchema typeSchema = TypeSchema.newBuilder()
                .setArrayElement(TypeSchema.newBuilder()
                        .setArrayElement(TypeSchema.newBuilder().setLeafType(io.milvus.grpc.DataType.Float))
                        .addTypeParams(KeyValuePair.newBuilder().setKey("max_capacity").setValue("4")))
                .addTypeParams(KeyValuePair.newBuilder().setKey("max_capacity").setValue("16"))
                .build();
        CreateCollectionReq.CollectionSchema schema = CreateCollectionReq.CollectionSchema.builder().build();
        schema.addField(AddFieldReq.builder().fieldName("id").dataType(DataType.Int64)
                .isPrimaryKey(true).build());
        schema.addField(AddFieldReq.builder().fieldName("vector").dataType(DataType.FloatVector)
                .dimension(2).build());
        schema.addField(AddFieldReq.builder().fieldName("bounding_box").dataType(DataType.Array)
                .elementType(DataType.Array).maxCapacity(16).typeSchema(typeSchema).build());
        client_v2.createCollection(CreateCollectionReq.builder()
                .collectionName("nested_arrays").collectionSchema(schema).build());
        ArgumentCaptor<CreateCollectionRequest> captor = ArgumentCaptor.forClass(CreateCollectionRequest.class);
        verify(blockingStub).createCollection(captor.capture());
        CollectionSchema wire = CollectionSchema.parseFrom(captor.getValue().getSchema());
        FieldSchema boundingBox = wire.getFieldsList().stream()
                .filter(field -> "bounding_box".equals(field.getName())).findFirst().get();
        Assertions.assertEquals(typeSchema, boundingBox.getTypeSchema());
    }

    @Test
    void testCreateCollection() {
        CreateCollectionReq req = CreateCollectionReq.builder()
                .collectionName("test2")
                .dimension(2)
                .build();
        client_v2.createCollection(req);
    }

    @Test
    void testCreateCollectionFastPathPropagatesPropertiesAndNumPartitions() {
        Map<String, String> properties = new HashMap<>();
        properties.put("key1", "value1");
        CreateCollectionReq req = CreateCollectionReq.builder()
                .collectionName("test2")
                .dimension(2)
                .properties(properties)
                .numPartitions(5)
                .build();
        client_v2.createCollection(req);

        ArgumentCaptor<CreateCollectionRequest> captor =
                ArgumentCaptor.forClass(CreateCollectionRequest.class);
        verify(blockingStub).createCollection(captor.capture());
        CreateCollectionRequest rpcRequest = captor.getValue();

        Assertions.assertEquals(5, rpcRequest.getNumPartitions());
        Assertions.assertTrue(rpcRequest.getPropertiesList().stream()
                .anyMatch(kv -> kv.getKey().equals("key1") && kv.getValue().equals("value1")));
    }

    @Test
    void testEnableDynamicSchema() {
        CreateCollectionReq req = CreateCollectionReq.builder()
                .collectionName("test2")
                .dimension(2)
                .enableDynamicField(false)
                .build();
        Assertions.assertFalse(req.getEnableDynamicField());

        CreateCollectionReq.CollectionSchema collectionSchema = CreateCollectionReq.CollectionSchema.builder()
                .enableDynamicField(true)
                .build();
        collectionSchema
                .addField(AddFieldReq.builder().fieldName("id").dataType(DataType.Int64).isPrimaryKey(Boolean.TRUE).build())
                .addField(AddFieldReq.builder().fieldName("vector").dataType(DataType.FloatVector).dimension(2).build());

        req = CreateCollectionReq.builder()
                .collectionName("test")
                .collectionSchema(collectionSchema)
                .build();
        Assertions.assertTrue(req.getEnableDynamicField());
        Assertions.assertTrue(req.getCollectionSchema().isEnableDynamicField());

        assertThrows(MilvusClientException.class, () -> CreateCollectionReq.builder()
                .collectionName("test")
                .enableDynamicField(false)
                .collectionSchema(collectionSchema)
                .build()
        );

        assertThrows(MilvusClientException.class, () -> CreateCollectionReq.builder()
                .collectionName("test")
                .collectionSchema(collectionSchema)
                .enableDynamicField(false)
                .build()
        );
    }

    @Test
    void testCreateCollectionWithSchema() {

        CreateCollectionReq.CollectionSchema collectionSchema = CreateCollectionReq.CollectionSchema.builder()
                .build();
        collectionSchema
                .addField(AddFieldReq.builder().fieldName("id").dataType(DataType.Int64).isPrimaryKey(Boolean.TRUE).build())
                .addField(AddFieldReq.builder().fieldName("vector").dataType(DataType.FloatVector).dimension(2).build())
                .addField(AddFieldReq.builder().fieldName("description").dataType(DataType.VarChar).maxLength(64).build());

        IndexParam indexParam = IndexParam.builder()
                .fieldName("vector")
                .metricType(IndexParam.MetricType.L2)
                .build();
        IndexParam indexParam2 = IndexParam.builder()
                .fieldName("description")
                .indexType(IndexParam.IndexType.INVERTED)
                .build();


        CreateCollectionReq request = CreateCollectionReq.builder()
                .collectionName("test")
                .collectionSchema(collectionSchema)
                .indexParams(Arrays.asList(indexParam, indexParam2))
                .indexParam(IndexParam.builder()
                        .fieldName("id")
                        .indexType(IndexParam.IndexType.INVERTED)
                        .build()
                )
                .build();
        client_v2.createCollection(request);

        AlterCollectionReq req = AlterCollectionReq.builder()
                .collectionName("test")
                .property("prop", "val")
                .build();
        assertEquals("val", req.getProperties().get("prop"));
    }
}
