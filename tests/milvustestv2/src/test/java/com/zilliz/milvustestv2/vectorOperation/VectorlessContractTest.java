package com.zilliz.milvustestv2.vectorOperation;

import com.google.gson.JsonObject;
import com.zilliz.milvustestv2.common.BaseTest;
import io.milvus.v2.common.ConsistencyLevel;
import io.milvus.v2.common.DataType;
import io.milvus.v2.exception.MilvusClientException;
import io.milvus.v2.service.collection.request.AddFieldReq;
import io.milvus.v2.service.collection.request.CreateCollectionReq;
import io.milvus.v2.service.collection.request.DescribeCollectionReq;
import io.milvus.v2.service.collection.request.DropCollectionReq;
import io.milvus.v2.service.collection.request.GetLoadStateReq;
import io.milvus.v2.service.collection.request.LoadCollectionReq;
import io.milvus.v2.service.vector.request.InsertReq;
import io.milvus.v2.service.vector.request.QueryReq;
import io.milvus.v2.service.vector.request.SearchReq;
import io.milvus.v2.service.vector.request.data.FloatVec;
import io.milvus.v2.service.vector.response.QueryResp;
import org.testng.Assert;
import org.testng.annotations.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.UUID;

public class VectorlessContractTest extends BaseTest {
    @Test(groups = {"Smoke"})
    public void queryScalarFieldsAndRejectVectorSearch() {
        String name = "vectorless_" + UUID.randomUUID().toString().replace("-", "");
        CreateCollectionReq.CollectionSchema schema = CreateCollectionReq.CollectionSchema.builder().build();
        schema.addField(AddFieldReq.builder().fieldName("id").dataType(DataType.Int64)
                .isPrimaryKey(true).autoID(false).build());
        schema.addField(AddFieldReq.builder().fieldName("score").dataType(DataType.Int32).build());
        try {
            milvusClientV2.createCollection(CreateCollectionReq.builder()
                    .collectionName(name).collectionSchema(schema).build());
            Assert.assertTrue(milvusClientV2.describeCollection(DescribeCollectionReq.builder()
                    .collectionName(name).build()).getVectorFieldNames().isEmpty());

            JsonObject row = new JsonObject();
            row.addProperty("id", 7);
            row.addProperty("score", 42);
            Assert.assertEquals(milvusClientV2.insert(InsertReq.builder().collectionName(name)
                    .data(Collections.singletonList(row)).build()).getInsertCnt(), 1L);
            milvusClientV2.loadCollection(LoadCollectionReq.builder().collectionName(name).build());
            Assert.assertTrue(milvusClientV2.getLoadState(GetLoadStateReq.builder().collectionName(name).build()));

            QueryResp count = milvusClientV2.query(QueryReq.builder().collectionName(name).filter("")
                    .outputFields(Collections.singletonList("count(*)"))
                    .consistencyLevel(ConsistencyLevel.STRONG).build());
            Assert.assertEquals(count.getQueryResults().size(), 1);
            Assert.assertEquals(((Number) count.getQueryResults().get(0).getEntity().get("count(*)")).longValue(), 1L);

            MilvusClientException error = Assert.expectThrows(MilvusClientException.class,
                    () -> milvusClientV2.search(SearchReq.builder().collectionName(name)
                            .data(Collections.singletonList(new FloatVec(new float[]{1f, 0f}))).topK(1).build()));
            Assert.assertEquals(error.getServerErrCode(), 1100, error.getMessage());
            Assert.assertTrue(error.getMessage().contains(
                    "collection " + name + " has no vector field, search is not supported"), error.getMessage());

            QueryResp result = milvusClientV2.query(QueryReq.builder().collectionName(name).filter("id == 7")
                    .outputFields(Arrays.asList("id", "score")).consistencyLevel(ConsistencyLevel.STRONG).build());
            Assert.assertEquals(result.getQueryResults().size(), 1);
            Map<String, Object> entity = result.getQueryResults().get(0).getEntity();
            Assert.assertEquals(((Number) entity.get("id")).longValue(), 7L);
            Assert.assertEquals(((Number) entity.get("score")).intValue(), 42);
        } finally {
            milvusClientV2.dropCollection(DropCollectionReq.builder().collectionName(name).build());
        }
    }
}
