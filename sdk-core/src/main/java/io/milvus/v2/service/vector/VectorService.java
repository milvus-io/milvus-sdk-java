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

package io.milvus.v2.service.vector;

import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.protobuf.ByteString;
import io.milvus.common.utils.JsonUtils;
import io.milvus.common.utils.cache.SchemaCache;
import io.milvus.grpc.*;
import io.milvus.orm.iterator.QueryIterator;
import io.milvus.orm.iterator.RpcStubWrapper;
import io.milvus.orm.iterator.SearchIterator;
import io.milvus.orm.iterator.SearchIteratorV2;
import io.milvus.param.Constant;
import io.milvus.v2.exception.DataNotMatchException;
import io.milvus.v2.exception.ErrorCode;
import io.milvus.v2.exception.MilvusClientException;

import static io.milvus.param.Constant.MAX_BATCH_SIZE;
import io.milvus.v2.service.BaseService;
import io.milvus.v2.service.collection.request.CreateCollectionReq;
import io.milvus.v2.service.collection.response.DescribeCollectionResp;
import io.milvus.v2.service.vector.request.*;
import io.milvus.v2.service.vector.response.*;
import io.milvus.v2.utils.DataUtils;
import io.milvus.v2.utils.RpcUtils;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Service for vector operations, such as insert, upsert, search, hybrid search, query, get,
 * delete, and iterators.
 */


public class VectorService extends BaseService {
    Logger logger = LoggerFactory.getLogger(VectorService.class);
    private DescribeCollectionResponse describeCollection(MilvusServiceGrpc.MilvusServiceBlockingStub blockingStub,
                                                          String dbName, String collectionName) {
        String title = String.format("Describe collection '%s' in database: '%s'", collectionName, dbName);
        DescribeCollectionRequest.Builder builder = DescribeCollectionRequest.newBuilder()
                .setCollectionName(collectionName);
        if (StringUtils.isNotEmpty(dbName)) {
            builder.setDbName(dbName);
        }
        DescribeCollectionResponse response = blockingStub.describeCollection(builder.build());
        rpcUtils.handleResponse(title, response.getStatus());
        return response;
    }

    private CompletableFuture<DescribeCollectionResponse> describeCollection(
            MilvusServiceGrpc.MilvusServiceFutureStub futureStub,
            String dbName, String collectionName) {
        String title = String.format("Describe collection '%s' in database: '%s'", collectionName, dbName);
        DescribeCollectionRequest.Builder builder = DescribeCollectionRequest.newBuilder()
                .setCollectionName(collectionName);
        if (StringUtils.isNotEmpty(dbName)) {
            builder.setDbName(dbName);
        }
        return transformFuture(futureStub.describeCollection(builder.build()), response -> {
            rpcUtils.handleResponse(title, response.getStatus());
            return response;
        });
    }

    /**
     * Returns the cached collection schema when available, loading and caching it otherwise.
     * Insert/upsert callers may force a refresh when request construction indicates that the
     * cached schema is stale, and invalidate it when the server returns SchemaMismatch. Other
     * server errors preserve the cached schema.
     */
    private DescribeCollectionResponse getCollectionInfo(MilvusServiceGrpc.MilvusServiceBlockingStub blockingStub,
                                                         String databaseName, String collectionName, boolean forceUpdate) {
        String dbName = actualDbName(databaseName);
        return SchemaCache.getInstance().getOrLoad(getEndpoint(), dbName, collectionName, forceUpdate, this,
                () -> describeCollection(blockingStub, dbName, collectionName));
    }

    private CompletableFuture<DescribeCollectionResponse> getCollectionInfoAsync(
            MilvusServiceGrpc.MilvusServiceFutureStub futureStub,
            String databaseName, String collectionName, boolean forceUpdate) {
        String dbName = actualDbName(databaseName);
        return SchemaCache.getInstance().getOrLoadAsync(
                getEndpoint(), dbName, collectionName, forceUpdate, this,
                () -> describeCollection(futureStub, dbName, collectionName));
    }

    private InsertRequest buildInsertRequest(InsertReq request, DescribeCollectionResponse descResp) {
        DataUtils.InsertBuilderWrapper requestBuilder = new DataUtils.InsertBuilderWrapper();
        DescribeCollectionResp descColl = convertUtils.convertDescCollectionResp(descResp);
        InsertRequest rpcRequest = requestBuilder.convertGrpcInsertRequest(request, descColl);
        return rpcRequest.toBuilder().setSchemaTimestamp(descResp.getUpdateTimestamp()).build();
    }

    /**
     * Inserts entities into the specified collection.
     *
     * @param blockingStub the gRPC blocking stub
     * @param request the insert request
     * @return the insert response
     */


    public InsertResp insert(MilvusServiceGrpc.MilvusServiceBlockingStub blockingStub, InsertReq request) {
        // A null data list is a programming error: reject it before issuing any RPC.
        if (request.getData() == null) {
            throw new MilvusClientException(ErrorCode.INVALID_PARAMS, "Insert data cannot be null");
        }
        // An empty data list is a no-op: return an empty result without issuing the RPC
        // (aligned with pymilvus, which short-circuits empty data to an empty insert result).
        if (request.getData().isEmpty()) {
            return InsertResp.builder()
                    .InsertCnt(0L)
                    .primaryKeys(new ArrayList<>())
                    .cost(0L)
                    .build();
        }
        return insert(blockingStub, request, true);
    }

    private InsertResp insert(MilvusServiceGrpc.MilvusServiceBlockingStub blockingStub, InsertReq request,
                              boolean allowRetry) {
        String dbName = request.getDatabaseName();
        String collectionName = request.getCollectionName();
        String title = String.format("Insert to collection: '%s' in database: '%s'", collectionName, dbName);

        DescribeCollectionResponse descResp = getCollectionInfo(blockingStub, dbName, collectionName, false);

        // To handle this bug: https://github.com/milvus-io/milvus/issues/41688
        // if the collection is already recreated, some schema might be changed, the buildInsertRequest()
        // could not convert the InsertRequest with the old collectionDesc, we need to update the
        // collectionDesc and call buildInsertRequest() again.
        InsertRequest rpcRequest;
        try {
            rpcRequest = buildInsertRequest(request, descResp);
        } catch (DataNotMatchException ignored) {
            descResp = getCollectionInfo(blockingStub, dbName, collectionName, true);
            rpcRequest = buildInsertRequest(request, descResp);
        }

        // If there are multiple clients, the client_A repeatedly do insert, the client_B changes
        // the collection schema. The server might return a special error code "SchemaMismatch".
        // If the client_A gets this special error code, it needs to update the collectionDesc and
        // call insert() again.
        MutationResult response = blockingStub.insert(rpcRequest);
        if (response.getStatus().getErrorCode() == io.milvus.grpc.ErrorCode.SchemaMismatch) {
            invalidateSchemaCache(dbName, collectionName);
            if (allowRetry) {
                return insert(blockingStub, request, false);
            }
        }

        rpcUtils.handleResponse(title, response.getStatus());

        // update the last write timestamp for SESSION consistency
        updateTsCache(dbName, collectionName, response.getTimestamp());

        // handle integer pk or string pk
        List<Object> ids = new ArrayList<>();
        if (response.getIDs().hasIntId()) {
            ids = new ArrayList<>(response.getIDs().getIntId().getDataList());
        } else if (response.getIDs().hasStrId()) {
            ids = new ArrayList<>(response.getIDs().getStrId().getDataList());
        }
        return InsertResp.builder()
                .InsertCnt(response.getInsertCnt())
                .primaryKeys(ids)
                .cost(getCost(response.getStatus()))
                .build();
    }

    private UpsertRequest buildUpsertRequest(UpsertReq request, DescribeCollectionResponse descResp) {
        DataUtils.InsertBuilderWrapper requestBuilder = new DataUtils.InsertBuilderWrapper();
        DescribeCollectionResp descColl = convertUtils.convertDescCollectionResp(descResp);
        UpsertRequest rpcRequest = requestBuilder.convertGrpcUpsertRequest(request, descColl);
        return rpcRequest.toBuilder().setSchemaTimestamp(descResp.getUpdateTimestamp()).build();
    }

    /**
     * Upserts entities into the specified collection, inserting or updating them by primary key.
     *
     * @param blockingStub the gRPC blocking stub
     * @param request the upsert request
     * @return the upsert response
     */


    public UpsertResp upsert(MilvusServiceGrpc.MilvusServiceBlockingStub blockingStub, UpsertReq request) {
        // A null data list is a programming error: reject it before issuing any RPC.
        if (request.getData() == null) {
            throw new MilvusClientException(ErrorCode.INVALID_PARAMS, "Upsert data cannot be null");
        }
        // An empty data list is a no-op: return an empty result without issuing the RPC
        // (aligned with pymilvus, which short-circuits empty data to an empty upsert result).
        if (request.getData().isEmpty()) {
            return UpsertResp.builder()
                    .upsertCnt(0L)
                    .primaryKeys(new ArrayList<>())
                    .cost(0L)
                    .succIndex(new ArrayList<>())
                    .build();
        }
        return upsert(blockingStub, request, true);
    }

    private UpsertResp upsert(MilvusServiceGrpc.MilvusServiceBlockingStub blockingStub, UpsertReq request,
                              boolean allowRetry) {
        String dbName = request.getDatabaseName();
        String collectionName = request.getCollectionName();
        String title = String.format("Upsert to collection: '%s' in database: '%s'", collectionName, dbName);

        DescribeCollectionResponse descResp = getCollectionInfo(blockingStub, dbName, collectionName, false);

        // To handle this bug: https://github.com/milvus-io/milvus/issues/41688
        // if the collection is already recreated, some schema might be changed, the buildUpsertRequest()
        // could not convert the UpsertRequest with the old collectionDesc, we need to update the
        // collectionDesc and call buildUpsertRequest() again.
        UpsertRequest rpcRequest;
        try {
            rpcRequest = buildUpsertRequest(request, descResp);
        } catch (DataNotMatchException ignored) {
            descResp = getCollectionInfo(blockingStub, dbName, collectionName, true);
            rpcRequest = buildUpsertRequest(request, descResp);
        }

        // If there are multiple clients, the client_A repeatedly do upsert, the client_B changes
        // the collection schema. The server might return a special error code "SchemaMismatch".
        // If the client_A gets this special error code, it needs to update the collectionDesc and
        // call upsert() again.
        MutationResult response = blockingStub.upsert(rpcRequest);
        if (response.getStatus().getErrorCode() == io.milvus.grpc.ErrorCode.SchemaMismatch) {
            invalidateSchemaCache(dbName, collectionName);
            if (allowRetry) {
                return upsert(blockingStub, request, false);
            }
        }

        rpcUtils.handleResponse(title, response.getStatus());

        // update the last write timestamp for SESSION consistency
        updateTsCache(dbName, collectionName, response.getTimestamp());

        // handle integer pk or string pk
        List<Object> ids = new ArrayList<>();
        if (response.getIDs().hasIntId()) {
            ids = new ArrayList<>(response.getIDs().getIntId().getDataList());
        } else if (response.getIDs().hasStrId()) {
            ids = new ArrayList<>(response.getIDs().getStrId().getDataList());
        }
        UpsertResp.UpsertRespBuilder respBuilder = UpsertResp.builder()
                .upsertCnt(response.getUpsertCnt())
                .primaryKeys(ids)
                .cost(getCost(response.getStatus()));
        // pymilvus parity: succ_index is only meaningful for a conditional upsert; for an
        // ordinary upsert it stays empty so callers do not mistake the server's sequential
        // index list for conditional per-row results
        if (request.getWriteCondition() != null) {
            respBuilder.succIndex(new ArrayList<>(response.getSuccIndexList()));
        }
        return respBuilder.build();
    }

    private QueryRequest buildQueryRequest(MilvusServiceGrpc.MilvusServiceBlockingStub blockingStub,
                                           QueryReq request) {
        validateQueryRequest(request);
        DescribeCollectionResponse descResp = null;
        if (CollectionUtils.isNotEmpty(request.getIds())) {
            descResp = getCollectionInfo(blockingStub, request.getDatabaseName(),
                    request.getCollectionName(), false);
        }
        QueryRequest queryRequest = buildBaseQueryRequest(request);
        if (descResp != null) {
            queryRequest = queryRequest.toBuilder()
                    .setExpr(vectorUtils.getExprById(getPrimaryKeyName(descResp), request.getIds()))
                    .build();
        }
        return queryRequest;
    }

    /**
     * Queries entities from the specified collection by filter expression or primary keys.
     *
     * @param blockingStub the gRPC blocking stub
     * @param request the query request
     * @return the query response
     */


    public QueryResp query(MilvusServiceGrpc.MilvusServiceBlockingStub blockingStub, QueryReq request) {
        return query(blockingStub, request, null);
    }

    /**
     * Queries entities from the specified collection, optionally routing the request to a cluster.
     *
     * @param blockingStub the gRPC blocking stub
     * @param request the query request
     * @param clusterId the target cluster ID, or {@code null} to use the default routing
     * @return the query response
     */


    public QueryResp query(MilvusServiceGrpc.MilvusServiceBlockingStub blockingStub,
                           QueryReq request, String clusterId) {
        QueryRequest queryRequest = withQueryClusterId(buildQueryRequest(blockingStub, request), clusterId);
        String title = String.format("Query collection: '%s' in database: '%s'",
                queryRequest.getCollectionName(), queryRequest.getDbName());
        QueryResults response = blockingStub.query(queryRequest);
        return convertQueryResponse(title, response);
    }

    /**
     * Matches a VarChar/Text field using a QueryScan grep chain.
     *
     * @param blockingStub the gRPC blocking stub
     * @param request the grep request
     * @return the query response containing the matching entities plus the match field
     */


    public QueryResp grep(MilvusServiceGrpc.MilvusServiceBlockingStub blockingStub, GrepReq request) {
        return grep(blockingStub, request, null);
    }

    public QueryResp grep(MilvusServiceGrpc.MilvusServiceBlockingStub blockingStub,
                          GrepReq request, String clusterId) {
        return query(blockingStub, buildGrepQueryReq(request), clusterId);
    }

    private QueryReq buildGrepQueryReq(GrepReq request) {
        String textField = request.getTextField();
        String args = request.getArgs();
        String matchField = request.getMatchField();
        // pymilvus checks that the trimmed text/match fields are non-empty (the original
        // values are forwarded unchanged)
        if (textField == null || textField.trim().isEmpty()) {
            throw new MilvusClientException(ErrorCode.INVALID_PARAMS, "grep text_field must be a non-empty string");
        }
        if (args == null || args.trim().isEmpty()) {
            throw new MilvusClientException(ErrorCode.INVALID_PARAMS, "grep args must be a non-empty string");
        }
        if (matchField == null || matchField.trim().isEmpty()) {
            throw new MilvusClientException(ErrorCode.INVALID_PARAMS, "grep match_field must be a non-empty string");
        }
        if (matchField.trim().equals(textField.trim())) {
            throw new MilvusClientException(ErrorCode.INVALID_PARAMS,
                    "grep match_field must not be the same as text_field");
        }

        io.milvus.v2.service.vector.request.FunctionChain chain =
                io.milvus.v2.service.vector.request.FunctionChain.builder()
                        .stage(io.milvus.v2.service.vector.request.FunctionChainStage.QUERY_SCAN)
                        .name("grep")
                        .outputColumns(Collections.singletonList(matchField))
                        .grep(textField, args, matchField)
                        .build();

        return QueryReq.builder()
                .collectionName(request.getCollectionName())
                .databaseName(request.getDatabaseName())
                .filter(request.getFilter())
                .outputFields(request.getOutputFields())
                .limit(request.getLimit())
                .offset(request.getOffset())
                .partitionNames(request.getPartitionNames())
                .ignoreGrowing(request.isIgnoreGrowing())
                .consistencyLevel(request.getConsistencyLevel())
                .timezone(request.getTimezone())
                .filterTemplateValues(request.getFilterTemplateValues())
                .queryParams(request.getQueryParams())
                .rlsPrincipal(request.getRlsPrincipal())
                .skipRls(request.getSkipRls())
                .functionChains(Collections.singletonList(chain))
                .build();
    }

    /**
     * Matches a VarChar/Text field using a QueryScan grep chain asynchronously.
     *
     * @param futureStubSupplier supplies the gRPC future stub for each retry attempt
     * @param request the grep request
     * @param clusterId the target cluster ID, or {@code null} to use the default routing
     * @param retryUtils the retry utility used to retry failed queries
     * @return a future resolving to the query response containing the matching entities plus the match field
     */


    public CompletableFuture<QueryResp> grepAsync(
            Supplier<MilvusServiceGrpc.MilvusServiceFutureStub> futureStubSupplier,
            GrepReq request, String clusterId, RpcUtils retryUtils) {
        final QueryReq queryReq;
        try {
            queryReq = buildGrepQueryReq(request);
        } catch (Throwable throwable) {
            return failedFuture(throwable);
        }
        return queryAsync(futureStubSupplier, queryReq, clusterId, retryUtils);
    }

    /**
     * Queries entities asynchronously, with retry support.
     *
     * @param futureStubSupplier supplies the gRPC future stub for each retry attempt
     * @param request the query request
     * @param clusterId the target cluster ID, or {@code null} to use the default routing
     * @param retryUtils the retry utility used to retry failed queries
     * @return a future resolving to the query response
     */


    public CompletableFuture<QueryResp> queryAsync(
            Supplier<MilvusServiceGrpc.MilvusServiceFutureStub> futureStubSupplier,
            QueryReq request, String clusterId, RpcUtils retryUtils) {
        final QueryRequest baseRequest;
        final List<Object> ids;
        try {
            validateQueryRequest(request);
            baseRequest = withQueryClusterId(buildBaseQueryRequest(request), clusterId);
            ids = CollectionUtils.isEmpty(request.getIds())
                    ? null : Collections.unmodifiableList(new ArrayList<>(request.getIds()));
        } catch (Throwable throwable) {
            return failedFuture(throwable);
        }

        return retryUtils.retryAsync(() -> queryAsync(
                futureStubSupplier.get(), baseRequest, ids));
    }

    private CompletableFuture<QueryResp> queryAsync(
            MilvusServiceGrpc.MilvusServiceFutureStub futureStub,
            QueryRequest baseRequest, List<Object> ids) {
        CompletableFuture<QueryRequest> requestFuture;
        if (ids == null) {
            requestFuture = CompletableFuture.completedFuture(baseRequest);
        } else {
            requestFuture = transformFuture(
                    getCollectionInfoAsync(futureStub, baseRequest.getDbName(),
                            baseRequest.getCollectionName(), false),
                    descResp -> baseRequest.toBuilder()
                            .setExpr(vectorUtils.getExprById(getPrimaryKeyName(descResp), ids))
                            .build());
        }

        return composeFuture(requestFuture, queryRequest -> {
            String title = String.format("Query collection: '%s' in database: '%s'",
                    queryRequest.getCollectionName(), queryRequest.getDbName());
            return transformFuture(futureStub.query(queryRequest),
                    response -> convertQueryResponse(title, response));
        });
    }

    private String getPrimaryKeyName(DescribeCollectionResponse descResp) {
        for (FieldSchema field : descResp.getSchema().getFieldsList()) {
            if (field.getIsPrimaryKey()) {
                return field.getName();
            }
        }
        throw new MilvusClientException(ErrorCode.SERVER_ERROR,
                "cannot find the primary key field in collection schema");
    }

    private void validateQueryRequest(QueryReq request) {
        if (StringUtils.isNotEmpty(request.getFilter()) && CollectionUtils.isNotEmpty(request.getIds())) {
            throw new MilvusClientException(ErrorCode.INVALID_PARAMS, "filter and ids can't be set at the same time");
        }
    }

    private QueryRequest buildBaseQueryRequest(QueryReq request) {
        return vectorUtils.ConvertToGrpcQueryRequest(request).toBuilder()
                .setDbName(actualDbName(request.getDatabaseName()))
                .build();
    }

    private QueryResp convertQueryResponse(String title, QueryResults response) {
        rpcUtils.handleResponse(title, response.getStatus());

        QueryResp.QueryRespBuilder respBuilder = QueryResp.builder()
                .queryResults(convertUtils.getEntities(response))
                .sessionTs(response.getSessionTs())
                .cost(getCost(response.getStatus()));
        fillQueryRespFromExtraInfo(respBuilder, response.getStatus().getExtraInfoMap());
        return respBuilder.build();
    }

    private void fillQueryRespFromExtraInfo(QueryResp.QueryRespBuilder respBuilder, java.util.Map<String, String> extraInfo) {
        ScanMetrics metrics = parseScanMetrics(extraInfo);
        if (metrics.scannedRemoteBytes != null) {
            respBuilder.scannedRemoteBytes(metrics.scannedRemoteBytes);
        }
        if (metrics.scannedTotalBytes != null) {
            respBuilder.scannedTotalBytes(metrics.scannedTotalBytes);
        }
        if (metrics.cacheHitRatio != null) {
            respBuilder.cacheHitRatio(metrics.cacheHitRatio);
        }
    }

    private void fillSearchRespFromExtraInfo(SearchResp.SearchRespBuilder respBuilder, java.util.Map<String, String> extraInfo) {
        ScanMetrics metrics = parseScanMetrics(extraInfo);
        if (metrics.scannedRemoteBytes != null) {
            respBuilder.scannedRemoteBytes(metrics.scannedRemoteBytes);
        }
        if (metrics.scannedTotalBytes != null) {
            respBuilder.scannedTotalBytes(metrics.scannedTotalBytes);
        }
        if (metrics.cacheHitRatio != null) {
            respBuilder.cacheHitRatio(metrics.cacheHitRatio);
        }
    }

    private ScanMetrics parseScanMetrics(java.util.Map<String, String> extraInfo) {
        ScanMetrics metrics = new ScanMetrics();
        metrics.scannedRemoteBytes = parseLongMetric(extraInfo, "scanned_remote_bytes");
        metrics.scannedTotalBytes = parseLongMetric(extraInfo, "scanned_total_bytes");
        metrics.cacheHitRatio = parseFloatMetric(extraInfo, "cache_hit_ratio");
        return metrics;
    }

    private Long parseLongMetric(java.util.Map<String, String> extraInfo, String key) {
        String rawValue = extraInfo.get(key);
        if (rawValue == null) {
            return null;
        }
        try {
            return Long.parseLong(rawValue);
        } catch (NumberFormatException e) {
            logger.warn("Failed to parse {} as long: {}", key, rawValue);
            return null;
        }
    }

    private Float parseFloatMetric(java.util.Map<String, String> extraInfo, String key) {
        String rawValue = extraInfo.get(key);
        if (rawValue == null) {
            return null;
        }
        try {
            return Float.parseFloat(rawValue);
        } catch (NumberFormatException e) {
            logger.warn("Failed to parse {} as float: {}", key, rawValue);
            return null;
        }
    }

    private static class ScanMetrics {
        private Long scannedRemoteBytes;
        private Long scannedTotalBytes;
        private Float cacheHitRatio;
    }

    private long getCost(Status status) {
        String cost = status.getExtraInfoMap().get("report_value");
        if (StringUtils.isNotEmpty(cost)) {
            try {
                return Long.parseLong(cost);
            } catch (NumberFormatException e) {
                logger.warn("Failed to parse report_value as cost: {}", cost);
            }
        }
        return 0L;
    }

    /**
     * Searches the specified collection for the nearest neighbors of the query vectors.
     *
     * @param blockingStub the gRPC blocking stub
     * @param request the search request
     * @return the search response
     */


    public SearchResp search(MilvusServiceGrpc.MilvusServiceBlockingStub blockingStub, SearchReq request) {
        return search(blockingStub, request, null);
    }

    /**
     * Executes an ordered batch of independent read-only search requests in a single RPC.
     *
     * @param blockingStub the gRPC blocking stub
     * @param request the execute DQL request
     * @return the per-item results, positionally aligned with the input requests
     */


    public ExecuteDqlResp executeDql(MilvusServiceGrpc.MilvusServiceBlockingStub blockingStub,
                                     ExecuteDqlReq request) {
        return executeDql(blockingStub, request, null);
    }

    public ExecuteDqlResp executeDql(MilvusServiceGrpc.MilvusServiceBlockingStub blockingStub,
                                     ExecuteDqlReq request, String clusterId) {
        List<SearchReq> searchReqs = request.getSearchReqs();
        if (CollectionUtils.isEmpty(searchReqs)) {
            throw new MilvusClientException(ErrorCode.INVALID_PARAMS,
                    "executeDql requires a non-empty list of search requests");
        }

        ExecuteDQLRequest.Builder builder = ExecuteDQLRequest.newBuilder();
        for (SearchReq searchReq : searchReqs) {
            if (searchReq == null) {
                throw new MilvusClientException(ErrorCode.INVALID_PARAMS,
                        "executeDql search requests must not contain null elements");
            }
            // resolve an empty databaseName to the connected database without mutating the
            // caller-supplied SearchReq, exactly like searchAsync; execute_dql and search
            // then target the same database
            SearchRequest searchRequest = withSearchClusterId(
                    vectorUtils.ConvertToGrpcSearchRequest(searchReq).toBuilder()
                            .setDbName(actualDbName(searchReq.getDatabaseName()))
                            .build(),
                    clusterId);
            builder.addRequests(DQLRequest.newBuilder()
                    .setSearch(searchRequest)
                    .build());
        }
        if (request.getMaxConcurrency() != null) {
            builder.setMaxConcurrency(request.getMaxConcurrency());
        }
        if (request.getTimeoutMs() != null) {
            builder.setTimeoutMs(request.getTimeoutMs());
        }

        ExecuteDQLResponse response = blockingStub.executeDQL(builder.build());
        rpcUtils.handleResponse("ExecuteDQL", response.getStatus());

        if (response.getResultsCount() != searchReqs.size()) {
            throw new MilvusClientException(ErrorCode.SERVER_ERROR, String.format(
                    "ExecuteDQL response result count mismatch: expected %d, got %d",
                    searchReqs.size(), response.getResultsCount()));
        }

        ExecuteDqlResp.ExecuteDqlRespBuilder respBuilder = ExecuteDqlResp.builder();
        for (DQLResult dqlResult : response.getResultsList()) {
            respBuilder.addResult(convertDqlResult(dqlResult));
        }
        return respBuilder.build();
    }

    private ExecuteDqlResp.DqlResult convertDqlResult(DQLResult dqlResult) {
        // The status-to-exception mapping mirrors RpcUtils.handleResponse (via the shared
        // mapStatusToException helper), but must capture the per-item error instead of throwing
        // it, so a failing item does not abort the batch.
        io.milvus.grpc.Status status = dqlResult.getStatus();
        MilvusClientException statusError = RpcUtils.mapStatusToException(status);
        if (statusError != null) {
            return ExecuteDqlResp.DqlResult.of(statusError);
        }
        if (!dqlResult.hasSearch()) {
            return ExecuteDqlResp.DqlResult.of(
                    new MilvusClientException(ErrorCode.SERVER_ERROR, "DQL item returned no search result"));
        }
        // an item-level OK status with a non-OK inner search status is captured per-item
        // instead of throwing, so one bad item does not abort the whole batch
        io.milvus.grpc.Status innerStatus = dqlResult.getSearch().getStatus();
        MilvusClientException innerError = RpcUtils.mapStatusToException(innerStatus);
        if (innerError != null) {
            return ExecuteDqlResp.DqlResult.of(innerError);
        }
        return ExecuteDqlResp.DqlResult.of(convertSearchResponse("ExecuteDQL item search", dqlResult.getSearch(), true));
    }

    /**
     * Searches the specified collection, optionally routing the request to a cluster.
     *
     * @param blockingStub the gRPC blocking stub
     * @param request the search request
     * @param clusterId the target cluster ID, or {@code null} to use the default routing
     * @return the search response
     */


    public SearchResp search(MilvusServiceGrpc.MilvusServiceBlockingStub blockingStub,
                             SearchReq request, String clusterId) {
        String dbName = request.getDatabaseName();
        String collectionName = request.getCollectionName();
        String title = String.format("Search collection: '%s' in database: '%s'", collectionName, dbName);

        //checkCollectionExist(blockingStub, request.getCollectionName());

        // reset the db name so that the timestamp cache can set correct key for this collection
        request.setDatabaseName(actualDbName(dbName));
        SearchRequest searchRequest = vectorUtils.ConvertToGrpcSearchRequest(request);
        SearchRequest effectiveRequest = withSearchClusterId(searchRequest, clusterId);

        return convertSearchResponse(title, blockingStub.search(effectiveRequest), true);
    }

    /**
     * Searches asynchronously, with retry support.
     *
     * @param futureStubSupplier supplies the gRPC future stub for each retry attempt
     * @param request the search request
     * @param clusterId the target cluster ID, or {@code null} to use the default routing
     * @param retryUtils the retry utility used to retry failed searches
     * @return a future resolving to the search response
     */


    public CompletableFuture<SearchResp> searchAsync(
            Supplier<MilvusServiceGrpc.MilvusServiceFutureStub> futureStubSupplier,
            SearchReq request, String clusterId, RpcUtils retryUtils) {
        final SearchRequest searchRequest;
        try {
            searchRequest = vectorUtils.ConvertToGrpcSearchRequest(request).toBuilder()
                    .setDbName(actualDbName(request.getDatabaseName()))
                    .build();
        } catch (Throwable throwable) {
            return failedFuture(throwable);
        }
        final SearchRequest effectiveRequest = withSearchClusterId(searchRequest, clusterId);
        String title = String.format("Search collection: '%s' in database: '%s'",
                effectiveRequest.getCollectionName(), effectiveRequest.getDbName());
        return retryUtils.retryAsync(() -> transformFuture(
                futureStubSupplier.get().search(effectiveRequest),
                response -> convertSearchResponse(title, response, true)));
    }

    private SearchResp convertSearchResponse(String title, SearchResults response, boolean includeAggregations) {
        rpcUtils.handleResponse(title, response.getStatus());

        SearchResp.SearchRespBuilder respBuilder = SearchResp.builder()
                .searchResults(convertUtils.getEntities(response))
                .sessionTs(response.getSessionTs())
                .recalls(response.getResults().getRecallsList())
                .cost(getCost(response.getStatus()));
        if (includeAggregations) {
            respBuilder.aggregationBuckets(convertUtils.getAggregationBuckets(response));
        }
        fillSearchRespFromExtraInfo(respBuilder, response.getStatus().getExtraInfoMap());
        return respBuilder.build();
    }

    /**
     * Performs a hybrid search across multiple vector fields of the specified collection.
     *
     * @param blockingStub the gRPC blocking stub
     * @param request the hybrid search request
     * @return the hybrid search response
     */


    public SearchResp hybridSearch(MilvusServiceGrpc.MilvusServiceBlockingStub blockingStub, HybridSearchReq request) {
        return hybridSearch(blockingStub, request, null);
    }

    /**
     * Performs a hybrid search, optionally routing the request to a cluster.
     *
     * @param blockingStub the gRPC blocking stub
     * @param request the hybrid search request
     * @param clusterId the target cluster ID, or {@code null} to use the default routing
     * @return the hybrid search response
     */


    public SearchResp hybridSearch(MilvusServiceGrpc.MilvusServiceBlockingStub blockingStub,
                                   HybridSearchReq request, String clusterId) {
        String dbName = request.getDatabaseName();
        String collectionName = request.getCollectionName();
        String title = String.format("Hybrid search collection: '%s' in database: '%s'", collectionName, dbName);

        //checkCollectionExist(blockingStub, request.getCollectionName());

        // reset the db name so that the timestamp cache can set correct key for this collection
        request.setDatabaseName(actualDbName(dbName));
        HybridSearchRequest searchRequest = vectorUtils.ConvertToGrpcHybridSearchRequest(request);
        HybridSearchRequest effectiveRequest = withHybridSearchClusterId(searchRequest, clusterId);

        return convertSearchResponse(title, blockingStub.hybridSearch(effectiveRequest), false);
    }

    /**
     * Performs a hybrid search asynchronously, with retry support.
     *
     * @param futureStubSupplier supplies the gRPC future stub for each retry attempt
     * @param request the hybrid search request
     * @param clusterId the target cluster ID, or {@code null} to use the default routing
     * @param retryUtils the retry utility used to retry failed searches
     * @return a future resolving to the hybrid search response
     */


    public CompletableFuture<SearchResp> hybridSearchAsync(
            Supplier<MilvusServiceGrpc.MilvusServiceFutureStub> futureStubSupplier,
            HybridSearchReq request, String clusterId, RpcUtils retryUtils) {
        final HybridSearchRequest searchRequest;
        try {
            searchRequest = vectorUtils.ConvertToGrpcHybridSearchRequest(request).toBuilder()
                    .setDbName(actualDbName(request.getDatabaseName()))
                    .build();
        } catch (Throwable throwable) {
            return failedFuture(throwable);
        }
        final HybridSearchRequest effectiveRequest = withHybridSearchClusterId(searchRequest, clusterId);
        String title = String.format("Hybrid search collection: '%s' in database: '%s'",
                effectiveRequest.getCollectionName(), effectiveRequest.getDbName());
        return retryUtils.retryAsync(() -> transformFuture(
                futureStubSupplier.get().hybridSearch(effectiveRequest),
                response -> convertSearchResponse(title, response, false)));
    }

    private QueryRequest withQueryClusterId(QueryRequest request, String clusterId) {
        if (StringUtils.isEmpty(clusterId)) {
            return request;
        }
        QueryRequest.Builder builder = request.toBuilder().clearQueryParams();
        request.getQueryParamsList().stream()
                .filter(param -> !Constant.CLUSTER_ID.equals(param.getKey()))
                .forEach(builder::addQueryParams);
        return builder.addQueryParams(KeyValuePair.newBuilder()
                        .setKey(Constant.CLUSTER_ID)
                        .setValue(clusterId)
                        .build())
                .build();
    }

    private SearchRequest withSearchClusterId(SearchRequest request, String clusterId) {
        if (StringUtils.isEmpty(clusterId)) {
            return request;
        }
        SearchRequest.Builder builder = request.toBuilder().clearSearchParams();
        request.getSearchParamsList().stream()
                .filter(param -> !Constant.CLUSTER_ID.equals(param.getKey()))
                .forEach(builder::addSearchParams);
        return builder.addSearchParams(KeyValuePair.newBuilder()
                        .setKey(Constant.CLUSTER_ID)
                        .setValue(clusterId)
                        .build())
                .build();
    }

    private HybridSearchRequest withHybridSearchClusterId(
            HybridSearchRequest request, String clusterId) {
        if (StringUtils.isEmpty(clusterId)) {
            return request;
        }
        HybridSearchRequest.Builder builder = request.toBuilder().clearRankParams();
        request.getRankParamsList().stream()
                .filter(param -> !Constant.CLUSTER_ID.equals(param.getKey()))
                .forEach(builder::addRankParams);
        return builder.addRankParams(KeyValuePair.newBuilder()
                        .setKey(Constant.CLUSTER_ID)
                        .setValue(clusterId)
                        .build())
                .build();
    }

    private <T> CompletableFuture<T> failedFuture(Throwable throwable) {
        CompletableFuture<T> future = new CompletableFuture<>();
        future.completeExceptionally(throwable);
        return future;
    }

    private <T, R> CompletableFuture<R> transformFuture(ListenableFuture<T> source,
                                                        Function<T, R> converter) {
        CompletableFuture<R> target = new CompletableFuture<R>() {
            @Override
            public boolean cancel(boolean mayInterruptIfRunning) {
                boolean cancelled = super.cancel(mayInterruptIfRunning);
                if (cancelled) {
                    source.cancel(mayInterruptIfRunning);
                }
                return cancelled;
            }
        };
        Futures.addCallback(source, new FutureCallback<T>() {
            @Override
            public void onSuccess(T result) {
                if (target.isDone()) {
                    return;
                }
                try {
                    target.complete(converter.apply(result));
                } catch (Throwable throwable) {
                    target.completeExceptionally(throwable);
                }
            }

            @Override
            public void onFailure(Throwable throwable) {
                target.completeExceptionally(throwable);
            }
        }, MoreExecutors.directExecutor());
        return target;
    }

    private <T, R> CompletableFuture<R> transformFuture(CompletableFuture<T> source,
                                                        Function<T, R> converter) {
        CompletableFuture<R> target = new CompletableFuture<R>() {
            @Override
            public boolean cancel(boolean mayInterruptIfRunning) {
                boolean cancelled = super.cancel(mayInterruptIfRunning);
                if (cancelled) {
                    source.cancel(mayInterruptIfRunning);
                }
                return cancelled;
            }
        };
        source.whenComplete((value, throwable) -> {
            if (target.isDone()) {
                return;
            }
            if (throwable != null) {
                target.completeExceptionally(throwable);
                return;
            }
            try {
                target.complete(converter.apply(value));
            } catch (Throwable conversionFailure) {
                target.completeExceptionally(conversionFailure);
            }
        });
        return target;
    }

    private <T, R> CompletableFuture<R> composeFuture(
            CompletableFuture<T> source, Function<T, CompletableFuture<R>> composer) {
        AtomicReference<CompletableFuture<?>> nextFuture = new AtomicReference<>();
        CompletableFuture<R> target = new CompletableFuture<R>() {
            @Override
            public boolean cancel(boolean mayInterruptIfRunning) {
                boolean cancelled = super.cancel(mayInterruptIfRunning);
                if (cancelled) {
                    source.cancel(mayInterruptIfRunning);
                    CompletableFuture<?> next = nextFuture.get();
                    if (next != null) {
                        next.cancel(mayInterruptIfRunning);
                    }
                }
                return cancelled;
            }
        };
        source.whenComplete((value, throwable) -> {
            if (target.isDone()) {
                return;
            }
            if (throwable != null) {
                target.completeExceptionally(throwable);
                return;
            }

            CompletableFuture<R> next;
            try {
                next = composer.apply(value);
                if (next == null) {
                    throw new NullPointerException("Future composer returned null future");
                }
            } catch (Throwable compositionFailure) {
                target.completeExceptionally(compositionFailure);
                return;
            }
            nextFuture.set(next);
            if (target.isCancelled()) {
                next.cancel(true);
                return;
            }
            next.whenComplete((result, nextFailure) -> {
                if (nextFailure == null) {
                    target.complete(result);
                } else {
                    target.completeExceptionally(nextFailure);
                }
            });
        });
        return target;
    }

    /**
     * Creates a query iterator over the entities of the specified collection.
     *
     * @param blockingStub the gRPC blocking stub wrapper
     * @param request the query iterator request
     * @return the query iterator
     */


    public QueryIterator queryIterator(RpcStubWrapper blockingStub,
                                       QueryIteratorReq request) {
        return queryIterator(blockingStub, request, null);
    }

    /**
     * Creates a query iterator over the entities of the specified collection, optionally
     * routing the request to a cluster.
     *
     * @param blockingStub the gRPC blocking stub wrapper
     * @param request the query iterator request
     * @param clusterId the target cluster ID, or {@code null} to use the default routing
     * @return the query iterator
     */


    public QueryIterator queryIterator(RpcStubWrapper blockingStub,
                                       QueryIteratorReq request, String clusterId) {
        if (request.getBatchSize() < 1 || request.getBatchSize() > MAX_BATCH_SIZE) {
            throw new MilvusClientException(ErrorCode.INVALID_PARAMS,
                    "batch_size must be in [1, " + MAX_BATCH_SIZE + "], got: " + request.getBatchSize());
        }
        DescribeCollectionResponse descResp = getCollectionInfo(blockingStub.get(), request.getDatabaseName(),
                request.getCollectionName(), false);
        DescribeCollectionResp respR = convertUtils.convertDescCollectionResp(descResp);
        CreateCollectionReq.FieldSchema pkField = respR.getCollectionSchema().getField(respR.getPrimaryFieldName());
        return new QueryIterator(request, blockingStub, pkField, respR.getCollectionID(), clusterId);
    }

    /**
     * Creates a search iterator over the search results of the specified collection.
     *
     * @param blockingStub the gRPC blocking stub wrapper
     * @param request the search iterator request
     * @return the search iterator
     */


    public SearchIterator searchIterator(RpcStubWrapper blockingStub,
                                         SearchIteratorReq request) {
        return searchIterator(blockingStub, request, null);
    }

    /**
     * Creates a search iterator over the search results of the specified collection, optionally
     * routing the request to a cluster.
     *
     * @param blockingStub the gRPC blocking stub wrapper
     * @param request the search iterator request
     * @param clusterId the target cluster ID, or {@code null} to use the default routing
     * @return the search iterator
     */


    public SearchIterator searchIterator(RpcStubWrapper blockingStub,
                                         SearchIteratorReq request, String clusterId) {
        DescribeCollectionResponse descResp = getCollectionInfo(blockingStub.get(), request.getDatabaseName(),
                request.getCollectionName(), false);
        DescribeCollectionResp respR = convertUtils.convertDescCollectionResp(descResp);
        CreateCollectionReq.FieldSchema pkField = respR.getCollectionSchema().getField(respR.getPrimaryFieldName());
        return new SearchIterator(request, blockingStub, pkField, clusterId);
    }

    /**
     * Creates a V2 search iterator over the search results of the specified collection.
     *
     * @param blockingStub the gRPC blocking stub wrapper
     * @param request the search iterator V2 request
     * @return the search iterator V2
     */


    public SearchIteratorV2 searchIteratorV2(RpcStubWrapper blockingStub,
                                             SearchIteratorReqV2 request) {
        return searchIteratorV2(blockingStub, request, null);
    }

    /**
     * Creates a V2 search iterator over the search results of the specified collection, optionally
     * routing the request to a cluster.
     *
     * @param blockingStub the gRPC blocking stub wrapper
     * @param request the search iterator V2 request
     * @param clusterId the target cluster ID, or {@code null} to use the default routing
     * @return the search iterator V2
     */


    public SearchIteratorV2 searchIteratorV2(RpcStubWrapper blockingStub,
                                             SearchIteratorReqV2 request, String clusterId) {
        return new SearchIteratorV2(request, blockingStub, clusterId);
    }

    /**
     * Deletes entities from the specified collection by filter expression or primary keys.
     *
     * @param blockingStub the gRPC blocking stub
     * @param request the delete request
     * @return the delete response
     */


    public DeleteResp delete(MilvusServiceGrpc.MilvusServiceBlockingStub blockingStub, DeleteReq request) {
        String dbName = request.getDatabaseName();
        String collectionName = request.getCollectionName();
        String title = String.format("Delete entities of collection: '%s' in database: '%s'", collectionName, dbName);

        if (request.getFilter() != null && request.getIds() != null) {
            throw new MilvusClientException(ErrorCode.INVALID_PARAMS, "filter and ids can't be set at the same time");
        }
        validateDeleteIds(request.getIds());

        if (request.getFilter() == null) {
            if (CollectionUtils.isEmpty(request.getIds())) {
                throw new MilvusClientException(ErrorCode.INVALID_PARAMS,
                        "filter and ids can't be empty at the same time");
            }
            DescribeCollectionResponse descResp = getCollectionInfo(blockingStub, dbName, collectionName, false);
            DescribeCollectionResp respR = convertUtils.convertDescCollectionResp(descResp);
            request.setFilter(vectorUtils.getExprById(respR.getPrimaryFieldName(), request.getIds()));
        }
        DeleteRequest rpcRequest = dataUtils.ConvertToGrpcDeleteRequest(request);
        MutationResult response = blockingStub.delete(rpcRequest);

        rpcUtils.handleResponse(title, response.getStatus());

        // update the last write timestamp for SESSION consistency
        updateTsCache(dbName, collectionName, response.getTimestamp());

        // Modern Milvus servers (>= 2.3.2) no longer return the deleted primary keys in the
        // delete response, so primaryKeys will be empty against them. Only older servers
        // echo the keys back, and a success response may omit the IDs field entirely.
        List<Object> primaryKeys = new ArrayList<>();
        if (response.hasIDs()) {
            if (response.getIDs().hasIntId()) {
                primaryKeys = new ArrayList<>(response.getIDs().getIntId().getDataList());
            } else if (response.getIDs().hasStrId()) {
                primaryKeys = new ArrayList<>(response.getIDs().getStrId().getDataList());
            }
        }

        return DeleteResp.builder()
                 .deleteCnt(response.getDeleteCnt())
                .primaryKeys(primaryKeys)
                .cost(getCost(response.getStatus()))
                .build();
    }

    /**
     * Validates that every delete id is a flat scalar primary key (integer or string).
     * Nested lists are rejected because {@code getExprById} renders them via
     * {@code List.toString()}, producing an invalid expression. An empty id list is
     * also rejected, matching pymilvus {@code is_legal_ids}.
     *
     * @param ids the ids to validate
     */
    private static void validateDeleteIds(List<Object> ids) {
        if (ids == null) {
            return;
        }
        if (ids.isEmpty()) {
            throw new MilvusClientException(ErrorCode.INVALID_PARAMS,
                    "Delete ids must not be empty");
        }
        for (Object id : ids) {
            if (id instanceof List) {
                throw new MilvusClientException(ErrorCode.INVALID_PARAMS,
                        "Delete ids must be a flat list of integers or strings; nested lists are not allowed");
            }
            if (!(id instanceof Long) && !(id instanceof Integer) && !(id instanceof Short)
                    && !(id instanceof Byte) && !(id instanceof String)) {
                throw new MilvusClientException(ErrorCode.INVALID_PARAMS,
                        "Delete ids must be integers or strings, got: " + (id == null ? "null" : id.getClass().getName()));
            }
        }
    }

    /**
     * Gets entities from the specified collection by primary keys.
     *
     * @param blockingStub the gRPC blocking stub
     * @param request the get request
     * @return the get response
     */


    public GetResp get(MilvusServiceGrpc.MilvusServiceBlockingStub blockingStub, GetReq request) {
        return get(blockingStub, request, null);
    }

    /**
     * Gets entities from the specified collection by primary keys, optionally routing the
     * request to a cluster.
     *
     * @param blockingStub the gRPC blocking stub
     * @param request the get request
     * @param clusterId the target cluster ID, or {@code null} to use the default routing
     * @return the get response
     */


    public GetResp get(MilvusServiceGrpc.MilvusServiceBlockingStub blockingStub,
                       GetReq request, String clusterId) {
        String dbName = request.getDatabaseName();
        String collectionName = request.getCollectionName();
        String title = String.format("Get entities of collection: '%s' in database: '%s'", collectionName, dbName);
        logger.debug(title);
        // An empty id list is a no-op: return an empty result without issuing the RPC
        // (aligned with pymilvus, which short-circuits empty ids to []).
        if (CollectionUtils.isEmpty(request.getIds())) {
            return GetResp.builder().queryResults(new ArrayList<>()).cost(0L).build();
        }
        // call query to get the result
        QueryResp queryResp = query(blockingStub, toQueryReq(request), clusterId);

        return GetResp.builder()
                .queryResults(queryResp.getQueryResults())
                .sessionTs(queryResp.getSessionTs())
                .cost(queryResp.getCost())
                .scannedRemoteBytes(queryResp.getScannedRemoteBytes())
                .scannedTotalBytes(queryResp.getScannedTotalBytes())
                .cacheHitRatio(queryResp.getCacheHitRatio())
                .build();
    }

    /**
     * Gets entities from the specified collection asynchronously, with retry support.
     *
     * @param futureStubSupplier supplies the gRPC future stub for each retry attempt
     * @param request the get request
     * @param clusterId the target cluster ID, or {@code null} to use the default routing
     * @param retryUtils the retry utility used to retry failed queries
     * @return a future resolving to the get response
     */


    public CompletableFuture<GetResp> getAsync(
            Supplier<MilvusServiceGrpc.MilvusServiceFutureStub> futureStubSupplier,
            GetReq request, String clusterId, RpcUtils retryUtils) {
        String dbName = request.getDatabaseName();
        String collectionName = request.getCollectionName();
        String title = String.format("Get entities of collection: '%s' in database: '%s'", collectionName, dbName);
        logger.debug(title);
        // An empty id list is a no-op: return an empty result without issuing the RPC
        // (aligned with pymilvus, which short-circuits empty ids to []).
        if (CollectionUtils.isEmpty(request.getIds())) {
            return CompletableFuture.completedFuture(GetResp.builder().queryResults(new ArrayList<>()).cost(0L).build());
        }
        final QueryReq queryReq;
        try {
            queryReq = toQueryReq(request);
        } catch (Throwable throwable) {
            return failedFuture(throwable);
        }
        // call queryAsync to get the result
        return transformFuture(
                queryAsync(futureStubSupplier, queryReq, clusterId, retryUtils),
                queryResp -> GetResp.builder()
                        .queryResults(queryResp.getQueryResults())
                        .sessionTs(queryResp.getSessionTs())
                        .cost(queryResp.getCost())
                        .scannedRemoteBytes(queryResp.getScannedRemoteBytes())
                        .scannedTotalBytes(queryResp.getScannedTotalBytes())
                        .cacheHitRatio(queryResp.getCacheHitRatio())
                        .build());
    }

    private QueryReq toQueryReq(GetReq request) {
        QueryReq.QueryReqBuilder queryReqBuilder = QueryReq.builder()
                .databaseName(request.getDatabaseName())
                .collectionName(request.getCollectionName())
                .ids(request.getIds());
        List<String> partitionNames = new ArrayList<>();
        if (StringUtils.isNotEmpty(request.getPartitionName())) {
            partitionNames.add(request.getPartitionName());
        }
        if (request.getPartitionNames() != null) {
            partitionNames.addAll(request.getPartitionNames());
        }
        if (!partitionNames.isEmpty()) {
            // deduplicate while preserving order (a caller may set both partitionName and partitionNames)
            queryReqBuilder.partitionNames(new ArrayList<>(new LinkedHashSet<>(partitionNames)));
        }
        QueryReq queryReq = queryReqBuilder.build();
        if (request.getOutputFields() != null) {
            queryReq.setOutputFields(request.getOutputFields());
        }
        if (request.getConsistencyLevel() != null) {
            queryReq.setConsistencyLevel(request.getConsistencyLevel());
        }
        if (request.getQueryParams() != null) {
            queryReq.setQueryParams(request.getQueryParams());
        }
        if (request.getRlsPrincipal() != null) {
            queryReq.setRlsPrincipal(request.getRlsPrincipal());
        }
        if (request.getSkipRls() != null) {
            queryReq.setSkipRls(request.getSkipRls());
        }
        return queryReq;
    }

    /**
     * Runs the configured analyzer on the given texts and returns the analyzed tokens.
     *
     * @param blockingStub the gRPC blocking stub
     * @param request the run analyzer request
     * @return the run analyzer response
     */


    public RunAnalyzerResp runAnalyzer(MilvusServiceGrpc.MilvusServiceBlockingStub blockingStub, RunAnalyzerReq request) {
        String title = "RunAnalyzer";
        if (request.getTexts().isEmpty()) {
            throw new MilvusClientException(ErrorCode.INVALID_PARAMS, "Texts list is empty.");
        }

        RunAnalyzerRequest.Builder builder = RunAnalyzerRequest.newBuilder();
        List<ByteString> byteStrings = new ArrayList<>();
        for (String text : request.getTexts()) {
            byteStrings.add(ByteString.copyFromUtf8(text));
        }

        List<String> analyzerNames = request.getAnalyzerNames();
        builder.addAllAnalyzerNames(analyzerNames);

        String params = JsonUtils.toJson(request.getAnalyzerParams());
        logger.debug(params);
        RunAnalyzerRequest.Builder runRequestBuilder = builder.addAllPlaceholder(byteStrings)
                .setWithDetail(request.getWithDetail())
                .setWithHash(request.getWithHash())
                .setDbName(actualDbName(request.getDatabaseName()))
                .setCollectionName(request.getCollectionName())
                .setFieldName(request.getFieldName());
        if (request.getAnalyzerParams() != null && !request.getAnalyzerParams().isEmpty()) {
            runRequestBuilder.setAnalyzerParams(params);
        }
        RunAnalyzerRequest runRequest = runRequestBuilder.build();
        RunAnalyzerResponse response = blockingStub.runAnalyzer(runRequest);
        rpcUtils.handleResponse(title, response.getStatus());

        List<RunAnalyzerResp.AnalyzerResult> toResults = new ArrayList<>();
        List<AnalyzerResult> results = response.getResultsList();
        results.forEach((item) -> {
            List<RunAnalyzerResp.AnalyzerToken> toTokens = new ArrayList<>();
            List<AnalyzerToken> tokens = item.getTokensList();
            tokens.forEach((token) -> {
                toTokens.add(RunAnalyzerResp.AnalyzerToken.builder()
                        .token(token.getToken())
                        .startOffset(token.getStartOffset())
                        .endOffset(token.getEndOffset())
                        .position(token.getPosition())
                        .positionLength(token.getPositionLength())
                        .hash(token.getHash() & 0xFFFFFFFFL)
                        .build());
            });
            toResults.add(RunAnalyzerResp.AnalyzerResult.builder()
                    .tokens(toTokens)
                    .build());
        });

        return RunAnalyzerResp.builder()
                .results(toResults)
                .build();
    }
}
