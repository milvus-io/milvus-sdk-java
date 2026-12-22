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

package io.milvus.orm.iterator;

import io.milvus.common.utils.JsonUtils;
import io.milvus.exception.ParamException;
import io.milvus.grpc.DataType;
import io.milvus.grpc.KeyValuePair;
import io.milvus.grpc.QueryRequest;
import io.milvus.grpc.QueryResults;
import io.milvus.param.Constant;
import io.milvus.param.collection.FieldType;
import io.milvus.param.dml.QueryIteratorParam;
import io.milvus.response.QueryResultsWrapper;
import io.milvus.v2.service.collection.request.CreateCollectionReq;
import io.milvus.v2.service.vector.request.QueryIteratorReq;
import io.milvus.v2.service.vector.request.QueryReq;
import io.milvus.v2.utils.RpcUtils;
import io.milvus.v2.utils.VectorUtils;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static io.milvus.param.Constant.*;

/**
 * Iterates over query results in batches using a session timestamp and primary-key based cursor,
 * supporting offset seeking, resumable cursors, and element-filter iteration.
 */


public class QueryIterator {
    protected static final Logger logger = LoggerFactory.getLogger(RpcUtils.class);
    private final IteratorCache iteratorCache;
    private final RpcStubWrapper blockingStub;
    private final FieldType primaryField;

    private final QueryIteratorReq queryIteratorReq;
    private final long collectionID;
    private final int batchSize;
    private final long limit;
    private final String expr;
    private long offset;
    private Object nextId;
    private Object nextElementOffset;
    private final boolean elementFilterIterator;
    private String elementOffsetColumn = Constant.OFFSET;
    private boolean expandedElementRows;
    private int cacheIdInUse;
    private long returnedCount;
    private final RpcUtils rpcUtils;
    private final VectorUtils vectorUtils;
    private final String clusterId;
    private long sessionTs = 0;

    /**
     * Constructs a new QueryIterator.
     *
     * @param queryIteratorParam the query iterator parameters
     * @param blockingStub the gRPC stub wrapper used to issue queries
     * @param primaryField the primary field of the collection
     * @param collectionId the collection id
     */


    public QueryIterator(QueryIteratorParam queryIteratorParam,
                         RpcStubWrapper blockingStub,
                         FieldType primaryField,
                         long collectionId) {
        this.iteratorCache = new IteratorCache();
        this.blockingStub = blockingStub;
        this.primaryField = primaryField;
        this.queryIteratorReq = IteratorAdapterV2.convertV1Param(queryIteratorParam);
        this.collectionID = collectionId;

        this.batchSize = (int) queryIteratorParam.getBatchSize();
        this.expr = queryIteratorParam.getExpr();
        this.elementFilterIterator = StringUtils.containsIgnoreCase(this.expr, "element_filter");
        this.limit = queryIteratorParam.getLimit();
        this.offset = queryIteratorParam.getOffset();
        this.rpcUtils = new RpcUtils();
        this.clusterId = null;
        this.vectorUtils = new VectorUtils();
        this.vectorUtils.setEndpoint(blockingStub.getEndpoint());
        this.vectorUtils.setCurrentDbName(blockingStub.getDatabaseName());

        setupTsByRequest();
        seek();
    }

    /**
     * Constructs a new QueryIterator.
     *
     * @param queryIteratorReq the query iterator request
     * @param blockingStub the gRPC stub wrapper used to issue queries
     * @param primaryField the primary field of the collection
     * @param collectionId the collection id
     */


    public QueryIterator(QueryIteratorReq queryIteratorReq,
                         RpcStubWrapper blockingStub,
                         CreateCollectionReq.FieldSchema primaryField,
                         long collectionId) {
        this(queryIteratorReq, blockingStub, primaryField, collectionId, null);
    }

    /**
     * Constructs a new QueryIterator.
     *
     * @param queryIteratorReq the query iterator request
     * @param blockingStub the gRPC stub wrapper used to issue queries
     * @param primaryField the primary field of the collection
     * @param collectionId the collection id
     * @param clusterId the cluster id
     */


    public QueryIterator(QueryIteratorReq queryIteratorReq,
                         RpcStubWrapper blockingStub,
                         CreateCollectionReq.FieldSchema primaryField,
                         long collectionId,
                         String clusterId) {
        this.iteratorCache = new IteratorCache();
        this.blockingStub = blockingStub;
        this.queryIteratorReq = queryIteratorReq;
        this.primaryField = IteratorAdapterV2.convertV2Field(primaryField);
        this.collectionID = collectionId;

        this.batchSize = (int) queryIteratorReq.getBatchSize();
        this.expr = queryIteratorReq.getExpr();
        this.elementFilterIterator = StringUtils.containsIgnoreCase(this.expr, "element_filter");
        this.limit = queryIteratorReq.getLimit();
        this.offset = queryIteratorReq.getOffset();
        this.rpcUtils = new RpcUtils();
        this.clusterId = clusterId;
        this.vectorUtils = new VectorUtils();
        this.vectorUtils.setEndpoint(blockingStub.getEndpoint());
        this.vectorUtils.setCurrentDbName(blockingStub.getDatabaseName());

        if (queryIteratorReq.getCursor() != null) {
            // resume from a previously captured cursor: reuse its session ts and pk/element
            // position, and skip the setup-ts query and offset seek.
            restoreFromCursor(queryIteratorReq.getCursor());
            return;
        }
        setupTsByRequest();
        seek();
    }

    // perform a query to get the first time stamp check point
    // the time stamp will be input for the next query to skip something
    private void setupTsByRequest() {
        QueryResults response = executeQuery(expr, 0L, 1L, 0L, QueryPhase.SETUP_TS);
        if (response.getSessionTs() <= 0) {
            logger.warn("Failed to get mvccTs from milvus server, use client-side ts instead");
            // fall back to latest session ts by local time
            long ts = System.currentTimeMillis() + 1000L;
            this.sessionTs = ts << 18;
        } else {
            this.sessionTs = response.getSessionTs();
        }
    }

    private void seek() {
        this.cacheIdInUse = NO_CACHE_ID;
        if (offset == 0) {
            nextId = null;
            return;
        }

        long currentOffset = offset;
        while (currentOffset > 0) {
            long limit = Math.min(MAX_BATCH_SIZE, currentOffset);
            String currentExpr = setupNextExpr();
            QueryResults response = executeQuery(currentExpr, 0L, limit, this.sessionTs, QueryPhase.SEEK);
            List<QueryResultsWrapper.RowRecord> res = extractRowRecords(response);
            if (res.isEmpty()) {
                break;
            }
            updateCursor(res);
            currentOffset -= res.size();
        }
        offset = 0;
    }

    /**
     * Returns the next batch of rows.
     *
     * <p>Returns an empty list when the configured limit is reached or the server has no more
     * matching rows to return.
     *
     * @return the next batch of rows, or an empty list if the iteration is finished
     */


    public List<QueryResultsWrapper.RowRecord> next() {
        if (limit != UNLIMITED && returnedCount >= limit) {
            iteratorCache.releaseCache(cacheIdInUse);
            return new ArrayList<>();
        }

        List<QueryResultsWrapper.RowRecord> ret;
        if (iteratorCache.size(cacheIdInUse) >= batchSize) {
            ret = iteratorCache.drain(cacheIdInUse, batchSize);
        } else {
            iteratorCache.releaseCache(cacheIdInUse);
            String currentExpr = setupNextExpr();
            logger.debug("Query iterator next expression: " + currentExpr);
            QueryResults response = executeQuery(currentExpr, offset, batchSize, this.sessionTs, QueryPhase.NEXT);
            List<QueryResultsWrapper.RowRecord> res = extractRowRecords(response);
            maybeCache(res);
            ret = new ArrayList<>(res.subList(0, Math.min(batchSize, res.size())));
        }
        ret = checkReachedLimit(ret);
        updateCursor(ret);
        returnedCount += ret.size();
        if (ret.isEmpty() || (limit != UNLIMITED && returnedCount >= limit)) {
            iteratorCache.releaseCache(cacheIdInUse);
        }
        return ret;
    }

    /**
     * Closes the query iterator and releases its resources.
     */


    public void close() {
        iteratorCache.releaseCache(cacheIdInUse);
    }

    /**
     * Captures the current iterator position as a resumable cursor. The cursor holds the
     * session timestamp, the last primary key returned, and (for element-filter iterators)
     * the last matched element offset, so pagination can continue in a new iterator.
     *
     * @return the resumable cursor capturing the current iterator position
     */


    public QueryIteratorCursor getCursor() {
        QueryIteratorCursor.QueryIteratorCursorBuilder builder = QueryIteratorCursor.builder()
                .sessionTs(sessionTs)
                .lastElementOffset(nextElementOffset == null ? null
                        : ((Number) nextElementOffset).longValue());
        if (nextId == null) {
            return builder.build();
        }
        if (primaryField.getDataType() == DataType.VarChar) {
            builder.strPk(String.valueOf(nextId));
        } else {
            builder.intPk(((Number) nextId).longValue());
        }
        return builder.build();
    }

    private void restoreFromCursor(QueryIteratorCursor cursor) {
        this.sessionTs = cursor.getSessionTs();
        this.nextId = cursor.getStrPk() != null ? cursor.getStrPk() : cursor.getIntPk();
        this.nextElementOffset = cursor.getLastElementOffset();
        this.cacheIdInUse = NO_CACHE_ID;
        this.offset = 0;
    }

    private void updateCursor(List<QueryResultsWrapper.RowRecord> res) {
        if (res.isEmpty()) {
            return;
        }
        nextId = res.get(res.size() - 1).get(primaryField.getName());
        // only track the element position when the page was genuinely expanded; a mis-detected
        // element_filter expression returns no element_indices, so a real "offset" field value
        // must not be mistaken for the matched element position
        if (expandedElementRows) {
            nextElementOffset = res.get(res.size() - 1).get(elementOffsetColumn);
        }
    }

    private List<QueryResultsWrapper.RowRecord> extractRowRecords(QueryResults response) {
        List<QueryResultsWrapper.RowRecord> records = new QueryResultsWrapper(response).getRowRecords();
        if (response.getElementIndicesCount() == 0) {
            expandedElementRows = false;
            return records;
        }
        if (response.getElementIndicesCount() != records.size()) {
            throw new ParamException(String.format(
                    "The element_indices count (%d) does not match the row count (%d)",
                    response.getElementIndicesCount(), records.size()));
        }

        // Mirror the C++ SDK: the server may return a real "offset" column (a user-requested
        // field or a dynamic field of that name), so store the matched element position under
        // a collision-free alias instead of clobbering the real value. Dynamic fields are
        // flattened per-row, so scan every record (a dynamic "offset" may appear only on some
        // rows), not just the first.
        Set<String> occupied = new HashSet<>();
        for (QueryResultsWrapper.RowRecord record : records) {
            occupied.addAll(record.getFieldValues().keySet());
        }
        elementOffsetColumn = Constant.OFFSET;
        while (occupied.contains(elementOffsetColumn)) {
            elementOffsetColumn = "_" + elementOffsetColumn;
        }
        expandedElementRows = true;

        List<QueryResultsWrapper.RowRecord> expandedRecords = new ArrayList<>();
        for (int i = 0; i < records.size(); i++) {
            QueryResultsWrapper.RowRecord record = records.get(i);
            for (Long elementOffset : response.getElementIndices(i).getIndices().getDataList()) {
                QueryResultsWrapper.RowRecord expandedRecord = new QueryResultsWrapper.RowRecord();
                expandedRecord.getFieldValues().putAll(record.getFieldValues());
                expandedRecord.getFieldValues().put(elementOffsetColumn, elementOffset);
                expandedRecords.add(expandedRecord);
            }
        }
        return expandedRecords;
    }

    private List<QueryResultsWrapper.RowRecord> checkReachedLimit(List<QueryResultsWrapper.RowRecord> ret) {
        if (limit == UNLIMITED) {
            return ret;
        }
        long leftCount = limit - returnedCount;
        if (leftCount >= ret.size()) {
            return ret;
        }

        return new ArrayList<>(ret.subList(0, (int) leftCount));
    }

    private void maybeCache(List<QueryResultsWrapper.RowRecord> ret) {
        if (ret.size() < 2 * batchSize) {
            return;
        }
        List<QueryResultsWrapper.RowRecord> cacheResult = ret.subList(batchSize, ret.size());
        cacheIdInUse = iteratorCache.cache(NO_CACHE_ID, cacheResult);
    }

    private String setupNextExpr() {
        String currentExpr = expr;
        if (nextId == null) {
            return currentExpr;
        }
        String pkOperator = hasElementCursor() ? ">=" : ">";
        String filteredPKStr;
        if (primaryField.getDataType() == DataType.VarChar) {
            filteredPKStr = primaryField.getName() + " " + pkOperator + " " + JsonUtils.toJson(nextId);
        } else {
            filteredPKStr = primaryField.getName() + " " + pkOperator + " " + nextId;
        }
        if (StringUtils.isEmpty(currentExpr)) {
            return filteredPKStr;
        }
        if (elementFilterIterator) {
            // element_filter() must stay the right-most operand of a logical AND, so the pk
            // cursor goes on the left
            return filteredPKStr + " and (" + currentExpr + ")";
        }
        return "(" + currentExpr + ") and " + filteredPKStr;
    }

    private boolean hasElementCursor() {
        return elementFilterIterator && nextElementOffset != null;
    }

    private QueryResults executeQuery(String expr, long offset, long limit, long ts, QueryPhase phase) {
        // Setting up the timestamp and seeking an offset do not need output fields.
        List<String> outputFields = new ArrayList<>();
        if (phase == QueryPhase.NEXT) {
            outputFields = queryIteratorReq.getOutputFields();
        }
        QueryReq.QueryReqBuilder queryReqBuilder = QueryReq.builder()
                .databaseName(queryIteratorReq.getDatabaseName())
                .collectionName(queryIteratorReq.getCollectionName())
                .partitionNames(queryIteratorReq.getPartitionNames())
                .consistencyLevel(queryIteratorReq.getConsistencyLevel())
                .outputFields(outputFields)
                .filter(expr)
                .offset(offset)
                .limit(limit)
                .ignoreGrowing(queryIteratorReq.isIgnoreGrowing())
                .timezone(queryIteratorReq.getTimezone())
                .filterTemplateValues(queryIteratorReq.getFilterTemplateValues())
                .rlsPrincipal(queryIteratorReq.getRlsPrincipal())
                .skipRls(queryIteratorReq.getSkipRls());
        // Extra query params (e.g. calc_distance) are only needed on the page-returning NEXT
        // queries: the SETUP_TS probe and the SEEK chunks only consume the pk cursor and the
        // session ts, so a param that computes server-side work per row (e.g. calc_distance)
        // would be wasted on every skipped seek row.
        if (phase == QueryPhase.NEXT) {
            queryReqBuilder.queryParams(queryIteratorReq.getQueryParams());
        }
        QueryReq queryReq = queryReqBuilder.build();

        QueryRequest queryRequest = vectorUtils.ConvertToGrpcQueryRequest(queryReq);
        QueryRequest.Builder builder = queryRequest.toBuilder();
        if (StringUtils.isNotEmpty(clusterId)) {
            builder.addQueryParams(KeyValuePair.newBuilder()
                    .setKey(Constant.CLUSTER_ID)
                    .setValue(clusterId)
                    .build());
        }
        // An element-filter seek must run with iterator=true: the server interprets the offset
        // of an element-filter query in matched-element terms and only accepts the
        // query_iter_last_pk / query_iter_last_element_offset resume params when iterator=true
        // (mirroring the C++ SDK). A plain seek stays a strict iterator=false query.
        boolean iterator = phase != QueryPhase.SEEK || elementFilterIterator;
        boolean reduceStopForBest = phase == QueryPhase.SEEK
                ? false
                : queryIteratorReq.isReduceStopForBest();
        // reduce stop for best
        builder.addQueryParams(KeyValuePair.newBuilder()
                .setKey(Constant.REDUCE_STOP_FOR_BEST)
                .setValue(String.valueOf(reduceStopForBest))
                .build());

        // iterator
        builder.addQueryParams(KeyValuePair.newBuilder()
                .setKey(Constant.ITERATOR_FIELD)
                .setValue(String.valueOf(iterator))
                .build());

        builder.addQueryParams(KeyValuePair.newBuilder()
                .setKey(Constant.COLLECTION_ID)
                .setValue(String.valueOf(collectionID))
                .build());

        if (hasElementCursor()) {
            builder.addQueryParams(KeyValuePair.newBuilder()
                    .setKey(Constant.QUERY_ITER_LAST_PK)
                    .setValue(String.valueOf(nextId))
                    .build());
            builder.addQueryParams(KeyValuePair.newBuilder()
                    .setKey(Constant.QUERY_ITER_LAST_ELEMENT_OFFSET)
                    .setValue(String.valueOf(nextElementOffset))
                    .build());
        }

        // pass the session ts to query interface
        builder.setGuaranteeTimestamp(ts).build();

        // consistency flags (use_default_consistency / consistency_level) are set by
        // ConvertToGrpcQueryRequest() above, so an explicitly requested level survives the
        // toBuilder() copy; do not override them here (see issue #2241)

        QueryResults response = rpcUtils.retry(() -> blockingStub.get().query(builder.build()));
        String title = String.format("QueryRequest collectionName:%s", queryIteratorReq.getCollectionName());
        rpcUtils.handleResponse(title, response.getStatus());
        return response;
    }

    private enum QueryPhase {
        SETUP_TS,
        SEEK,
        NEXT
    }
}
