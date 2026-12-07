package com.zilliz.milvustestv2.others;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import io.milvus.grpc.CancelRequestsResponse;
import io.milvus.grpc.ListRunningRequestsResponse;
import io.milvus.grpc.MilvusServiceGrpc;
import io.milvus.grpc.Status;
import io.milvus.shaded.io.grpc.CallOptions;
import io.milvus.shaded.io.grpc.Channel;
import io.milvus.shaded.io.grpc.ClientCall;
import io.milvus.shaded.io.grpc.Metadata;
import io.milvus.shaded.io.grpc.MethodDescriptor;
import io.milvus.v2.client.ConnectConfig;
import io.milvus.v2.client.MilvusClientV2;
import io.milvus.v2.common.ConsistencyLevel;
import io.milvus.v2.common.DataType;
import io.milvus.v2.common.IndexParam;
import io.milvus.v2.exception.MilvusClientException;
import io.milvus.v2.service.collection.request.AddFieldReq;
import io.milvus.v2.service.collection.request.CreateCollectionReq;
import io.milvus.v2.service.collection.request.DropCollectionReq;
import io.milvus.v2.service.collection.request.LoadCollectionReq;
import io.milvus.v2.service.index.request.CreateIndexReq;
import io.milvus.v2.service.database.request.CreateDatabaseReq;
import io.milvus.v2.service.database.request.DropDatabaseReq;
import io.milvus.v2.service.rbac.request.CreateRoleReq;
import io.milvus.v2.service.rbac.request.CreateUserReq;
import io.milvus.v2.service.rbac.request.DropRoleReq;
import io.milvus.v2.service.rbac.request.DropUserReq;
import io.milvus.v2.service.rbac.request.GrantRoleReq;
import io.milvus.v2.service.rbac.request.GrantPrivilegeReqV2;
import io.milvus.v2.service.rbac.request.RevokePrivilegeReqV2;
import io.milvus.v2.service.rbac.request.RevokeRoleReq;
import io.milvus.v2.service.utility.request.CancelRequestsReq;
import io.milvus.v2.service.utility.request.FlushReq;
import io.milvus.v2.service.utility.request.ListRunningRequestsReq;
import io.milvus.v2.service.utility.response.CancelRequestsResp;
import io.milvus.v2.service.utility.response.ListRunningRequestsResp;
import io.milvus.v2.service.utility.response.RunningRequestInfo;
import io.milvus.v2.service.utility.response.RunningRequestNodeResult;
import io.milvus.v2.service.vector.request.InsertReq;
import io.milvus.v2.service.vector.request.AnnSearchReq;
import io.milvus.v2.service.vector.request.HybridSearchReq;
import io.milvus.v2.service.vector.request.QueryReq;
import io.milvus.v2.service.vector.request.ranker.RRFRanker;
import org.testng.annotations.DataProvider;
import io.milvus.v2.service.vector.request.SearchReq;
import io.milvus.v2.service.vector.request.data.BaseVector;
import io.milvus.v2.service.vector.request.data.FloatVec;
import io.milvus.v2.service.vector.response.SearchResp;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.Collections;
import java.util.List;
import java.util.HashSet;
import java.util.Set;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Native List/Cancel acceptance tests for a disposable Milvus cluster with exactly two
 * authorized Proxies. Supply their direct endpoints with {@code -Duri} (Proxy A) and
 * {@code -Drr.proxyB.uri}, their server IDs with {@code -Drr.proxyA.id} and
 * {@code -Drr.proxyB.id}, and an administrative credential with {@code -Dtoken}.
 * Run specifically with {@code -Dtest=RunningRequestsTest}; exclude this class from
 * test plans that lack the required topology.
 *
 * <p>Workload cases create, index and load disposable collections. Defaults are
 * 100,000 rows per collection and 16,384 query vectors. In constrained QA environments,
 * set {@code -Drr.rows} and {@code -Drr.nq}; smaller inputs can miss the observation
 * window and will fail rather than report a successful cancellation.
 */
public class RunningRequestsTest {
    private static final int ROWS = Integer.getInteger("rr.rows", 100000);
    private static final int NQ = Integer.getInteger("rr.nq", 16384);
    private static final int INSERT_BATCH = 5000;
    private MilvusClientV2 client;
    private MilvusClientV2 peerClient;
    private long nodeId;
    private long peerId;
    private Set<Long> proxyIds;

    @BeforeMethod(alwaysRun = true)
    public void connect() {
        Assert.assertTrue(NQ >= 10 && ROWS >= NQ, "Require rr.rows >= rr.nq >= 10");
        String uri = System.getProperty("uri");
        String peerUri = System.getProperty("rr.proxyB.uri");
        Assert.assertTrue(uri != null && peerUri != null && !uri.equals(peerUri),
                "Provide distinct direct Proxy endpoints via uri and rr.proxyB.uri");
        String token = System.getProperty("token", "root:Milvus");
        client = connectTo(uri, token);
        peerClient = connectTo(peerUri, token);
        ListRunningRequestsResp result = list("missing_" + UUID.randomUUID());
        String owner = System.getProperty("rr.proxyA.id");
        String peer = System.getProperty("rr.proxyB.id");
        Assert.assertTrue(owner != null && peer != null, "Both Proxy IDs are required");
        nodeId = Long.parseLong(owner);
        proxyIds = new HashSet<>();
        proxyIds.add(nodeId);
        peerId = Long.parseLong(peer);
        proxyIds.add(peerId);
        Assert.assertEquals(proxyIds.size(), 2, "Expected distinct Proxy IDs");
        assertListAnswered(result.getNodeResults());
    }

    private MilvusClientV2 connectTo(String uri, String token) {
        return new MilvusClientV2(ConnectConfig.builder()
                .uri(uri).token(token).rpcDeadlineMs(120000L).build());
    }

    @AfterMethod(alwaysRun = true)
    public void close() {
        try {
            if (peerClient != null) {
                peerClient.close();
            }
        } finally {
            if (client != null) {
                client.close();
            }
        }
    }

    private Set<Long> answered(List<RunningRequestNodeResult> nodes) {
        Set<Long> ids = new HashSet<>();
        Assert.assertFalse(nodes.isEmpty(), "No Proxy answered");
        for (RunningRequestNodeResult node : nodes) {
            Assert.assertTrue(node.isSuccess(), "Proxy failed: " + node.getNodeId());
            Assert.assertFalse(node.getUnimplemented(), "Proxy does not implement List/Cancel");
            Assert.assertTrue(node.getNodeId() > 0, "Invalid Proxy ID");
            Assert.assertTrue(ids.add(node.getNodeId()), "Duplicate Proxy response");
        }
        return ids;
    }

    private void assertListAnswered(List<RunningRequestNodeResult> nodes) {
        Assert.assertEquals(answered(nodes), proxyIds, "List must include all configured Proxies");
    }

    private void assertCancelAnswered(List<RunningRequestNodeResult> nodes, boolean requireOwner) {
        Set<Long> ids = answered(nodes);
        Assert.assertTrue(proxyIds.containsAll(ids), "Cancel answered by an unexpected Proxy");
        if (requireOwner) {
            Assert.assertTrue(ids.contains(nodeId), "Search owner did not answer Cancel");
        }
    }

    private ListRunningRequestsResp list(String collection) {
        return peerClient.listRunningRequests(ListRunningRequestsReq.builder()
                .collectionName(collection).build());
    }

    @DataProvider(name = "partialProxyModes")
    public Object[][] partialProxyModes() {
        return new Object[][]{{false}, {true}};
    }

    @Test(groups = {"Smoke"}, dataProvider = "partialProxyModes")
    public void partialProxyResponsesPreserveKnownAndUndeterminedRequests(boolean oldProxy) {
        Status ok = Status.newBuilder().setCode(0).build();
        int failureCode = oldProxy ? 12 : 65535;
        String failureReason = oldProxy ? "unimplemented" : "node unreachable";
        io.milvus.grpc.RunningRequestNodeResult answered = io.milvus.grpc.RunningRequestNodeResult.newBuilder()
                .setNodeId(nodeId).setStatus(ok).build();
        io.milvus.grpc.RunningRequestNodeResult incomplete = io.milvus.grpc.RunningRequestNodeResult.newBuilder()
                .setNodeId(peerId).setUnimplemented(oldProxy)
                .setStatus(Status.newBuilder().setCode(failureCode).setReason(failureReason)).build();
        io.milvus.grpc.RunningRequestInfo record = io.milvus.grpc.RunningRequestInfo.newBuilder()
                .setRequestId("known-request").setProxyId(nodeId).build();
        peerClient.setBlockingStub(MilvusServiceGrpc.newBlockingStub(new Channel() {
            @Override
            public String authority() {
                return "running-requests-test";
            }

            @Override
            public <Req, Resp> ClientCall<Req, Resp> newCall(MethodDescriptor<Req, Resp> method,
                                                             CallOptions options) {
                Object response;
                if (method.getFullMethodName().equals(MilvusServiceGrpc.getListRunningRequestsMethod().getFullMethodName())) {
                    response = ListRunningRequestsResponse.newBuilder().setStatus(ok).addRequests(record)
                            .addNodeResults(answered).addNodeResults(incomplete).build();
                } else if (method.getFullMethodName().equals(MilvusServiceGrpc.getCancelRequestsMethod().getFullMethodName())) {
                    response = CancelRequestsResponse.newBuilder().setStatus(ok).addCanceled(record)
                            .addNotFound("known-missing").addUndetermined("unconfirmed")
                            .addNodeResults(answered).addNodeResults(incomplete).build();
                } else {
                    throw new AssertionError("Unexpected RPC: " + method.getFullMethodName());
                }
                return reply(response);
            }
        }));
        ListRunningRequestsResp listed = peerClient.listRunningRequests(ListRunningRequestsReq.builder().build());
        Assert.assertEquals(listed.getRequests().size(), 1);
        Assert.assertEquals(listed.getRequests().get(0).getRequestId(), "known-request");
        assertPartialNodes(listed.getNodeResults(), oldProxy, failureCode, failureReason);
        CancelRequestsResp canceled = peerClient.cancelRequests(CancelRequestsReq.builder()
                .requestIds(Arrays.asList("known-request", "known-missing", "unconfirmed")).build());
        Assert.assertEquals(canceled.getCanceled().size(), 1);
        Assert.assertEquals(canceled.getCanceled().get(0).getRequestId(), "known-request");
        Assert.assertEquals(canceled.getNotFound(), Collections.singletonList("known-missing"));
        Assert.assertEquals(canceled.getUndetermined(), Collections.singletonList("unconfirmed"));
        assertPartialNodes(canceled.getNodeResults(), oldProxy, failureCode, failureReason);
    }

    private void assertPartialNodes(List<RunningRequestNodeResult> results, boolean oldProxy,
                                    int failureCode, String failureReason) {
        Map<Long, RunningRequestNodeResult> nodes = results.stream().collect(Collectors.toMap(
                RunningRequestNodeResult::getNodeId, Function.identity()));
        Assert.assertEquals(nodes.keySet(), proxyIds);
        Assert.assertTrue(nodes.get(nodeId).isSuccess());
        Assert.assertFalse(nodes.get(nodeId).getUnimplemented());
        RunningRequestNodeResult incomplete = nodes.get(peerId);
        Assert.assertFalse(incomplete.isSuccess());
        Assert.assertEquals(incomplete.getUnimplemented(), Boolean.valueOf(oldProxy));
        Assert.assertEquals(incomplete.getErrorCode(), Integer.valueOf(failureCode));
        Assert.assertEquals(incomplete.getReason(), failureReason);
    }

    private static <Req, Resp> ClientCall<Req, Resp> reply(Object response) {
        return new ClientCall<Req, Resp>() {
            private Listener<Resp> listener;
            @Override public void start(Listener<Resp> value, Metadata headers) { listener = value; }
            @Override public void request(int count) {}
            @Override public void cancel(String message, Throwable cause) {}
            @Override public void sendMessage(Req request) {}
            @Override
            @SuppressWarnings("unchecked")
            public void halfClose() {
                listener.onHeaders(new Metadata());
                listener.onMessage((Resp) response);
                listener.onClose(io.milvus.shaded.io.grpc.Status.OK, new Metadata());
            }
        };
    }

    @DataProvider(name = "unknownBatchSizes")
    public Object[][] unknownBatchSizes() {
        return new Object[][]{{0}, {1}, {1024}};
    }

    @Test(groups = {"Smoke"}, dataProvider = "unknownBatchSizes")
    public void emptyListAndUnknownId(int count) {
        String missing = "unknown_" + UUID.randomUUID().toString().replace("-", "");
        ListRunningRequestsResp result = list(missing);
        assertListAnswered(result.getNodeResults());
        Assert.assertTrue(result.getRequests().isEmpty());
        List<String> ids = new ArrayList<>();
        if (count == 0) {
            ids.add("");
        } else {
            for (int i = 0; i < count; i++) {
                ids.add(missing + "_" + i);
            }
        }
        CancelRequestsResp canceled = client.cancelRequests(CancelRequestsReq.builder().requestIds(ids).build());
        assertListAnswered(canceled.getNodeResults());
        Assert.assertEquals(new HashSet<>(canceled.getNotFound()), new HashSet<>(ids));
        Assert.assertEquals(canceled.getNotFound().size(), ids.size());
        Assert.assertTrue(canceled.getCanceled().isEmpty());
        Assert.assertTrue(canceled.getUndetermined().isEmpty());
    }

    @DataProvider(name = "managementPermissions")
    public Object[][] managementPermissions() {
        return new Object[][]{
                {Collections.emptyList(), false, false},
                {Collections.singletonList("ListRunningRequests"), true, false},
                {Collections.singletonList("CancelRequests"), false, true},
                {Arrays.asList("ListRunningRequests", "CancelRequests"), true, true},
                {Collections.singletonList("ClusterReadOnly"), true, false},
                {Collections.singletonList("ClusterReadWrite"), true, true},
                {Collections.singletonList("ClusterAdmin"), true, true},
                {Arrays.asList("ListRunningRequests", "CancelRequests", "REVOKE"), true, false},
                {Arrays.asList("Search", "DescribeCollection", "SELF"), true, true},
        };
    }

    @Test(groups = {"Smoke"}, dataProvider = "managementPermissions")
    public void crossUserListAndCancelPermissions(List<String> privileges, boolean canList, boolean canCancel)
            throws Exception {
        String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        String role = "rr_role_" + suffix;
        String user = "rr_user_" + suffix;
        String password = "Qa7" + suffix;
        String owner = System.getProperty("token", "root:Milvus").split(":", 2)[0];
        String unknown = "999999-unknown-" + suffix;
        boolean self = privileges.contains("SELF");
        boolean revoke = privileges.contains("REVOKE");
        String collection = "rr_permissions_" + suffix;
        createCollection(client, collection);
        try (AutoCloseable dropCollection = () -> client.dropCollection(
                DropCollectionReq.builder().collectionName(collection).build())) {
            List<BaseVector> vectors = prepareWorkload(client, collection);
            exercisePermissions(privileges, canList, canCancel, role, user, password, owner, unknown,
                    self, revoke, collection, vectors);
        }
    }

    private void exercisePermissions(List<String> privileges, boolean canList, boolean canCancel,
                                     String role, String user, String password, String owner, String unknown,
                                     boolean self, boolean revoke, String collection, List<BaseVector> vectors)
            throws Exception {
        peerClient.createRole(CreateRoleReq.builder().roleName(role).build());
        try (AutoCloseable dropRole = () -> peerClient.dropRole(DropRoleReq.builder().roleName(role).build())) {
            peerClient.createUser(CreateUserReq.builder().userName(user).password(password).build());
            try (AutoCloseable dropUser = () -> peerClient.dropUser(DropUserReq.builder().userName(user).build())) {
                peerClient.grantRole(GrantRoleReq.builder().userName(user).roleName(role).build());
                List<String> granted = new ArrayList<>();
                try (AutoCloseable revokeRole = () -> peerClient.revokeRole(
                        RevokeRoleReq.builder().userName(user).roleName(role).build())) {
                    try (AutoCloseable revokePrivileges = () -> {
                        for (String privilege : granted) {
                            peerClient.revokePrivilegeV2(RevokePrivilegeReqV2.builder().roleName(role)
                                    .privilege(privilege).dbName("*").collectionName("*").build());
                        }
                    }) {
                        for (String privilege : privileges) {
                            if ("SELF".equals(privilege) || "REVOKE".equals(privilege)) {
                                continue;
                            }
                            peerClient.grantPrivilegeV2(GrantPrivilegeReqV2.builder().roleName(role)
                                    .privilege(privilege).dbName("*").collectionName("*").build());
                            granted.add(privilege);
                        }
                        MilvusClientV2 operator = connectTo(System.getProperty("rr.proxyB.uri"), user + ":" + password);
                        try (AutoCloseable closeOperator = operator::close) {
                            assertPermission(canList, () -> {
                                ListRunningRequestsResp result = operator.listRunningRequests(
                                        ListRunningRequestsReq.builder().user(self ? "" : owner).collectionName(unknown).build());
                                assertListAnswered(result.getNodeResults());
                                Assert.assertTrue(result.getRequests().isEmpty());
                            });
                            Runnable probe = () -> {
                                CancelRequestsResp result = operator.cancelRequests(CancelRequestsReq.builder()
                                        .user(self ? "" : owner).requestIds(Collections.singletonList(unknown)).build());
                                assertNotFound(result, unknown);
                            };
                            assertPermission(canCancel || revoke, probe);
                            if (revoke) {
                                peerClient.revokePrivilegeV2(RevokePrivilegeReqV2.builder().roleName(role)
                                        .privilege("CancelRequests").dbName("*").collectionName("*").build());
                                granted.remove("CancelRequests");
                                awaitDenial(probe);
                            }
                            verifyLivePermissions(operator, user, password, owner, collection, vectors,
                                    canList, canCancel, self);
                        }
                    }
                }
            }
        }
    }

    private void assertNotFound(CancelRequestsResp result, String id) {
        Assert.assertEquals(result.getNotFound(), Collections.singletonList(id));
        Assert.assertTrue(result.getCanceled().isEmpty());
        Assert.assertTrue(result.getUndetermined().isEmpty());
    }

    private void awaitDenial(Runnable probe) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        do {
            try {
                probe.run();
            } catch (MilvusClientException error) {
                Assert.assertEquals(error.getServerErrCode(), 1401);
                return;
            }
            Thread.sleep(200);
        } while (System.nanoTime() < deadline);
        Assert.fail("Cancel privilege revocation did not propagate");
    }

    private void verifyLivePermissions(MilvusClientV2 operator, String user, String password, String owner,
                                       String collection, List<BaseVector> vectors,
                                       boolean canList, boolean canCancel, boolean self) throws Exception {
        MilvusClientV2 sender = self ? connectTo(System.getProperty("uri"), user + ":" + password) : client;
        ExecutorService executor = Executors.newFixedThreadPool(self ? 2 : 1);
        Future<Object> target = null;
        Future<Object> other = null;
        try {
            Object baseline = canCancel && !self ? null :
                    execute(client, "Search", collection, vectors, "id >= 0", 10);
            target = executor.submit(() -> execute(sender, "Search", collection, vectors, "id >= 0", 10));
            String id = awaitSearch(target, collection, self ? user : owner);
            String otherId = null;
            if (self) {
                other = executor.submit(() -> execute(client, "Search", collection, vectors, "id >= -1", 10));
                otherId = awaitOtherSearch(target, other, collection, owner, id);
            }
            String filterUser = self ? "" : owner;
            assertPermission(canList, () -> {
                ListRunningRequestsResp visible = operator.listRunningRequests(ListRunningRequestsReq.builder()
                        .collectionName(collection).user(filterUser).build());
                assertListAnswered(visible.getNodeResults());
                Assert.assertTrue(visible.getRequests().stream().anyMatch(row -> id.equals(row.getRequestId())));
                if (self) {
                    Assert.assertTrue(visible.getRequests().stream().allMatch(row -> user.equals(row.getUser())),
                            "Default List leaked another user's request");
                }
            });
            if (!canList) {
                ListRunningRequestsResp own = operator.listRunningRequests(
                        ListRunningRequestsReq.builder().collectionName(collection).build());
                assertListAnswered(own.getNodeResults());
                Assert.assertTrue(own.getRequests().stream().noneMatch(row -> id.equals(row.getRequestId())));
            }
            String reason = "java-permission-" + UUID.randomUUID();
            Assert.assertFalse(target.isDone() || (other != null && other.isDone()),
                    "Search completed before the permission check");
            CancelRequestsReq request = self
                    ? CancelRequestsReq.builder().requestIds(Arrays.asList(id, otherId)).build()
                    : CancelRequestsReq.builder().requestIds(Collections.singletonList(id)).user(filterUser)
                            .reason(reason).build();
            if (canCancel) {
                CancelRequestsResp result = operator.cancelRequests(request);
                assertCancelAnswered(result.getNodeResults(), true);
                Assert.assertEquals(result.getCanceled().size(), 1);
                Assert.assertEquals(result.getCanceled().get(0).getRequestId(), id);
                Assert.assertEquals(result.getNotFound(),
                        self ? Collections.singletonList(otherId) : Collections.emptyList());
                Assert.assertTrue(result.getUndetermined().isEmpty());
                assertCanceledAndUnregistered(target, self ? "request canceled" : reason, collection, id);
                if (other != null) {
                    Assert.assertEquals(other.get(120, TimeUnit.SECONDS), baseline,
                            "Default Cancel changed another user's Search result");
                }
            } else {
                assertPermission(false, () -> operator.cancelRequests(request));
                assertNotFound(operator.cancelRequests(CancelRequestsReq.builder()
                        .requestIds(Collections.singletonList(id)).build()), id);
                Assert.assertEquals(target.get(120, TimeUnit.SECONDS), baseline);
            }
        } finally {
            try {
                if (target != null && !target.isDone()) {
                    target.cancel(true);
                }
                if (other != null && !other.isDone()) {
                    other.cancel(true);
                }
                executor.shutdownNow();
                executor.awaitTermination(120, TimeUnit.SECONDS);
            } finally {
                if (self) {
                    sender.close();
                }
            }
        }
    }

    private String awaitOtherSearch(Future<?> target, Future<?> other, String collection, String owner,
                                    String targetId) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        do {
            ListRunningRequestsResp response = list(collection);
            assertListAnswered(response.getNodeResults());
            Set<String> ids = response.getRequests().stream().map(RunningRequestInfo::getRequestId)
                    .collect(Collectors.toSet());
            if (ids.contains(targetId) && ids.size() == 2) {
                RunningRequestInfo row = response.getRequests().stream()
                        .filter(item -> !targetId.equals(item.getRequestId())).findFirst().get();
                Assert.assertEquals(row.getUser(), owner);
                Assert.assertEquals(row.getProxyId(), Long.valueOf(nodeId));
                return row.getRequestId();
            }
            Assert.assertFalse(target.isDone() || other.isDone(), "Both owners must be in flight together");
            Thread.sleep(10);
        } while (System.nanoTime() < deadline);
        throw new AssertionError("List did not capture both users' searches");
    }

    private String awaitSearch(Future<?> target, String collection, String owner) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        do {
            ListRunningRequestsResp response = list(collection);
            assertListAnswered(response.getNodeResults());
            if (!response.getRequests().isEmpty()) {
                Assert.assertEquals(response.getRequests().size(), 1);
                RunningRequestInfo row = response.getRequests().get(0);
                Assert.assertEquals(row.getProxyId(), Long.valueOf(nodeId));
                Assert.assertEquals(row.getUser(), owner);
                Assert.assertEquals(row.getType(), "Search");
                Assert.assertTrue(row.getCancellable());
                return row.getRequestId();
            }
            Assert.assertFalse(target.isDone(), "Search completed before List captured it");
            Thread.sleep(10);
        } while (System.nanoTime() < deadline);
        throw new AssertionError("List did not capture Search");
    }

    private void assertPermission(boolean allowed, Runnable action) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (true) {
            try {
                action.run();
                Assert.assertTrue(allowed, "Cross-user operation succeeded without privilege");
                return;
            } catch (MilvusClientException error) {
                Assert.assertEquals(error.getServerErrCode(), 1401);
                if (!allowed) {
                    return;
                }
                Assert.assertTrue(System.nanoTime() < deadline, "Management privilege did not propagate");
                Thread.sleep(200);
            }
        }
    }

    @DataProvider(name = "requestTypes")
    public Object[][] requestTypes() {
        return new Object[][]{{"Search"}, {"Query"}, {"HybridSearch"}};
    }

    @Test(groups = {"Smoke"}, dataProvider = "requestTypes")
    public void cancelBatchAcrossProxiesAndImmediatelyUnregister(String kind) throws Exception {
        final int nq = NQ;
        final int topK = 10;
        String collection = "running_requests_" + UUID.randomUUID().toString().replace("-", "");
        String reason = "java-cross-proxy-" + UUID.randomUUID() + String.join("",
                Collections.nCopies(1024, "取消原因")) + "-end";
        createCollection(client, collection);
        // Register cleanup only after creation. If the test fails, preserve that error.
        try (AutoCloseable dropCollection = () -> client.dropCollection(
                DropCollectionReq.builder().collectionName(collection).build())) {
            ExecutorService executor = Executors.newFixedThreadPool(3);
            Future<Object> target = null;
            Future<Object> peerTarget = null;
            Future<Object> controlTarget = null;
            try {
                List<BaseVector> vectors = prepareWorkload(client, collection);
                Object baseline = execute(peerClient, kind, collection, vectors, "id >= -2", topK);
                target = executor.submit(() -> execute(client, kind, collection, vectors, "id >= 0", topK));
                peerTarget = executor.submit(() -> execute(peerClient, kind, collection, vectors, "id >= -1", topK));
                controlTarget = executor.submit(() -> execute(peerClient, kind, collection, vectors, "id >= -2", topK));
                String controlId = null;
                Map<Long, RunningRequestInfo> running = Collections.emptyMap();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                while (System.nanoTime() < deadline) {
                    ListRunningRequestsResp listed = list(collection);
                    assertListAnswered(listed.getNodeResults());
                    if (listed.getRequests().size() == 3) {
                        List<RunningRequestInfo> controls = listed.getRequests().stream()
                                .filter(row -> row.getExpr().startsWith("id >= -2")).collect(Collectors.toList());
                        Assert.assertEquals(controls.size(), 1, "Expected exactly one control request");
                        controlId = controls.get(0).getRequestId();
                        running = listed.getRequests().stream()
                                .filter(row -> !row.getExpr().startsWith("id >= -2"))
                                .collect(Collectors.toMap(RunningRequestInfo::getProxyId, Function.identity()));
                        break;
                    }
                    Assert.assertFalse(target.isDone() || peerTarget.isDone() || controlTarget.isDone(),
                            "A request finished before List captured target and control");
                    Thread.sleep(10);
                }
                Assert.assertEquals(running.keySet(), proxyIds, "Expected a Search on each Proxy");
                for (RunningRequestInfo request : running.values()) {
                    Assert.assertEquals(request.getType(), kind);
                    Assert.assertEquals(request.getCollectionName(), collection);
                    Assert.assertEquals(request.getDatabaseName(), "default");
                    if (!"Query".equals(kind)) {
                        Assert.assertEquals(request.getNq().longValue(), "HybridSearch".equals(kind) ? 2L * nq : nq);
                        Assert.assertEquals(request.getTopK().longValue(), (long) topK);
                    }
                    Assert.assertTrue(request.getCancellable());
                    Assert.assertFalse(request.getRequestId().isEmpty());
                }
                List<String> ids = Arrays.asList(running.get(nodeId).getRequestId(),
                        running.get(peerId).getRequestId());
                Assert.assertNotEquals(ids.get(0), ids.get(1));
                String missing = "999999-unknown-" + UUID.randomUUID();
                Assert.assertNotNull(controlId, "List did not capture control");
                for (ListRunningRequestsReq filter : Arrays.asList(
                        ListRunningRequestsReq.builder().collectionName(collection).build(),
                        ListRunningRequestsReq.builder().databaseName("default")
                                .user(System.getProperty("token", "root:Milvus").split(":", 2)[0])
                                .minElapsedMs(0L).build())) {
                    ListRunningRequestsResp filtered = peerClient.listRunningRequests(filter);
                    assertListAnswered(filtered.getNodeResults());
                    Set<String> visible = filtered.getRequests().stream()
                            .map(RunningRequestInfo::getRequestId).collect(Collectors.toSet());
                    Assert.assertTrue(visible.containsAll(ids), "Positive List filter lost a target");
                }
                for (long elapsed : new long[]{-1L, 1_000_000_000L, Long.MAX_VALUE}) {
                    ListRunningRequestsResp filtered = peerClient.listRunningRequests(
                            ListRunningRequestsReq.builder().collectionName(collection).minElapsedMs(elapsed).build());
                    assertListAnswered(filtered.getNodeResults());
                    Set<String> visible = filtered.getRequests().stream().map(RunningRequestInfo::getRequestId)
                            .collect(Collectors.toSet());
                    for (String id : ids) {
                        Assert.assertEquals(visible.contains(id), elapsed < 0, "Unexpected elapsed filter result");
                    }
                }
                ListRunningRequestsResp absent = list("absent_" + UUID.randomUUID());
                assertListAnswered(absent.getNodeResults());
                Assert.assertTrue(absent.getRequests().isEmpty());
                Assert.assertFalse(target.isDone() || peerTarget.isDone() || controlTarget.isDone(),
                        "A request finished before Cancel");
                CancelRequestsResp canceled = peerClient.cancelRequests(CancelRequestsReq.builder()
                        .requestIds(Arrays.asList(ids.get(0), ids.get(1), ids.get(0), missing)).reason(reason).build());
                assertListAnswered(canceled.getNodeResults());
                Map<String, List<RunningRequestInfo>> snapshots = canceled.getCanceled().stream()
                        .collect(Collectors.groupingBy(RunningRequestInfo::getRequestId));
                Assert.assertEquals(snapshots.keySet(), new HashSet<>(ids));
                for (int i = 0; i < ids.size(); i++) {
                    long expectedOwner = i == 0 ? nodeId : peerId;
                    List<RunningRequestInfo> records = snapshots.get(ids.get(i));
                    Assert.assertTrue(records.stream().allMatch(row -> row.getProxyId() == expectedOwner),
                            "Cancel returned the wrong owner");
                    Assert.assertEquals(records.stream().filter(row -> "Running".equals(row.getState())
                            || "Queued".equals(row.getState())).count(), 1L, "Expected one live cancellation");
                    Assert.assertTrue(records.stream().allMatch(row -> Arrays.asList("Queued", "Running", "Canceling")
                            .contains(row.getState())), "Unexpected cancellation state");
                }
                Assert.assertEquals(Collections.frequency(canceled.getNotFound(), missing), 1);
                Assert.assertTrue(canceled.getNotFound().stream().allMatch(
                        id -> missing.equals(id) || ids.get(0).equals(id)));
                Assert.assertTrue(canceled.getUndetermined().isEmpty());
                assertCanceledAndUnregistered(target, reason, collection, ids.get(0));
                assertCanceledAndUnregistered(peerTarget, reason, collection, ids.get(1));
                CancelRequestsResp repeated = client.cancelRequests(
                        CancelRequestsReq.builder().requestIds(ids).build());
                assertListAnswered(repeated.getNodeResults());
                Assert.assertEquals(new HashSet<>(repeated.getNotFound()), new HashSet<>(ids));
                Assert.assertEquals(repeated.getNotFound().size(), ids.size());
                Assert.assertTrue(repeated.getCanceled().isEmpty());
                Assert.assertTrue(repeated.getUndetermined().isEmpty());
                Assert.assertEquals(controlTarget.get(120, TimeUnit.SECONDS), baseline,
                        "Cancel changed the concurrent control result");
                String completedControl = controlId;
                ListRunningRequestsResp finalList = list(collection);
                assertListAnswered(finalList.getNodeResults());
                Assert.assertTrue(finalList.getRequests().stream().noneMatch(
                        row -> completedControl.equals(row.getRequestId()) || ids.contains(row.getRequestId())));
            } finally {
                if (target != null && !target.isDone()) {
                    target.cancel(true);
                }
                if (peerTarget != null && !peerTarget.isDone()) {
                    peerTarget.cancel(true);
                }
                if (controlTarget != null && !controlTarget.isDone()) {
                    controlTarget.cancel(true);
                }
                executor.shutdownNow();
                executor.awaitTermination(120, TimeUnit.SECONDS);
            }
        }
    }

    @Test(groups = {"Smoke"})
    public void databaseFilterSeparatesLiveSearchesOnSameNamedCollections() throws Exception {
        String suffix = UUID.randomUUID().toString().replace("-", "");
        String database = "rr_db_" + suffix;
        String collection = "rr_collection_" + suffix;
        String token = System.getProperty("token", "root:Milvus");
        client.createDatabase(CreateDatabaseReq.builder().databaseName(database).build());
        try (AutoCloseable dropDatabase = () -> client.dropDatabase(
                DropDatabaseReq.builder().databaseName(database).build())) {
            MilvusClientV2 otherDatabase = connectTo(System.getProperty("uri"), token);
            try (AutoCloseable closeDatabaseClient = otherDatabase::close) {
                otherDatabase.useDatabase(database);
                createCollection(otherDatabase, collection);
                try (AutoCloseable dropOther = () -> otherDatabase.dropCollection(
                        DropCollectionReq.builder().collectionName(collection).build())) {
                    createCollection(client, collection);
                    try (AutoCloseable dropDefault = () -> client.dropCollection(
                            DropCollectionReq.builder().collectionName(collection).build())) {
                        List<BaseVector> vectors = prepareWorkload(client, collection);
                        prepareWorkload(otherDatabase, collection);
                        checkDatabaseIsolation(otherDatabase, database, collection, vectors);
                    }
                }
            }
        }
    }

    private void checkDatabaseIsolation(MilvusClientV2 otherDatabase, String database, String collection,
                                        List<BaseVector> vectors) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        Future<Object> first = executor.submit(() -> execute(client, "Search", collection, vectors, "id >= 0", 10));
        Future<Object> second = executor.submit(() -> execute(otherDatabase, "Search", collection, vectors, "id >= 0", 10));
        try {
            Map<String, String> active = Collections.emptyMap();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            do {
                ListRunningRequestsResp response = list(collection);
                assertListAnswered(response.getNodeResults());
                if (response.getRequests().size() == 2) {
                    for (RunningRequestInfo row : response.getRequests()) {
                        Assert.assertEquals(row.getProxyId(), Long.valueOf(nodeId));
                        Assert.assertEquals(row.getType(), "Search");
                        Assert.assertTrue(row.getCancellable());
                    }
                    active = response.getRequests().stream().collect(Collectors.toMap(
                            RunningRequestInfo::getDatabaseName, RunningRequestInfo::getRequestId));
                    break;
                }
                Assert.assertFalse(first.isDone() || second.isDone(), "Search ended before both databases were visible");
                Thread.sleep(10);
            } while (System.nanoTime() < deadline);
            Assert.assertEquals(active.keySet(), new HashSet<>(Arrays.asList("default", database)));
            for (Map.Entry<String, String> entry : active.entrySet()) {
                ListRunningRequestsResp filtered = peerClient.listRunningRequests(ListRunningRequestsReq.builder()
                        .databaseName(entry.getKey()).collectionName(collection).build());
                assertListAnswered(filtered.getNodeResults());
                Assert.assertEquals(filtered.getRequests().stream().map(RunningRequestInfo::getRequestId)
                        .collect(Collectors.toList()), Collections.singletonList(entry.getValue()));
            }
            Assert.assertFalse(first.isDone() || second.isDone(), "Search ended before cancellation");
            verifyNondefaultListGrant(database, collection, active.get(database), active.get("default"));
            Assert.assertFalse(first.isDone() || second.isDone(), "Search ended during database permission checks");
            String reason = "java-db-filter-" + UUID.randomUUID();
            CancelRequestsResp canceled = peerClient.cancelRequests(CancelRequestsReq.builder()
                    .requestIds(new ArrayList<>(active.values())).reason(reason).build());
            assertListAnswered(canceled.getNodeResults());
            Assert.assertEquals(canceled.getCanceled().stream().map(RunningRequestInfo::getRequestId)
                    .collect(Collectors.toSet()), new HashSet<>(active.values()));
            Assert.assertTrue(canceled.getNotFound().isEmpty() && canceled.getUndetermined().isEmpty());
            assertCanceledAndUnregistered(first, reason, collection, active.get("default"));
            assertCanceledAndUnregistered(second, reason, collection, active.get(database));
        } finally {
            first.cancel(true);
            second.cancel(true);
            executor.shutdownNow();
            executor.awaitTermination(120, TimeUnit.SECONDS);
        }
    }

    private void verifyNondefaultListGrant(String database, String collection, String expectedId,
                                           String defaultId) throws Exception {
        String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        String role = "rr_db_role_" + suffix;
        String user = "rr_db_user_" + suffix;
        String password = "Qa7" + suffix;
        String owner = System.getProperty("token", "root:Milvus").split(":", 2)[0];
        peerClient.createRole(CreateRoleReq.builder().roleName(role).build());
        try (AutoCloseable dropRole = () -> peerClient.dropRole(DropRoleReq.builder().roleName(role).build())) {
            peerClient.createUser(CreateUserReq.builder().userName(user).password(password).build());
            try (AutoCloseable dropUser = () -> peerClient.dropUser(DropUserReq.builder().userName(user).build())) {
                peerClient.grantRole(GrantRoleReq.builder().userName(user).roleName(role).build());
                try (AutoCloseable revokeRole = () -> peerClient.revokeRole(
                        RevokeRoleReq.builder().userName(user).roleName(role).build())) {
                    MilvusClientV2 observer = connectTo(System.getProperty("rr.proxyB.uri"), user + ":" + password);
                    try (AutoCloseable closeObserver = observer::close) {
                        ListRunningRequestsReq selected = ListRunningRequestsReq.builder()
                                .databaseName(database).collectionName(collection).user(owner).build();
                        assertPermission(false, () -> observer.listRunningRequests(selected));
                        peerClient.grantPrivilegeV2(GrantPrivilegeReqV2.builder().roleName(role)
                                .privilege("ListRunningRequests").dbName("*").collectionName("*").build());
                        try (AutoCloseable revokeList = () -> peerClient.revokePrivilegeV2(
                                RevokePrivilegeReqV2.builder().roleName(role).privilege("ListRunningRequests")
                                        .dbName("*").collectionName("*").build())) {
                            assertPermission(true, () -> assertDatabaseResult(observer, selected, expectedId));
                            assertDatabaseResult(observer, ListRunningRequestsReq.builder().databaseName("default")
                                    .collectionName(collection).user(owner).build(), defaultId);
                        }
                    }
                }
            }
        }
    }

    private void assertDatabaseResult(MilvusClientV2 observer, ListRunningRequestsReq request, String id) {
        ListRunningRequestsResp result = observer.listRunningRequests(request);
        assertListAnswered(result.getNodeResults());
        Assert.assertEquals(result.getRequests().stream().map(RunningRequestInfo::getRequestId)
                .collect(Collectors.toList()), Collections.singletonList(id));
    }

    private void createCollection(MilvusClientV2 connection, String collection) {
        int dim = 128;
        CreateCollectionReq.CollectionSchema schema = CreateCollectionReq.CollectionSchema.builder().build();
        schema.addField(AddFieldReq.builder().fieldName("id").dataType(DataType.Int64).isPrimaryKey(true).build());
        schema.addField(AddFieldReq.builder().fieldName("vector").dataType(DataType.FloatVector).dimension(dim).build());
        connection.createCollection(CreateCollectionReq.builder().collectionName(collection)
                .collectionSchema(schema).consistencyLevel(ConsistencyLevel.STRONG).build());
    }

    private List<BaseVector> prepareWorkload(MilvusClientV2 connection, String collection) {
        int dim = 128;
        int nq = NQ;
        Random random = new Random(1113);
        for (int start = 0; start < ROWS; start += INSERT_BATCH) {
            List<JsonObject> rows = new ArrayList<>();
            for (int offset = 0; offset < Math.min(INSERT_BATCH, ROWS - start); offset++) {
                JsonObject row = new JsonObject();
                row.addProperty("id", start + offset);
                JsonArray vector = new JsonArray();
                for (int j = 0; j < dim; j++) {
                    vector.add(random.nextFloat());
                }
                row.add("vector", vector);
                rows.add(row);
            }
            connection.insert(InsertReq.builder().collectionName(collection).data(rows).build());
        }
        connection.flush(FlushReq.builder().collectionNames(Collections.singletonList(collection)).build());
        connection.createIndex(CreateIndexReq.builder().collectionName(collection)
                .indexParams(Collections.singletonList(IndexParam.builder().fieldName("vector")
                        .indexType(IndexParam.IndexType.FLAT).metricType(IndexParam.MetricType.L2).build())).build());
        connection.loadCollection(LoadCollectionReq.builder().collectionName(collection).build());
        List<BaseVector> vectors = new ArrayList<>();
        for (int i = 0; i < nq; i++) {
            float[] vector = new float[dim];
            for (int j = 0; j < dim; j++) {
                vector[j] = random.nextFloat();
            }
            vectors.add(new FloatVec(vector));
        }
        return vectors;
    }

    private Object execute(MilvusClientV2 proxy, String kind, String collection, List<BaseVector> vectors,
                           String expression, int topK) {
        if ("Query".equals(kind)) {
            return proxy.query(QueryReq.builder().collectionName(collection).filter(expression + " and id < " + vectors.size())
                            .outputFields(Arrays.asList("id", "vector")).limit((long) vectors.size()).build())
                    .getQueryResults().stream().collect(Collectors.toMap(
                            row -> row.getEntity().get("id"), row -> row.getEntity()));
        }
        SearchResp response;
        if ("HybridSearch".equals(kind)) {
            AnnSearchReq branch = AnnSearchReq.builder().vectorFieldName("vector")
                    .vectors(vectors).filter(expression).limit(topK).build();
            response = proxy.hybridSearch(HybridSearchReq.builder().collectionName(collection)
                    .searchRequests(Arrays.asList(branch, branch)).ranker(RRFRanker.builder().build())
                    .limit(topK).build());
        } else {
            response = proxy.search(SearchReq.builder().collectionName(collection).annsField("vector")
                    .data(vectors).filter(expression).topK(topK).build());
        }
        return response.getSearchResults().stream().map(batch -> batch.stream().map(
                hit -> Arrays.asList(hit.getId(), hit.getScore())).collect(Collectors.toList()))
                .collect(Collectors.toList());
    }

    private void assertCanceledAndUnregistered(Future<Object> target, String reason,
                                                String collection, String id) throws Exception {
        try {
            target.get(60, TimeUnit.SECONDS);
            Assert.fail("Canceled Search completed normally");
        } catch (ExecutionException error) {
            Assert.assertTrue(error.getCause() instanceof MilvusClientException, error.toString());
            MilvusClientException cause = (MilvusClientException) error.getCause();
            Assert.assertEquals(cause.getServerErrCode(), 3002);
            Assert.assertTrue(cause.getMessage().contains(reason), cause.toString());
        }
        ListRunningRequestsResp after = list(collection);
        assertListAnswered(after.getNodeResults());
        Assert.assertTrue(after.getRequests().stream().noneMatch(row -> id.equals(row.getRequestId())),
                "Canceled Search remains registered: " + id);
    }
}
