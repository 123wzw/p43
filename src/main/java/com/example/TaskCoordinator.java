package com.example;

import org.apache.curator.RetryPolicy;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.api.CuratorWatcher;
import org.apache.curator.framework.recipes.cache.ChildData;
import org.apache.curator.framework.recipes.cache.CuratorCache;
import org.apache.curator.framework.recipes.cache.CuratorCacheListener;
import org.apache.curator.framework.state.ConnectionState;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.zookeeper.CreateMode;

import java.net.InetAddress;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

public class TaskCoordinator {

    private static final String ZK_CONNECT_STRING = "127.0.0.1:2181";
    private static final String NAMESPACE = "task-coordinator";
    private static final String NODES_PATH = "/nodes";
    private static final String ELECTION_PATH = "/election";
    private static final int SESSION_TIMEOUT_MS = 60000;
    private static final int CONNECTION_TIMEOUT_MS = 15000;

    private final CuratorFramework client;
    private final String nodeId;
    private CuratorCache cache;
    private final Set<String> onlineNodes = ConcurrentHashMap.newKeySet();

    private String electionNodePath;
    private volatile boolean isLeader = false;
    private String watchedPath;

    public TaskCoordinator() throws Exception {
        this.nodeId = InetAddress.getLocalHost().getHostName() + "-" + System.currentTimeMillis();

        RetryPolicy retryPolicy = new ExponentialBackoffRetry(1000, 3);
        this.client = CuratorFrameworkFactory.builder()
                .connectString(ZK_CONNECT_STRING)
                .namespace(NAMESPACE)
                .sessionTimeoutMs(SESSION_TIMEOUT_MS)
                .connectionTimeoutMs(CONNECTION_TIMEOUT_MS)
                .retryPolicy(retryPolicy)
                .build();
    }

    public void start() throws Exception {
        client.start();
        client.blockUntilConnected();
        System.out.println("[INFO] 成功连接到Zookeeper: " + ZK_CONNECT_STRING);

        if (client.checkExists().forPath(NODES_PATH) == null) {
            client.create().creatingParentsIfNeeded().forPath(NODES_PATH);
            System.out.println("[INFO] 创建父节点: " + NODES_PATH);
        }
        if (client.checkExists().forPath(ELECTION_PATH) == null) {
            client.create().creatingParentsIfNeeded().forPath(ELECTION_PATH);
            System.out.println("[INFO] 创建选举父节点: " + ELECTION_PATH);
        }

        String nodePath = NODES_PATH + "/" + nodeId;
        client.create()
                .withMode(CreateMode.EPHEMERAL)
                .forPath(nodePath);
        System.out.println("[INFO] 注册临时节点: " + nodePath);

        joinElection();

        listCurrentNodes();

        try {
            List<String> existingNodes = client.getChildren().forPath(NODES_PATH);
            for (String n : existingNodes) {
                if (!n.equals(nodeId)) {
                    onlineNodes.add(n);
                }
            }
        } catch (Exception e) {
            System.err.println("[ERROR] 预加载节点列表失败: " + e.getMessage());
        }

        cache = CuratorCache.build(client, NODES_PATH);
        CuratorCacheListener listener = CuratorCacheListener.builder()
                .forCreates(childData -> {
                    String createdNode = childData.getPath();
                    String nodeName = getNodeName(createdNode);
                    if (nodeName.equals(nodeId)) {
                        return;
                    }
                    if (onlineNodes.add(nodeName)) {
                        System.out.println("[EVENT] 节点上线: " + nodeName);
                        listCurrentNodes();
                    } else {
                        System.out.println("[IDEMPOTENT] 忽略重复上线事件: " + nodeName);
                    }
                })
                .forDeletes(childData -> {
                    String deletedNode = childData.getPath();
                    String nodeName = getNodeName(deletedNode);
                    if (nodeName.equals(nodeId)) {
                        return;
                    }
                    if (onlineNodes.remove(nodeName)) {
                        System.out.println("[EVENT] 节点下线: " + nodeName);
                        listCurrentNodes();
                    } else {
                        System.out.println("[IDEMPOTENT] 忽略重复下线事件: " + nodeName);
                    }
                })
                .forChanges((oldData, newData) -> {
                    System.out.println("[EVENT] 节点数据变更: " + getNodeName(newData.getPath()));
                })
                .build();

        cache.listenable().addListener(listener);
        cache.start();
        System.out.println("[INFO] 开始监听节点上下线事件...");

        client.getConnectionStateListenable().addListener((curatorFramework, newState) -> {
            if (newState == ConnectionState.RECONNECTED) {
                System.out.println("[CONNECTION] ZK会话重连，刷新本地节点状态");
                try {
                    List<String> freshNodes = client.getChildren().forPath(NODES_PATH);
                    Set<String> freshSet = ConcurrentHashMap.newKeySet();
                    freshSet.addAll(freshNodes);
                    onlineNodes.retainAll(freshSet);
                    for (String n : freshNodes) {
                        if (!n.equals(nodeId)) {
                            onlineNodes.add(n);
                        }
                    }
                    rejoinElection();
                } catch (Exception e) {
                    System.err.println("[ERROR] 重连后刷新节点状态失败: " + e.getMessage());
                }
            } else if (newState == ConnectionState.LOST) {
                System.out.println("[CONNECTION] ZK会话丢失，等待重连...");
                isLeader = false;
            } else if (newState == ConnectionState.SUSPENDED) {
                System.out.println("[CONNECTION] ZK连接挂起...");
            }
        });
    }

    private void joinElection() throws Exception {
        electionNodePath = client.create()
                .withMode(CreateMode.EPHEMERAL_SEQUENTIAL)
                .forPath(ELECTION_PATH + "/n_");
        System.out.println("[ELECTION] 创建选举节点: " + electionNodePath);
        tryElectLeader();
    }

    private void rejoinElection() throws Exception {
        if (electionNodePath != null && client.checkExists().forPath(electionNodePath) != null) {
            System.out.println("[ELECTION] 选举节点仍存在，重新尝试选举");
            tryElectLeader();
        } else {
            System.out.println("[ELECTION] 选举节点已丢失，重新创建");
            joinElection();
        }
    }

    private void tryElectLeader() throws Exception {
        List<String> children = client.getChildren().forPath(ELECTION_PATH);
        Collections.sort(children);

        String myNodeName = getNodeName(electionNodePath);
        int myIndex = children.indexOf(myNodeName);

        if (myIndex < 0) {
            System.err.println("[ELECTION] 未找到自己的选举节点，重新加入选举");
            joinElection();
            return;
        }

        if (myIndex == 0) {
            if (!isLeader) {
                isLeader = true;
                System.out.println("[ELECTION] ========================================");
                System.out.println("[ELECTION] I am Leader! 节点ID: " + nodeId);
                System.out.println("[ELECTION] ========================================");
            }
        } else {
            isLeader = false;
            String predecessor = children.get(myIndex - 1);
            watchedPath = ELECTION_PATH + "/" + predecessor;
            System.out.println("[ELECTION] 不是Leader，监听前一个节点: " + predecessor);

            client.getData().usingWatcher((CuratorWatcher) event -> {
                if (event.getType() == org.apache.zookeeper.Watcher.Event.EventType.NodeDeleted) {
                    System.out.println("[ELECTION] 前一个节点已删除，重新尝试选举");
                    try {
                        tryElectLeader();
                    } catch (Exception e) {
                        System.err.println("[ELECTION] 重新选举失败: " + e.getMessage());
                    }
                }
            }).forPath(watchedPath);
        }
    }

    private void listCurrentNodes() {
        try {
            List<String> nodes = client.getChildren().forPath(NODES_PATH);
            Collections.sort(nodes);
            String nodeList = nodes.stream()
                    .map(this::getNodeName)
                    .collect(Collectors.joining(", "));
            System.out.println("[STATUS] 当前在线节点(" + nodes.size() + "个): [" + nodeList + "]");
        } catch (Exception e) {
            System.err.println("[ERROR] 获取节点列表失败: " + e.getMessage());
        }
    }

    private String getNodeName(String path) {
        if (path == null) return "unknown";
        int lastSlash = path.lastIndexOf('/');
        return lastSlash >= 0 ? path.substring(lastSlash + 1) : path;
    }

    public void stop() {
        if (cache != null) {
            try {
                cache.close();
            } catch (Exception ignored) {
            }
        }
        if (client != null) {
            client.close();
            System.out.println("[INFO] 断开Zookeeper连接，临时节点已自动移除");
        }
    }

    public static void main(String[] args) throws Exception {
        TaskCoordinator coordinator = new TaskCoordinator();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\n[INFO] 收到关闭信号，正在清理...");
            coordinator.stop();
        }));

        coordinator.start();
        System.out.println("[INFO] 协调器已启动，节点ID: " + coordinator.nodeId);
        System.out.println("[INFO] 按 Ctrl+C 退出");

        Thread.currentThread().join();
    }
}
