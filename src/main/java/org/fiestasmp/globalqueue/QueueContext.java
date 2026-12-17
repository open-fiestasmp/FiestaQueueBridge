package org.fiestasmp.globalqueue;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import net.kyori.adventure.text.Component;
import org.slf4j.Logger;
import us.ajg0702.queue.api.AjQueueAPI;
import us.ajg0702.queue.api.QueueManager;
import us.ajg0702.queue.api.players.QueuePlayer;
import us.ajg0702.queue.api.queues.QueueType;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;

/** Shared state and network client used by each holder instance on one edge. */
final class QueueContext {
    private final CoordinatorClient client;
    private final BackendHealth backendHealth;
    private final Logger logger;
    private final String nodeId;
    private final long pollIntervalMillis;
    private final long transferDelayMillis;
    private final BiConsumer<QueuePlayer, Integer> sendAttempts;
    private final ScheduledExecutorService transferScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread thread = new Thread(r, "fiesta-queue-transfer");
        thread.setDaemon(true);
        return thread;
    });
    private final ScheduledExecutorService mutationWorker = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread thread = new Thread(r, "fiesta-queue-mutations");
        thread.setDaemon(true);
        return thread;
    });
    private final ConcurrentHashMap<String, QueuePlayer> localPlayers = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<UUID, Long> loginTimes = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, PendingAdd> pendingAdds = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Long> pendingRemovals = new ConcurrentHashMap<>();
    private final AtomicLong nextPendingSequence = new AtomicLong();
    private final AtomicBoolean drainScheduled = new AtomicBoolean();
    private final Object stateLock = new Object();
    private final ArrayDeque<Mutation> mutations = new ArrayDeque<>();
    private final Object mutationLock = new Object();
    private volatile QueueView view = QueueView.empty();
    private volatile boolean nodeReset;
    private volatile long lastWarningMillis;

    private QueueContext(CoordinatorClient client, BackendHealth backendHealth, Logger logger, String nodeId, long pollIntervalMillis,
                         long transferDelayMillis, BiConsumer<QueuePlayer, Integer> sendAttempts) {
        this.client = client;
        this.backendHealth = backendHealth;
        this.logger = logger;
        this.nodeId = nodeId;
        this.pollIntervalMillis = pollIntervalMillis;
        this.transferDelayMillis = transferDelayMillis;
        this.sendAttempts = sendAttempts;
    }

    static QueueContext create(Properties properties, Logger logger) throws Exception {
        return create(properties, logger, new BackendHealth(), QueueContext::setAjQueueAttempts);
    }

    static QueueContext create(Properties properties, Logger logger, BackendHealth health) throws Exception {
        return create(properties, logger, health, QueueContext::setAjQueueAttempts);
    }

    static QueueContext create(Properties properties, Logger logger,
                               BiConsumer<QueuePlayer, Integer> sendAttempts) throws Exception {
        return create(properties, logger, new BackendHealth(), sendAttempts);
    }

    private static QueueContext create(Properties properties, Logger logger, BackendHealth health,
                                       BiConsumer<QueuePlayer, Integer> sendAttempts) throws Exception {
        String node = required(properties, "nodeId");
        if (!node.matches("[A-Za-z0-9_.-]{1,32}")) throw new IllegalArgumentException("invalid nodeId");
        String endpoint = required(properties, "coordinatorUrl");
        var uri = java.net.URI.create(endpoint);
        if (!"http".equalsIgnoreCase(uri.getScheme()) || uri.getHost() == null ||
                !(uri.getHost().equals("127.0.0.1") || uri.getHost().equals("localhost") || uri.getHost().equals("::1")) ||
                uri.getPort() < 1 || !"/v1/queue".equals(uri.getPath())) {
            throw new IllegalArgumentException("coordinatorUrl must be a loopback HTTP endpoint at /v1/queue (Oracle tunnel is local)");
        }
        String key = required(properties, "hmacKeyHex");
        long timeout = bounded(properties, "requestTimeoutMillis", 1000, 200, 5000);
        long poll = bounded(properties, "pollIntervalMillis", 1000, 250, 10000);
        long transferDelay = bounded(properties, "transferDelayMillis", 3000, 0, 10000);
        return new QueueContext(new CoordinatorClient(endpoint, node, key, timeout), health, logger, node, poll,
                transferDelay, sendAttempts);
    }

    private static void setAjQueueAttempts(QueuePlayer player, int attempts) {
        var api = AjQueueAPI.getInstance();
        if (api == null || api.getQueueManager() == null) return;
        setAjQueueAttempts(api.getQueueManager(), player, attempts);
    }

    static void setAjQueueAttempts(QueueManager manager, QueuePlayer player, int attempts) {
        synchronized (manager) {
            if (attempts == 0) manager.getSendingAttempts().remove(player);
            else manager.getSendingAttempts().put(player, attempts);
        }
    }

    void recordSendAttempts(QueuePlayer player, int attempts) {
        sendAttempts.accept(player, attempts);
    }

    private static String required(Properties properties, String key) {
        String value = properties.getProperty(key, "").trim();
        if (value.isEmpty()) throw new IllegalArgumentException("missing property " + key);
        return value;
    }

    private static long bounded(Properties properties, String key, long fallback, long min, long max) {
        long value = Long.parseLong(properties.getProperty(key, Long.toString(fallback)).trim());
        if (value < min || value > max) throw new IllegalArgumentException(key + " must be between " + min + " and " + max);
        return value;
    }

    static void requirePrivateFile(Path file) throws Exception {
        Set<PosixFilePermission> permissions = Files.getPosixFilePermissions(file);
        EnumSet<PosixFilePermission> publicBits = EnumSet.of(
                PosixFilePermission.GROUP_READ, PosixFilePermission.GROUP_WRITE, PosixFilePermission.GROUP_EXECUTE,
                PosixFilePermission.OTHERS_READ, PosixFilePermission.OTHERS_WRITE, PosixFilePermission.OTHERS_EXECUTE
        );
        publicBits.retainAll(permissions);
        if (!publicBits.isEmpty()) throw new IllegalArgumentException("global-queue.properties must be chmod 600; it contains the HMAC key");
    }

    void refresh() {
        synchronized (mutationLock) {
            try {
                if (!nodeReset) {
                    client.call(Map.of("action", "reset-node"));
                    nodeReset = true;
                    logger.info("[FiestaGlobalQueue] Cleared stale entries for this edge after startup.");
                }
                Map<String, Object> refresh = new LinkedHashMap<>();
                refresh.put("action", "refresh");
                Map<String, Object> health = backendHealth.report();
                if (health != null) refresh.put("backendHealth", health);
                applySnapshot(client.call(refresh));
                scheduleDrain(0);
            } catch (Exception e) {
                markUnhealthy();
                warnLimited("Coordinator refresh failed; claims remain denied until Oracle and all expected edges are healthy.", e);
            }
        }
    }

    private void scheduleDrain(long delayMillis) {
        if (!drainScheduled.compareAndSet(false, true)) return;
        try {
            mutationWorker.schedule(this::drainMutations, delayMillis, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            drainScheduled.set(false);
        }
    }

    private void drainMutations() {
        long retryDelay = 0;
        try {
            while (true) {
                Mutation mutation;
                synchronized (stateLock) { mutation = mutations.peekFirst(); }
                if (mutation == null) return;
                synchronized (mutationLock) {
                    if (!nodeReset) {
                        retryDelay = 2000;
                        return;
                    }
                    try {
                        JsonObject response = client.call(mutation.add == null
                                ? Map.of("action", "remove", "queue", "fiesta", "uuid", mutation.uuid)
                                : enqueueRequest(mutation.add.player, mutation.add.position));
                        applySnapshot(response);
                    } catch (CoordinatorClient.CoordinatorException e) {
                        if (mutation.add != null && ("duplicate".equals(e.code) || e.code.startsWith("bad_"))) {
                            boolean disconnect;
                            synchronized (stateLock) {
                                disconnect = pendingAdds.remove(mutation.uuid, mutation.add) &&
                                        localPlayers.remove(mutation.uuid, mutation.add.player);
                            }
                            if (disconnect) {
                                if ("duplicate".equals(e.code)) disconnectDuplicate(mutation.add.player);
                                else disconnectInvalid(mutation.add.player);
                            }
                            warnLimited("A queue arrival was rejected by the coordinator.", e);
                        } else if (!(mutation.add == null && "wrong_owner".equals(e.code))) {
                            markUnhealthy();
                            warnLimited("A queue update is waiting for coordinator recovery.", e);
                            retryDelay = 2000;
                            return;
                        }
                    } catch (Exception e) {
                        markUnhealthy();
                        warnLimited("A queue update is waiting for coordinator recovery.", e);
                        retryDelay = 2000;
                        return;
                    }
                }
                synchronized (stateLock) {
                    mutations.removeFirst();
                    if (mutation.add == null) pendingRemovals.remove(mutation.uuid, mutation.sequence);
                    else pendingAdds.remove(mutation.uuid, mutation.add);
                }
            }
        } finally {
            drainScheduled.set(false);
            synchronized (stateLock) {
                if (!mutations.isEmpty()) scheduleDrain(retryDelay);
            }
        }
    }

    void addPlayer(QueuePlayer player, Integer position) {
        synchronized (stateLock) {
            String uuid = player.getUniqueId().toString().toLowerCase();
            localPlayers.put(uuid, player);
            long sequence = nextPendingSequence.incrementAndGet();
            PendingAdd pending = new PendingAdd(player, position, sequence);
            pendingAdds.put(uuid, pending);
            mutations.addLast(new Mutation(uuid, pending, sequence));
            scheduleDrain(0);
        }
    }

    private Map<String, Object> enqueueRequest(QueuePlayer player, Integer position) {
        Map<String, Object> request = new LinkedHashMap<>();
        request.put("action", "enqueue");
        request.put("queue", "fiesta");
        request.put("uuid", player.getUniqueId().toString());
        request.put("name", player.getName());
        request.put("type", player.getQueueType().name().toLowerCase());
        request.put("priority", Math.max(0, Math.min(100, player.getPriority())));
        request.put("maxOfflineSeconds", Math.max(0, Math.min(86400, player.getMaxOfflineTime())));
        if (position != null) request.put("position", Math.max(0, position));
        return request;
    }

    private void disconnectDuplicate(QueuePlayer player) {
        var online = player.getPlayer();
        if (online != null && online.isConnected()) {
            online.kick(Component.text("This account is already queued through another Fiesta edge. Reconnect using one proxy."));
        }
    }

    private void disconnectInvalid(QueuePlayer player) {
        var online = player.getPlayer();
        if (online != null && online.isConnected()) {
            online.kick(Component.text("Your queue entry could not be validated. Please reconnect or contact staff."));
        }
    }

    void removePlayer(QueuePlayer player) {
        if (player instanceof SharedQueuePlayer shared) shared.cancelPendingTransfer();
        synchronized (stateLock) {
            String uuid = player.getUniqueId().toString().toLowerCase();
            QueuePlayer local = player instanceof SharedQueuePlayer shared ? shared.localQueuePlayer() : player;
            if (local == null || !localPlayers.remove(uuid, local)) return;
            pendingAdds.remove(uuid);
            long sequence = nextPendingSequence.incrementAndGet();
            pendingRemovals.put(uuid, sequence);
            mutations.addLast(new Mutation(uuid, null, sequence));
            scheduleDrain(0);
        }
    }

    boolean claim(UUID uuid) {
        if (!isSynchronized(uuid)) return false;
        try {
            JsonObject response = client.call(Map.of("action", "claim", "queue", "fiesta", "uuid", uuid.toString()));
            return response.has("claimed") && response.get("claimed").getAsBoolean();
        } catch (Exception e) {
            markUnhealthy();
            warnLimited("Head-of-queue claim failed; no connection was sent to the main server.", e);
            return false;
        }
    }

    boolean isSynchronized(UUID uuid) {
        String id = uuid.toString().toLowerCase();
        return !pendingAdds.containsKey(id) && !pendingRemovals.containsKey(id);
    }

    void scheduleTransfer(Runnable transfer, long delayMillis) {
        transferScheduler.schedule(transfer, delayMillis, TimeUnit.MILLISECONDS);
    }

    void close() {
        mutationWorker.shutdownNow();
        transferScheduler.shutdownNow();
    }

    private void applySnapshot(JsonObject response) {
        JsonObject source = response.has("snapshot") ? response.getAsJsonObject("snapshot") : response;
        if (!source.has("queues")) return;
        backendHealth.update(source);
        JsonObject queues = source.getAsJsonObject("queues");
        JsonObject nodes = source.getAsJsonObject("nodes");
        Map<String, Long> nodeTimes = new LinkedHashMap<>();
        for (Map.Entry<String, JsonElement> entry : nodes.entrySet()) nodeTimes.put(entry.getKey(), entry.getValue().getAsLong());
        view = new QueueView(
                parseEntries(queues.getAsJsonArray("standard")),
                parseEntries(queues.getAsJsonArray("express")),
                nodeTimes,
                source.get("healthy").getAsBoolean(),
                source.get("leaseMs").getAsLong()
        );
    }

    private static List<QueueEntry> parseEntries(JsonArray values) {
        List<QueueEntry> result = new ArrayList<>();
        for (JsonElement value : values) {
            JsonObject entry = value.getAsJsonObject();
            result.add(new QueueEntry(
                    entry.get("uuid").getAsString(),
                    entry.get("name").getAsString(),
                    entry.get("node").getAsString(),
                    QueueType.valueOf(entry.get("type").getAsString().toUpperCase()),
                    entry.get("priority").getAsInt(),
                    entry.get("maxOfflineSeconds").getAsInt(),
                    entry.get("enqueuedMs").getAsLong(),
                    entry.get("position").getAsInt()
            ));
        }
        return List.copyOf(result);
    }

    private void markUnhealthy() {
        QueueView old = view;
        view = new QueueView(old.standard, old.express, old.nodes, false, old.leaseMillis);
    }

    private void warnLimited(String message, Exception e) {
        long now = System.currentTimeMillis();
        if (now - lastWarningMillis < 30_000) return;
        lastWarningMillis = now;
        logger.warn("[FiestaGlobalQueue] {} ({})", message, e.getClass().getSimpleName());
    }

    List<QueueEntry> entries(QueueType type) {
        QueueView current = view;
        List<QueueEntry> source = type == QueueType.EXPRESS ? current.express : current.standard;
        List<QueueEntry> result = new ArrayList<>();
        for (QueueEntry entry : source) {
            if (!pendingRemovals.containsKey(entry.uuid)) result.add(entry);
        }
        List<PendingAdd> provisional = pendingAdds.values().stream()
                .filter(p -> p.player.getQueueType() == type && !pendingRemovals.containsKey(p.player.getUniqueId().toString().toLowerCase()))
                .sorted(Comparator.comparingLong(p -> p.sequence))
                .toList();
        for (PendingAdd pending : provisional) {
            String uuid = pending.player.getUniqueId().toString().toLowerCase();
            if (source.stream().anyMatch(entry -> entry.uuid.equals(uuid))) continue;
            result.add(new QueueEntry(uuid, pending.player.getName(), nodeId, type,
                    pending.player.getPriority(), pending.player.getMaxOfflineTime(), System.currentTimeMillis(), result.size() + 1));
        }
        return result;
    }

    QueueCounts displayCounts() {
        QueueView current = view;
        if (!current.healthy) return null;

        Map<String, QueueEntry> active = new LinkedHashMap<>();
        for (QueueEntry entry : current.express) {
            if (!pendingRemovals.containsKey(entry.uuid)) active.put(entry.uuid, entry);
        }
        for (QueueEntry entry : current.standard) {
            if (!pendingRemovals.containsKey(entry.uuid)) active.put(entry.uuid, entry);
        }
        for (PendingAdd pending : pendingAdds.values()) {
            String uuid = pending.player.getUniqueId().toString().toLowerCase();
            if (pendingRemovals.containsKey(uuid)) continue;
            QueueType type = pending.player.getQueueType();
            active.putIfAbsent(uuid, new QueueEntry(uuid, pending.player.getName(), nodeId, type,
                    pending.player.getPriority(), pending.player.getMaxOfflineTime(), System.currentTimeMillis(), active.size() + 1));
        }

        int priority = (int) active.values().stream().filter(entry -> entry.priority > 0).count();
        return new QueueCounts(active.size(), priority);
    }

    QueuePlayer localDelegate(String uuid) {
        if (pendingRemovals.containsKey(uuid) && !pendingAdds.containsKey(uuid)) return null;
        return localPlayers.get(uuid);
    }

    Set<String> pendingRemovalIds() { return Set.copyOf(pendingRemovals.keySet()); }

    int pendingOnlineCount() {
        int count = 0;
        for (Map.Entry<String, PendingAdd> entry : pendingAdds.entrySet()) {
            if (pendingRemovals.containsKey(entry.getKey())) continue;
            var player = entry.getValue().player.getPlayer();
            if (player != null && player.isConnected()) count++;
        }
        return count;
    }

    QueueView view() { return view; }
    String nodeId() { return nodeId; }
    long pollIntervalMillis() { return pollIntervalMillis; }
    long transferDelayMillis() { return transferDelayMillis; }
    void recordLogin(UUID uuid) { loginTimes.put(uuid, System.nanoTime()); }
    void forgetLogin(UUID uuid) { loginTimes.remove(uuid); }
    long remainingTransferDelayMillis(UUID uuid) {
        Long loginTime = loginTimes.get(uuid);
        if (loginTime == null) return 0L;
        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - loginTime);
        return Math.max(0L, transferDelayMillis - elapsed);
    }
    void loggerError(String message, Throwable error) { logger.error("[FiestaGlobalQueue] " + message, error); }
    void loggerInfo(String message) { logger.info("[FiestaGlobalQueue] " + message); }

    private record Mutation(String uuid, PendingAdd add, long sequence) {}
    private record PendingAdd(QueuePlayer player, Integer position, long sequence) {}

    static final class QueueEntry {
        final String uuid;
        final String name;
        final String node;
        final QueueType type;
        final int priority;
        final int maxOfflineSeconds;
        final long enqueuedMs;
        final int position;

        QueueEntry(String uuid, String name, String node, QueueType type, int priority,
                   int maxOfflineSeconds, long enqueuedMs, int position) {
            this.uuid = uuid;
            this.name = name;
            this.node = node;
            this.type = type;
            this.priority = priority;
            this.maxOfflineSeconds = maxOfflineSeconds;
            this.enqueuedMs = enqueuedMs;
            this.position = position;
        }
    }

    static final class QueueView {
        final List<QueueEntry> standard;
        final List<QueueEntry> express;
        final Map<String, Long> nodes;
        final boolean healthy;
        final long leaseMillis;

        QueueView(List<QueueEntry> standard, List<QueueEntry> express, Map<String, Long> nodes,
                  boolean healthy, long leaseMillis) {
            this.standard = List.copyOf(standard);
            this.express = List.copyOf(express);
            this.nodes = Map.copyOf(nodes);
            this.healthy = healthy;
            this.leaseMillis = leaseMillis;
        }

        static QueueView empty() { return new QueueView(List.of(), List.of(), Map.of(), false, 0); }

        int onlineCount(long now) {
            int count = 0;
            for (QueueEntry entry : express) if (now - nodes.getOrDefault(entry.node, 0L) <= leaseMillis) count++;
            for (QueueEntry entry : standard) if (now - nodes.getOrDefault(entry.node, 0L) <= leaseMillis) count++;
            return count;
        }

        boolean contains(String uuid) {
            return express.stream().anyMatch(entry -> entry.uuid.equals(uuid)) ||
                    standard.stream().anyMatch(entry -> entry.uuid.equals(uuid));
        }
    }

    record QueueCounts(int total, int priority) {}
}
