package org.fiestasmp.globalqueue;

import us.ajg0702.queue.api.players.QueuePlayer;
import us.ajg0702.queue.api.queues.QueueServer;
import us.ajg0702.queue.api.queues.QueueType;
import us.ajg0702.queue.api.server.AdaptedServer;
import us.ajg0702.queue.common.players.QueuePlayerImpl;

import java.util.UUID;
import java.util.concurrent.RejectedExecutionException;

/** AJQueue view for a globally ordered entry. All sends must win the coordinator's atomic head claim. */
final class SharedQueuePlayer extends QueuePlayerImpl {
    private static final long TRANSFER_RETRY_DELAY_MILLIS = 10_000;

    private final QueueContext context;
    private final QueueServer queueServer;
    private volatile EntryPosition position;
    private boolean initialized;
    private long offlineSinceMillis;
    private boolean transferPending;
    private long transferGeneration;
    private int transferAttempts;

    SharedQueuePlayer(QueueContext context, QueueServer queueServer, QueueContext.QueueEntry entry, int index) {
        super(UUID.fromString(entry.uuid), entry.name, queueServer, entry.priority, entry.maxOfflineSeconds, entry.type);
        this.context = context;
        this.queueServer = queueServer;
        this.position = new EntryPosition(entry, index);
        this.initialized = true;
        this.lastPosition = index + 1;
    }

    void refresh(QueueContext.QueueEntry entry, int index) {
        if (!getUniqueId().toString().equals(entry.uuid)) {
            throw new IllegalArgumentException("queue entry UUID cannot change for a cached player");
        }
        position = new EntryPosition(entry, index);
    }

    private EntryPosition current() { return position; }
    private QueuePlayer delegate() { return context.localDelegate(getUniqueId().toString().toLowerCase()); }
    QueuePlayer localQueuePlayer() { return context.localDelegate(getUniqueId().toString().toLowerCase()); }

    @Override public int getPosition() {
        if (!initialized) return 0; // QueuePlayerImpl calls this virtually from its constructor.
        return queueServer.getQueueHolder().getPosition(this);
    }
    @Override public int getAbsolutePosition() {
        EntryPosition current = current();
        if (current == null) return 0;
        return current.entry.type == QueueType.EXPRESS ? current.index + 1 : context.view().express.size() + current.index + 1;
    }
    @Override public us.ajg0702.queue.api.players.AdaptedPlayer getPlayer() {
        QueuePlayer player = delegate();
        return player == null ? null : player.getPlayer();
    }
    @Override public void setPlayer(us.ajg0702.queue.api.players.AdaptedPlayer player) {
        if (!getUniqueId().equals(player.getUniqueId())) throw new IllegalArgumentException("player UUID does not match queue entry");
        QueuePlayer local = delegate();
        if (local != null) local.setPlayer(player);
    }
    @Override public int getPriority() {
        QueuePlayer player = delegate();
        EntryPosition current = current();
        return player == null ? (current == null ? 0 : current.entry.priority) : player.getPriority();
    }
    @Override public boolean hasPriority() { return getPriority() > 0; }
    @Override public String getName() {
        QueuePlayer player = delegate();
        EntryPosition current = current();
        return player == null ? (current == null ? getUniqueId().toString() : current.entry.name) : player.getName();
    }
    @Override public long getTimeSinceOnline() {
        QueuePlayer player = delegate();
        if (player != null) return player.getTimeSinceOnline();
        return offlineSinceMillis == 0L ? 0L : Math.max(0L, System.currentTimeMillis() - offlineSinceMillis);
    }
    @Override public void setLeaveTime(long leaveTime) {
        offlineSinceMillis = leaveTime;
        QueuePlayer player = delegate();
        if (player instanceof QueuePlayerImpl implementation) implementation.setLeaveTime(leaveTime);
    }
    synchronized void cancelPendingTransfer() {
        transferGeneration++;
        transferPending = false;
        transferAttempts = 0;
    }
    private synchronized long beginTransfer() {
        if (transferPending) return -1L;
        transferPending = true;
        return ++transferGeneration;
    }
    private synchronized boolean isCurrentTransfer(long generation) {
        return transferPending && transferGeneration == generation;
    }
    private synchronized void clearTransfer(long generation) {
        if (transferPending && transferGeneration == generation) transferPending = false;
    }
    private void scheduleTransferRetry(long generation) {
        try {
            context.scheduleTransfer(() -> clearTransfer(generation), TRANSFER_RETRY_DELAY_MILLIS);
        } catch (RejectedExecutionException e) {
            clearTransfer(generation);
        }
    }
    private synchronized void requestTransfer(long generation, QueuePlayer expected, AdaptedServer server) {
        if (!transferPending || transferGeneration != generation) return;
        QueuePlayer current = delegate();
        var online = current == null ? null : current.getPlayer();
        if (current != expected || online == null || !online.isConnected()) {
            transferPending = false;
            return;
        }
        try {
            transferAttempts++;
            current.connect(server);
        } finally {
            scheduleTransferRetry(generation);
        }
    }
    @Override public int getMaxOfflineTime() {
        QueuePlayer player = delegate();
        EntryPosition current = current();
        return player == null ? (current == null ? 0 : current.entry.maxOfflineSeconds) : player.getMaxOfflineTime();
    }
    @Override public AdaptedServer getInitialServer() {
        QueuePlayer player = delegate();
        return player == null ? null : player.getInitialServer();
    }
    @Override public int getETA() {
        QueuePlayer player = delegate();
        if (player != null) return player.getETA();
        long wait = Math.max(0L, Math.round(queueServer.getAverageSendTime() * Math.max(0, getAbsolutePosition() - 1)));
        return wait > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) wait;
    }
    @Override public void connect(AdaptedServer server) {
        // AJQueue increments its counter before calling connect, even when the
        // shared queue has not granted a transfer. Count only actual sends.
        int attempts;
        synchronized (this) { attempts = transferAttempts; }
        context.recordSendAttempts(this, attempts);
        QueuePlayer player = delegate();
        var online = player == null ? null : player.getPlayer();
        if (online == null || !online.isConnected()) return;
        long generation = beginTransfer();
        if (generation < 0L) return;
        long delayMillis = context.remainingTransferDelayMillis(getUniqueId());
        try {
            context.scheduleTransfer(() -> claimAndTransfer(generation, player, server, delayMillis), 0L);
        } catch (RejectedExecutionException e) {
            clearTransfer(generation);
        }
    }

    private void claimAndTransfer(long generation, QueuePlayer expected, AdaptedServer server,
                                  long delayMillis) {
        if (!isCurrentTransfer(generation)) return;
        QueuePlayer current = delegate();
        var online = current == null ? null : current.getPlayer();
        if (current != expected || online == null || !online.isConnected() || !context.claim(getUniqueId())) {
            clearTransfer(generation);
            return;
        }
        if (delayMillis == 0L) {
            requestTransfer(generation, expected, server);
            return;
        }
        try {
            context.scheduleTransfer(() -> claimAndTransfer(generation, expected, server, 0L), delayMillis);
        } catch (RejectedExecutionException e) {
            clearTransfer(generation);
        }
    }

    private record EntryPosition(QueueContext.QueueEntry entry, int index) {}
}
