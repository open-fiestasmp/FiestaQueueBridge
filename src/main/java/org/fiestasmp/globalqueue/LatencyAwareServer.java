package org.fiestasmp.globalqueue;

import us.ajg0702.queue.api.players.AdaptedPlayer;
import us.ajg0702.queue.api.server.AdaptedServer;
import us.ajg0702.queue.api.server.AdaptedServerInfo;
import us.ajg0702.queue.api.server.AdaptedServerPing;
import us.ajg0702.queue.api.server.ServerHealth;
import us.ajg0702.queue.api.util.QueueLogger;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** A long network round trip alone should not trigger the lagging-server delay. */
final class LatencyAwareServer implements AdaptedServer {
    private final AdaptedServer delegate;
    private final BackendHealth health;

    LatencyAwareServer(AdaptedServer delegate, BackendHealth health) {
        this.delegate = delegate;
        this.health = health;
    }

    @Override public ServerHealth getHealthStatus() {
        ServerHealth status = delegate.getHealthStatus();
        if (status != ServerHealth.UNHEALTHY || !delegate.isOnline()) return status;
        if (delegate.getLastPing().map(ping -> ping.getLatency() > 300).orElse(false) &&
                (health.healthy() || idleWithoutMetrics())) {
            return ServerHealth.LITTLE_SLOW;
        }
        return status;
    }

    private boolean idleWithoutMetrics() {
        // AJQueue's Paper metrics travel through players, so an empty world has
        // no fresh sample. Pace its first admission without declaring it healthy.
        return !health.hasRecentSample() &&
                delegate.getLastPing().map(ping -> ping.getPlayerCount() == 0 && ping.getMaxPlayers() > 0).orElse(false) &&
                delegate.getTPS().map(tps -> tps >= 19.5).orElse(true) &&
                delegate.getMSPT().map(mspt -> mspt < 50).orElse(true);
    }

    @Override public AdaptedServerInfo getServerInfo() { return delegate.getServerInfo(); }
    @Override public String getName() { return delegate.getName(); }
    @Override public CompletableFuture<AdaptedServerPing> ping(boolean log, QueueLogger logger) { return delegate.ping(log, logger); }
    @Override public Optional<AdaptedServerPing> getLastPing() { return delegate.getLastPing(); }
    @Override public boolean canAccess(AdaptedPlayer player) { return delegate.canAccess(player); }
    @Override public List<AdaptedPlayer> getPlayers() { return delegate.getPlayers(); }
    @Override public int getOfflineTime() { return delegate.getOfflineTime(); }
    @Override public boolean justWentOnline() { return delegate.justWentOnline(); }
    @Override public boolean shouldWaitAfterOnline() { return delegate.shouldWaitAfterOnline(); }
    @Override public void setTPS(double tps) { delegate.setTPS(tps); }
    @Override public Optional<Double> getTPS() { return delegate.getTPS(); }
    @Override public void setMSPT(double mspt) { delegate.setMSPT(mspt); }
    @Override public Optional<Double> getMSPT() { return delegate.getMSPT(); }
    @Override public Object getHandle() { return delegate.getHandle(); }
}
