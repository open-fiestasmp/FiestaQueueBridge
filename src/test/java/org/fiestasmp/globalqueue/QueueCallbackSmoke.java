package org.fiestasmp.globalqueue;

import org.slf4j.LoggerFactory;
import us.ajg0702.queue.api.players.QueuePlayer;
import us.ajg0702.queue.api.queues.QueueType;

import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** Verifies that slow coordinator writes do not block proxy callbacks. */
public final class QueueCallbackSmoke {
    public static void main(String[] args) throws Exception {
        Properties properties = new Properties();
        properties.setProperty("nodeId", "oracle");
        properties.setProperty("coordinatorUrl", args[0]);
        properties.setProperty("hmacKeyHex", args[1]);
        properties.setProperty("requestTimeoutMillis", "5000");
        QueueContext context = QueueContext.create(properties, LoggerFactory.getLogger("CallbackSmoke"));
        CoordinatorClient observer = new CoordinatorClient(args[0], "oracle", args[1], 5000);
        UUID id = UUID.fromString("50000000-0000-0000-0000-000000000011");
        QueuePlayer player = player(id, "CallbackSmoke");
        try {
            context.refresh();
            long start = System.nanoTime();
            context.addPlayer(player, null);
            assertFast(start, "enqueue");
            awaitEntry(observer, id, true);
            start = System.nanoTime();
            context.removePlayer(player);
            assertFast(start, "remove");
            awaitEntry(observer, id, false);

            UUID invalidId = UUID.fromString("50000000-0000-0000-0000-000000000012");
            context.addPlayer(player(invalidId, "invalid name"), null);
            context.addPlayer(player, null);
            awaitEntry(observer, id, true);
            if (!context.isSynchronized(invalidId)) throw new AssertionError("invalid entry blocked later arrivals");

            context.removePlayer(player);
            context.addPlayer(player, null);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (!context.isSynchronized(id) && System.nanoTime() < deadline) Thread.sleep(25);
            if (!context.isSynchronized(id)) throw new AssertionError("reconnect did not synchronize");
            awaitEntry(observer, id, true);
            context.removePlayer(player);
            awaitEntry(observer, id, false);
        } finally {
            context.close();
        }
        System.out.println("Slow coordinator writes leave queue callbacks responsive.");
    }

    private static QueuePlayer player(UUID id, String name) {
        return (QueuePlayer) Proxy.newProxyInstance(QueuePlayer.class.getClassLoader(),
                new Class<?>[]{QueuePlayer.class}, (proxy, method, unused) -> switch (method.getName()) {
                    case "getUniqueId" -> id;
                    case "getName" -> name;
                    case "getQueueType" -> QueueType.STANDARD;
                    case "getPriority", "getMaxOfflineTime" -> 0;
                    default -> null;
                });
    }

    private static void assertFast(long start, String operation) {
        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        if (elapsed > 300) throw new AssertionError(operation + " callback took " + elapsed + " ms");
    }

    private static void awaitEntry(CoordinatorClient observer, UUID id, boolean present) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            var snapshot = observer.call(Map.of("action", "snapshot"));
            var entries = snapshot.getAsJsonObject("queues").getAsJsonArray("standard");
            boolean found = false;
            for (var entry : entries) {
                if (id.toString().equals(entry.getAsJsonObject().get("uuid").getAsString())) found = true;
            }
            if (found == present) return;
            Thread.sleep(25);
        }
        throw new AssertionError("coordinator did not reflect the expected queue entry");
    }
}
