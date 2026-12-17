package org.fiestasmp.globalqueue;

import com.google.gson.JsonParser;
import us.ajg0702.queue.api.server.AdaptedServer;
import us.ajg0702.queue.api.server.AdaptedServerPing;
import us.ajg0702.queue.api.server.ServerHealth;

import java.lang.reflect.Proxy;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

public final class HealthSmoke {
    public static void main(String[] args) {
        BackendHealth health = new BackendHealth();
        AtomicInteger players = new AtomicInteger();
        AdaptedServerPing ping = (AdaptedServerPing) Proxy.newProxyInstance(
                AdaptedServerPing.class.getClassLoader(), new Class<?>[]{AdaptedServerPing.class},
                (proxy, method, values) -> switch (method.getName()) {
                    case "getLatency" -> 450L;
                    case "getPlayerCount" -> players.get();
                    case "getMaxPlayers" -> 20;
                    default -> null;
                });
        AdaptedServer server = (AdaptedServer) Proxy.newProxyInstance(
                AdaptedServer.class.getClassLoader(), new Class<?>[]{AdaptedServer.class},
                (proxy, method, values) -> switch (method.getName()) {
                    case "getHealthStatus" -> ServerHealth.UNHEALTHY;
                    case "isOnline" -> true;
                    case "getTPS", "getMSPT" -> Optional.empty();
                    case "getLastPing" -> Optional.of(ping);
                    default -> null;
                });
        LatencyAwareServer adjusted = new LatencyAwareServer(server, health);
        check(adjusted, ServerHealth.LITTLE_SLOW);
        players.set(1);
        check(adjusted, ServerHealth.UNHEALTHY);
        players.set(0);
        health.update(JsonParser.parseString("{\"backendHealth\":{\"tps\":20,\"mspt\":15,\"ageMs\":100}}").getAsJsonObject());
        check(adjusted, ServerHealth.LITTLE_SLOW);
        health.update(JsonParser.parseString("{\"backendHealth\":{\"tps\":18,\"mspt\":65,\"ageMs\":0}}").getAsJsonObject());
        check(adjusted, ServerHealth.UNHEALTHY);
        players.set(1);
        health.update(JsonParser.parseString("{\"backendHealth\":{\"tps\":20,\"mspt\":15,\"ageMs\":8000}}").getAsJsonObject());
        check(adjusted, ServerHealth.UNHEALTHY);
        System.out.println("Backend health guard passed.");
    }

    private static void check(AdaptedServer server, ServerHealth expected) {
        if (server.getHealthStatus() != expected) throw new AssertionError("unexpected server health");
    }
}
