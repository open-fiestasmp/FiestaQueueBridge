package org.fiestasmp.globalqueue;

import com.google.gson.JsonParser;
import us.ajg0702.queue.api.server.AdaptedServer;
import us.ajg0702.queue.api.server.AdaptedServerPing;
import us.ajg0702.queue.api.server.ServerHealth;

import java.lang.reflect.Proxy;
import java.util.Optional;

public final class HealthSmoke {
    public static void main(String[] args) {
        BackendHealth health = new BackendHealth();
        AdaptedServerPing ping = (AdaptedServerPing) Proxy.newProxyInstance(
                AdaptedServerPing.class.getClassLoader(), new Class<?>[]{AdaptedServerPing.class},
                (proxy, method, values) -> method.getName().equals("getLatency") ? 450L : null);
        AdaptedServer server = (AdaptedServer) Proxy.newProxyInstance(
                AdaptedServer.class.getClassLoader(), new Class<?>[]{AdaptedServer.class},
                (proxy, method, values) -> switch (method.getName()) {
                    case "getHealthStatus" -> ServerHealth.UNHEALTHY;
                    case "isOnline" -> true;
                    case "getTPS" -> Optional.of(18.0);
                    case "getMSPT" -> Optional.of(65.0);
                    case "getLastPing" -> Optional.of(ping);
                    default -> null;
                });
        LatencyAwareServer adjusted = new LatencyAwareServer(server, health);
        check(adjusted, ServerHealth.UNHEALTHY);
        health.update(JsonParser.parseString("{\"backendHealth\":{\"tps\":20,\"mspt\":15,\"ageMs\":100}}").getAsJsonObject());
        check(adjusted, ServerHealth.LITTLE_SLOW);
        health.update(JsonParser.parseString("{\"backendHealth\":{\"tps\":18,\"mspt\":65,\"ageMs\":0}}").getAsJsonObject());
        check(adjusted, ServerHealth.UNHEALTHY);
        health.update(JsonParser.parseString("{\"backendHealth\":{\"tps\":20,\"mspt\":15,\"ageMs\":8000}}").getAsJsonObject());
        check(adjusted, ServerHealth.UNHEALTHY);
        System.out.println("Backend health guard passed.");
    }

    private static void check(AdaptedServer server, ServerHealth expected) {
        if (server.getHealthStatus() != expected) throw new AssertionError("unexpected server health");
    }
}
