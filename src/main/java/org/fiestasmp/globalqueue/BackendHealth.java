package org.fiestasmp.globalqueue;

import com.google.gson.JsonObject;
import com.velocitypowered.api.event.connection.PluginMessageEvent;
import com.velocitypowered.api.proxy.ServerConnection;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.Map;

final class BackendHealth {
    private static final long MAX_AGE_NANOS = Duration.ofSeconds(8).toNanos();
    private volatile Sample local;
    private volatile Sample shared;

    void receive(PluginMessageEvent event) {
        if (!event.getIdentifier().getId().equals("ajqueue:toproxy") ||
                !(event.getSource() instanceof ServerConnection server) ||
                !server.getServerInfo().getName().equalsIgnoreCase("fiesta")) return;
        try (var input = new DataInputStream(new ByteArrayInputStream(event.getData()))) {
            if (!input.readUTF().equals("health")) return;
            double tps = -1;
            double mspt = -1;
            for (String field : input.readUTF().split(";")) {
                if (field.startsWith("tps=")) tps = Double.parseDouble(field.substring(4));
                if (field.startsWith("mspt=")) mspt = Double.parseDouble(field.substring(5));
            }
            if (Double.isFinite(tps) && Double.isFinite(mspt) && tps >= 0 && tps <= 20.1 && mspt >= 0) {
                local = new Sample(tps, mspt, System.nanoTime());
            }
        } catch (IOException | NumberFormatException ignored) {
            // An invalid backend message cannot make admission healthier.
        }
    }

    boolean healthy() {
        Sample current = recent();
        return current != null && current.tps >= 19.5 && current.mspt < 50;
    }

    boolean hasRecentSample() {
        return recent() != null;
    }

    private Sample recent() {
        Sample current = local;
        Sample remote = shared;
        if (remote != null && (current == null || remote.observedNanos > current.observedNanos)) current = remote;
        return current != null && System.nanoTime() - current.observedNanos < MAX_AGE_NANOS ? current : null;
    }

    Map<String, Object> report() {
        Sample current = local;
        if (current == null) return null;
        long age = Duration.ofNanos(System.nanoTime() - current.observedNanos).toMillis();
        if (age >= MAX_AGE_NANOS / 1_000_000) return null;
        return Map.of("tps", current.tps, "mspt", current.mspt, "ageMs", age);
    }

    void update(JsonObject snapshot) {
        if (!snapshot.has("backendHealth") || snapshot.get("backendHealth").isJsonNull()) {
            shared = null;
            return;
        }
        JsonObject value = snapshot.getAsJsonObject("backendHealth");
        long age = value.get("ageMs").getAsLong();
        double tps = value.get("tps").getAsDouble();
        double mspt = value.get("mspt").getAsDouble();
        if (age < 0 || age >= MAX_AGE_NANOS / 1_000_000 || !Double.isFinite(tps) ||
                !Double.isFinite(mspt) || tps < 0 || tps > 20.1 || mspt < 0) {
            shared = null;
            return;
        }
        shared = new Sample(tps, mspt, System.nanoTime() - Duration.ofMillis(age).toNanos());
    }

    private record Sample(double tps, double mspt, long observedNanos) {}
}
