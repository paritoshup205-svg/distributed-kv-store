package com.paritosh.kvstore;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Consistent hash ring with virtual nodes backed by a TreeMap for O(log V) key routing.
 */
public final class ConsistentHashRing {
    private final int virtualNodesPerNode;
    private final TreeMap<Long, String> ring = new TreeMap<>();
    private final Set<String> physicalNodes = new HashSet<>();
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    public ConsistentHashRing(int virtualNodesPerNode) {
        if (virtualNodesPerNode <= 0) {
            throw new IllegalArgumentException("virtualNodesPerNode must be positive");
        }
        this.virtualNodesPerNode = virtualNodesPerNode;
    }

    public void addNode(String nodeId) {
        lock.writeLock().lock();
        try {
            if (!physicalNodes.add(nodeId)) {
                return;
            }
            for (int i = 0; i < virtualNodesPerNode; i++) {
                long hash = hash64(nodeId + "#" + i);
                ring.put(hash, nodeId);
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    public void removeNode(String nodeId) {
        lock.writeLock().lock();
        try {
            if (!physicalNodes.remove(nodeId)) {
                return;
            }
            for (int i = 0; i < virtualNodesPerNode; i++) {
                long hash = hash64(nodeId + "#" + i);
                ring.remove(hash);
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    public String getPrimaryNode(String key) {
        List<String> prefs = getPreferenceList(key, 1);
        return prefs.isEmpty() ? null : prefs.get(0);
    }

    /**
     * Returns up to {@code count} distinct physical nodes clockwise from the key's hash position.
     */
    public List<String> getPreferenceList(String key, int count) {
        lock.readLock().lock();
        try {
            if (ring.isEmpty() || count <= 0) {
                return List.of();
            }
            int target = Math.min(count, physicalNodes.size());
            List<String> result = new ArrayList<>(target);
            Set<String> seen = new HashSet<>(target);

            long keyHash = hash64(key);
            Map.Entry<Long, String> entry = ring.ceilingEntry(keyHash);
            if (entry == null) {
                entry = ring.firstEntry();
            }

            long startHash = entry.getKey();
            long cursor = startHash;
            boolean wrapped = false;

            while (result.size() < target) {
                Map.Entry<Long, String> current = ring.ceilingEntry(cursor);
                if (current == null) {
                    current = ring.firstEntry();
                    wrapped = true;
                }
                if (wrapped && current.getKey() > startHash && result.size() >= physicalNodes.size()) {
                    break;
                }
                if (seen.add(current.getValue())) {
                    result.add(current.getValue());
                }
                if (current.getKey() == Long.MAX_VALUE) {
                    cursor = Long.MIN_VALUE;
                } else {
                    cursor = current.getKey() + 1;
                }
                if (wrapped && cursor == startHash) {
                    break;
                }
            }
            return result;
        } finally {
            lock.readLock().unlock();
        }
    }

    public int virtualNodeCount() {
        lock.readLock().lock();
        try {
            return ring.size();
        } finally {
            lock.readLock().unlock();
        }
    }

    private static long hash64(String input) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(input.getBytes(StandardCharsets.UTF_8));
            return ByteBuffer.wrap(digest, 0, 8).getLong();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
